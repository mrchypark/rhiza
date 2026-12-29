package partition

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	feedType             = "application/vnd.rhiza.partition-feed-v1"
	feedMagic            = "RHF1"
	slotHeader           = "X-Rhiza-Slot"
	defaultMaxWait       = 30 * time.Second
	defaultSourceTimeout = 10 * time.Second
	defaultMaxOps        = 256
	defaultMaxRatio      = 4 // compact when buffered feed bytes > base/4
	defaultMaxPartitions = 256
	defaultMaxWaiters    = 1024
)

// ChangeOpKind identifies a row-level mutation in a partition Change Feed.
type ChangeOpKind uint8

const (
	OpUpsert ChangeOpKind = 1
	OpDelete ChangeOpKind = 2
)

// ChangeOp represents a single row upsert or delete at a committed slot.
// Row must match the table's column order and contain the Scope's partition_id.
type ChangeOp struct {
	Kind ChangeOpKind
	Row  []any
}

type feedBatch struct {
	slot uint64
	ops  []ChangeOp
}

// FeedConfig configures FeedStore caching, compaction, and long-poll limits.
type FeedConfig struct {
	Cache          *DiskCache
	MaxBufferedOps int
	MaxPartitions  int
	MaxWait        time.Duration
	MaxWaiters     int
	// TrustHints allows loadSnapshot to serve from DiskCache without calling
	// source(ctx) when NotifyHint/RecordChanges already recorded the slot.
	// Enable only when all committed writes on the cluster notify this FeedStore.
	TrustHints bool
	// PKCols specifies zero-based primary key column indices for Change Feed
	// row matching. Defaults to [0] when empty.
	PKCols []int
}

type partitionState struct {
	mu           sync.Mutex
	latestSlot   uint64
	baseSlot     uint64
	baseDigest   string
	baseColumns  []string
	baseSize     int
	batches      []feedBatch
	bufferedOps  int
	bufferedSize int
	needsCompact bool
	notifyCh     chan struct{}
	waiters      int
	evicted      bool
	lastAccess   time.Time
}

func newPartitionState() *partitionState {
	return &partitionState{
		notifyCh:   make(chan struct{}),
		lastAccess: time.Now(),
	}
}

func (ps *partitionState) signalLocked() {
	close(ps.notifyCh)
	ps.notifyCh = make(chan struct{})
}

// FeedStore coordinates per-partition Singleflight snapshot builds, disk-backed
// snapshot caching, incremental change feeds, and stateless long-poll wakeups.
type FeedStore struct {
	cache          *DiskCache
	maxBufferedOps int
	maxPartitions  int
	maxWait        time.Duration
	maxWaiters     int32
	trustHints     bool
	pkCols         []int
	activeWaiters  atomic.Int32
	flights        flightGroup[*cachedSnapshot]

	mu         sync.Mutex
	partitions map[string]*partitionState
}

// NewFeedStore creates a FeedStore with optional DiskCache and defaults.
func NewFeedStore(cfg FeedConfig) *FeedStore {
	maxOps := cfg.MaxBufferedOps
	if maxOps <= 0 {
		maxOps = defaultMaxOps
	}
	maxParts := cfg.MaxPartitions
	if maxParts <= 0 {
		maxParts = defaultMaxPartitions
	}
	maxWait := cfg.MaxWait
	if maxWait <= 0 {
		maxWait = defaultMaxWait
	}
	maxWaiters := cfg.MaxWaiters
	if maxWaiters <= 0 {
		maxWaiters = defaultMaxWaiters
	}
	pkCols := slices.Clone(cfg.PKCols)
	if len(pkCols) == 0 {
		pkCols = []int{0}
	}
	cache := cfg.Cache
	if cache == nil {
		// In-memory bounded cache ensures delta baselines and singleflight hits
		// remain available without pinning unbounded memory in partitionState.
		cache, _ = NewDiskCache("", defaultDiskCacheMaxBytes)
	}
	return &FeedStore{
		cache:          cache,
		maxBufferedOps: maxOps,
		maxPartitions:  maxParts,
		maxWait:        maxWait,
		maxWaiters:     int32(maxWaiters),
		trustHints:     cfg.TrustHints,
		pkCols:         pkCols,
		partitions:     make(map[string]*partitionState),
	}
}

func (fs *FeedStore) state(scope Scope) *partitionState {
	k := scope.key()
	now := time.Now()
	fs.mu.Lock()
	defer fs.mu.Unlock()
	ps, ok := fs.partitions[k]
	if ok {
		ps.mu.Lock()
		ps.lastAccess = now
		ps.mu.Unlock()
		return ps
	}
	if len(fs.partitions) >= fs.maxPartitions {
		var oldestKey string
		var oldestTime time.Time
		var oldestState *partitionState
		for pk, state := range fs.partitions {
			state.mu.Lock()
			t := state.lastAccess
			w := state.waiters
			state.mu.Unlock()
			// Prefer evicting idle states with no active long-poll waiters.
			if w > 0 {
				continue
			}
			if oldestKey == "" || t.Before(oldestTime) {
				oldestKey = pk
				oldestTime = t
				oldestState = state
			}
		}
		if oldestKey == "" {
			for pk, state := range fs.partitions {
				state.mu.Lock()
				t := state.lastAccess
				state.mu.Unlock()
				if oldestKey == "" || t.Before(oldestTime) {
					oldestKey = pk
					oldestTime = t
					oldestState = state
				}
			}
		}
		if oldestKey != "" {
			delete(fs.partitions, oldestKey)
			if oldestState != nil {
				oldestState.mu.Lock()
				oldestState.evicted = true
				oldestState.signalLocked()
				oldestState.mu.Unlock()
			}
		}
	}
	ps = newPartitionState()
	fs.partitions[k] = ps
	return ps
}

// NotifyHint advances the known committed slot for scope and wakes waiting
// long-poll learners without supplying row-level diffs.
func (fs *FeedStore) NotifyHint(scope Scope, slot uint64) {
	if fs == nil || !scope.valid() || slot == 0 {
		return
	}
	ps := fs.state(scope)
	ps.mu.Lock()
	if slot > ps.latestSlot {
		ps.latestSlot = slot
	}
	// Always invalidate any buffered incremental feed on hint/out-of-order
	// notifications so callers never observe a gap.
	ps.batches = nil
	ps.bufferedOps = 0
	ps.bufferedSize = 0
	ps.needsCompact = true
	ps.signalLocked()
	ps.mu.Unlock()
}

func opByteSize(op ChangeOp) int {
	n := 16
	for _, v := range op.Row {
		switch x := v.(type) {
		case string:
			n += len(x) + 16
		case []byte:
			n += len(x) + 16
		default:
			n += 16
		}
	}
	return n
}

// RecordChanges appends row-level mutations for scope at slot, marks compaction
// when buffered changes cross the threshold, and wakes waiting learners.
func (fs *FeedStore) RecordChanges(scope Scope, slot uint64, ops []ChangeOp) {
	if fs == nil || !scope.valid() || slot == 0 || len(ops) == 0 {
		return
	}
	ps := fs.state(scope)
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if slot <= ps.latestSlot {
		// Out-of-order notification: invalidate buffered incremental feed so
		// the missing slot is never skipped.
		ps.needsCompact = true
		ps.batches = nil
		ps.bufferedOps = 0
		ps.bufferedSize = 0
		ps.signalLocked()
		return
	}
	cloned := make([]ChangeOp, len(ops))
	opBytes := 0
	for i, op := range ops {
		rowCopy := slices.Clone(op.Row)
		for ci, cell := range rowCopy {
			if b, ok := cell.([]byte); ok {
				rowCopy[ci] = bytes.Clone(b)
			}
		}
		cloned[i] = ChangeOp{Kind: op.Kind, Row: rowCopy}
		opBytes += opByteSize(cloned[i])
	}
	ps.latestSlot = slot
	if !ps.needsCompact && ps.baseSlot > 0 {
		ps.batches = append(ps.batches, feedBatch{slot: slot, ops: cloned})
		ps.bufferedOps += len(cloned)
		ps.bufferedSize += opBytes
		limitBase := ps.baseSize
		if limitBase < 4096 {
			limitBase = 4096
		}
		if ps.bufferedOps >= fs.maxBufferedOps || ps.bufferedSize*defaultMaxRatio >= limitBase {
			ps.needsCompact = true
			ps.batches = nil
			ps.bufferedOps = 0
			ps.bufferedSize = 0
		}
	} else {
		ps.needsCompact = true
		ps.batches = nil
		ps.bufferedOps = 0
		ps.bufferedSize = 0
	}
	ps.signalLocked()
}

func (fs *FeedStore) waitForSlot(ctx context.Context, ps *partitionState, since uint64, wait time.Duration) {
	if wait <= 0 {
		return
	}
	if wait > fs.maxWait {
		wait = fs.maxWait
	}
	if fs.activeWaiters.Add(1) > fs.maxWaiters {
		fs.activeWaiters.Add(-1)
		return
	}
	defer fs.activeWaiters.Add(-1)

	ps.mu.Lock()
	ps.waiters++
	ps.mu.Unlock()
	defer func() {
		ps.mu.Lock()
		ps.waiters--
		ps.mu.Unlock()
	}()

	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	for {
		ps.mu.Lock()
		latest := ps.latestSlot
		evicted := ps.evicted
		ch := ps.notifyCh
		ps.mu.Unlock()
		if evicted || latest == 0 || latest > since {
			return
		}
		select {
		case <-ch:
		case <-deadline.C:
			return
		case <-ctx.Done():
			return
		}
	}
}

func (fs *FeedStore) loadSnapshot(ctx context.Context, scope Scope, source Source) (*cachedSnapshot, *cachedSnapshot, error) {
	limits, paged, err := pageLimits(ctx)
	if err != nil {
		return nil, nil, err
	}
	ps := fs.state(scope)
	ps.mu.Lock()
	knownSlot := ps.latestSlot
	prevSlot := ps.baseSlot
	needsCompact := ps.needsCompact
	ps.mu.Unlock()

	var prevSnap *cachedSnapshot
	if prevSlot > 0 && fs.cache != nil {
		prevSnap, _ = fs.cache.Get(scope, prevSlot)
	}

	if fs.trustHints && !needsCompact && knownSlot > 0 && prevSlot == knownSlot && prevSnap != nil {
		return prevSnap, prevSnap, nil
	}
	if fs.trustHints && knownSlot > 0 && fs.cache != nil {
		if snap, ok := fs.cache.Get(scope, knownSlot); ok {
			fs.updateBaseState(ps, snap)
			return snap, prevSnap, nil
		}
	}

	flightKey := fmt.Sprintf("%s:%d:%t:%d:%d", scope.key(), knownSlot, paged, limits.MaxRows, limits.MaxBytes)
	snap, err, _ := fs.flights.Do(ctx, flightKey, func() (*cachedSnapshot, error) {
		if fs.trustHints && knownSlot > 0 && fs.cache != nil {
			if cached, ok := fs.cache.Get(scope, knownSlot); ok {
				return cached, nil
			}
		}
		buildCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultSourceTimeout)
		defer cancel()
		s, err := source(buildCtx)
		if err != nil {
			return nil, err
		}
		if s.SourceID != scope.SourceID || s.Table != scope.Table || s.Partition != scope.Partition {
			return nil, errInvalidSnapshot
		}
		var built *cachedSnapshot
		if paged {
			base, e := packLimited(s, limits, true)
			if e != nil {
				return nil, e
			}
			built = &cachedSnapshot{base: base, s2Body: base.body}
		} else {
			built, err = buildCachedSnapshot(s)
		}
		if err != nil {
			return nil, err
		}
		if fs.cache != nil {
			_ = fs.cache.Put(built)
		}
		return built, nil
	})
	if err != nil {
		return nil, prevSnap, err
	}

	fs.updateBaseState(ps, snap)
	return snap, prevSnap, nil
}

func (fs *FeedStore) updateBaseState(ps *partitionState, snap *cachedSnapshot) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if snap.base.slot > ps.latestSlot {
		ps.latestSlot = snap.base.slot
	}
	if snap.base.slot >= ps.baseSlot {
		ps.baseSlot = snap.base.slot
		ps.baseDigest = snap.base.digest
		ps.baseColumns = slices.Clone(snap.base.columns)
		ps.baseSize = len(snap.base.body)
		ps.batches = nil
		ps.bufferedOps = 0
		ps.bufferedSize = 0
		// Only clear compaction if no newer commit advanced latestSlot while
		// this snapshot build was in flight.
		ps.needsCompact = snap.base.slot < ps.latestSlot
	}
}

func (fs *FeedStore) tryFeed(scope Scope, since uint64) ([]byte, uint64, string, bool) {
	if since == 0 || !fs.trustHints {
		return nil, 0, "", false
	}
	ps := fs.state(scope)
	ps.mu.Lock()
	if ps.needsCompact || len(ps.baseColumns) == 0 || since < ps.baseSlot || len(ps.batches) == 0 || ps.latestSlot <= since {
		ps.mu.Unlock()
		return nil, 0, "", false
	}
	baseCols := slices.Clone(ps.baseColumns)
	latestSlot := ps.latestSlot
	var ops []feedBatch
	for _, b := range ps.batches {
		if b.slot > since {
			ops = append(ops, b)
		}
	}
	ps.mu.Unlock()
	if len(ops) == 0 {
		return nil, 0, "", false
	}
	raw, err := encodeFeed(scope, baseCols, fs.pkCols, since, latestSlot, ops)
	if err != nil {
		return nil, 0, "", false
	}
	return raw, latestSlot, checksum(raw), true
}

// FeedHandler serves multi-partition snapshots, deltas, ETag/304, and cursor
// long-poll change feeds. The caller-supplied resolver owns auth and ACLs.
func FeedHandler(resolver SourceResolver, store *FeedStore) http.Handler {
	if store == nil {
		store = NewFeedStore(FeedConfig{})
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if resolver == nil {
			w.Header().Set("Connection", "close")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		resolved, err := resolver(r)
		if err != nil {
			var he *HTTPError
			if errors.As(err, &he) && he.Code >= 400 && he.Code < 600 {
				if he.Code == http.StatusServiceUnavailable {
					w.Header().Set("Connection", "close")
				}
				w.WriteHeader(he.Code)
				return
			}
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if !resolved.Scope.valid() || resolved.Source == nil || resolved.Key == "" {
			w.Header().Set("Connection", "close")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		limits, paged, err := pageLimits(r.Context())
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if paged && !validPageHeaders(r.Header) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		q := r.URL.Query()
		var since uint64
		if rawSince := q.Get("since"); rawSince != "" {
			parsed, err := strconv.ParseUint(rawSince, 10, 64)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			since = parsed
		}
		var wait time.Duration
		if rawWait := q.Get("wait"); rawWait != "" {
			ms, err := strconv.ParseInt(rawWait, 10, 64)
			if err != nil || ms < 0 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			maxMs := store.maxWait.Milliseconds()
			if ms > maxMs {
				ms = maxMs
			}
			wait = time.Duration(ms) * time.Millisecond
		}

		nonce := r.Header.Get("X-Rhiza-Nonce")
		if since > 0 && wait > 0 {
			ps := store.state(resolved.Scope)
			ps.mu.Lock()
			latest := ps.latestSlot
			ps.mu.Unlock()
			if latest > 0 && latest <= since {
				store.waitForSlot(r.Context(), ps, since, wait)
			}
		}

		// Page deltas bind to an exact image, not an operation cursor.
		if !paged {
			if feedRaw, toSlot, digest, ok := store.tryFeed(resolved.Scope, since); ok {
				writeSignedPayload(w, r, resolved.Key, nonce, "", feedType, digest, toSlot, feedRaw, nil)
				return
			}
		}

		snap, prevSnap, err := store.loadSnapshot(r.Context(), resolved.Scope, resolved.Source)
		if err != nil {
			w.Header().Set("Connection", "close")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		base := r.Header.Get(baseHeader)
		if len(snap.base.body) > limits.MaxBytes || snap.base.rows > limits.MaxRows {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		inm := strings.TrimSpace(r.Header.Get("If-None-Match"))
		if inm != "" && (inm == snap.base.digest || inm == `"`+snap.base.digest+`"`) {
			writeNotModified(w, resolved.Key, nonce, snap.base.slot, `"`+snap.base.digest+`"`)
			return
		}
		if since > 0 && snap.base.slot <= since && (base == "" || base == snap.base.digest) {
			writeNotModified(w, resolved.Key, nonce, snap.base.slot, `"`+snap.base.digest+`"`)
			return
		}
		if paged {
			var prev *baseline
			if prevSnap != nil {
				prev = prevSnap.base
			}
			writePages(w, resolved.Key, nonce, base, prev, snap.base, limits)
			return
		}
		kind, body := snapshotType, snap.base.body
		var precompressed *cachedSnapshot
		if base != "" && base != snap.base.digest && prevSnap != nil && prevSnap.base != nil && prevSnap.base.digest == base {
			if diff := delta(prevSnap.base, snap.base); diff != nil {
				kind, body = deltaType, diff
			}
		}
		if kind == snapshotType {
			precompressed = snap
		}
		writeSignedPayload(w, r, resolved.Key, nonce, base, kind, snap.base.digest, snap.base.slot, body, precompressed)
	})
}

func writeNotModified(w http.ResponseWriter, key, nonce string, slot uint64, etag string) {
	if etag != "" {
		w.Header().Set("ETag", etag)
	}
	w.Header().Set("X-Rhiza-Nonce", nonce)
	w.Header().Set(slotHeader, strconv.FormatUint(slot, 10))
	w.Header().Set(macHeader, signature(key, nonce, "", "304", strconv.FormatUint(slot, 10), nil))
	w.WriteHeader(http.StatusNotModified)
}

func writeSignedPayload(w http.ResponseWriter, r *http.Request, key, nonce, base, kind, digest string, slot uint64, rawBody []byte, precompressed *cachedSnapshot) {
	body := rawBody
	signedKind := kind
	w.Header().Set("Content-Type", kind)
	w.Header().Set("ETag", `"`+digest+`"`)
	w.Header().Set(slotHeader, strconv.FormatUint(slot, 10))
	if values := r.Header.Values("Accept-Encoding"); len(values) == 1 && values[0] == blockCoding {
		var coding string
		if precompressed != nil {
			body = precompressed.s2Body
			if precompressed.s2Coded {
				coding = blockCoding
			}
		} else {
			body, coding = adaptiveBlock(body)
		}
		if coding != "" {
			w.Header().Set("Content-Encoding", coding)
			signedKind += ";" + coding
		}
	}
	w.Header().Set("X-Rhiza-Nonce", nonce)
	w.Header().Set(digestHeader, digest)
	w.Header().Set(macHeader, signature(key, nonce, base, signedKind, digest, body))
	_, _ = w.Write(body)
}

// RemoteFeedSource connects to a FeedHandler endpoint using cursor-based pull
// + long-poll (since=<slot>&wait=<ms>), ETag/304, and incremental RHF1 feeds.
func RemoteFeedSource(endpoint, token string, wait time.Duration) (Source, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || (u.Scheme != "https" && u.Scheme != "http") || token == "" || strings.ContainsAny(token, " \r\n\t") {
		return nil, errors.New("invalid partition feed endpoint or token")
	}
	if wait < 0 {
		wait = 0
	}
	if wait > defaultMaxWait {
		wait = defaultMaxWait
	}
	client := &http.Client{Timeout: 10*time.Second + wait, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

	gate := make(chan struct{}, 1)
	var lastBase *baseline

	return func(ctx context.Context) (Snapshot, error) {
		select {
		case gate <- struct{}{}:
			defer func() { <-gate }()
		case <-ctx.Done():
			return Snapshot{}, ctx.Err()
		}
		if err := ctx.Err(); err != nil {
			return Snapshot{}, err
		}
		curBase := lastBase
		limits, paged, err := pageLimits(ctx)
		if err != nil {
			return Snapshot{}, err
		}
		if curBase != nil && (len(curBase.body) > limits.MaxBytes || curBase.rows > limits.MaxRows) {
			curBase = nil
		}

		reqURL := *u
		q := reqURL.Query()
		if curBase != nil && curBase.slot > 0 {
			q.Set("since", strconv.FormatUint(curBase.slot, 10))
			if wait > 0 {
				q.Set("wait", strconv.FormatInt(wait.Milliseconds(), 10))
			}
		} else {
			q.Set("since", "0")
		}
		reqURL.RawQuery = q.Encode()

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL.String(), nil)
		if err != nil {
			return Snapshot{}, err
		}
		nonce := rand.Text()
		if curBase != nil {
			req.Header.Set(baseHeader, curBase.digest)
			req.Header.Set("If-None-Match", `"`+curBase.digest+`"`)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Accept-Encoding", blockCoding)
		req.Header.Set("Cache-Control", "no-store, no-cache")
		req.Header.Set("X-Rhiza-Nonce", nonce)

		resp, err := client.Do(req)
		if err != nil {
			return Snapshot{}, err
		}
		defer resp.Body.Close()

		if resp.StatusCode == http.StatusNotModified {
			if curBase == nil {
				return Snapshot{}, errInvalidSnapshot
			}
			slotStr := resp.Header.Get(slotHeader)
			slotVal, parseErr := strconv.ParseUint(slotStr, 10, 64)
			wantMAC := signature(token, nonce, "", "304", slotStr, nil)
			if parseErr != nil || slotVal != curBase.slot || resp.Header.Get("X-Rhiza-Nonce") != nonce || subtle.ConstantTimeCompare([]byte(wantMAC), []byte(resp.Header.Get(macHeader))) != 1 {
				return Snapshot{}, errInvalidSnapshot
			}
			// Decoded blobs alias their input. Never expose the private base.
			return decodeRows(bytes.Clone(curBase.body), limits, nil)
		}
		if resp.StatusCode != http.StatusOK {
			if resp.StatusCode == http.StatusServiceUnavailable {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				_ = resp.Body.Close()
				client.CloseIdleConnections()
			}
			return Snapshot{}, fmt.Errorf("partition HTTP status %d", resp.StatusCode)
		}

		if paged {
			s, next, err := readPages(resp, token, nonce, req.Header.Get(baseHeader), curBase, limits)
			if ctx.Err() != nil {
				return Snapshot{}, ctx.Err()
			}
			if err != nil {
				return Snapshot{}, err
			}
			lastBase = next
			return s, nil
		}
		kind := resp.Header.Get("Content-Type")
		if (kind != snapshotType && kind != deltaType && kind != feedType) || resp.Header.Get("X-Rhiza-Nonce") != nonce || resp.ContentLength > maxSnapshotBytes {
			return Snapshot{}, errInvalidSnapshot
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxSnapshotBytes+1))
		if err != nil {
			return Snapshot{}, err
		}
		digest := resp.Header.Get(digestHeader)
		signedKind := kind
		codings := resp.Header.Values("Content-Encoding")
		if len(codings) > 0 {
			if len(codings) != 1 || codings[0] != blockCoding {
				return Snapshot{}, errInvalidSnapshot
			}
			signedKind += ";" + blockCoding
		}
		baseHeaderSent := req.Header.Get(baseHeader)
		if kind == feedType {
			baseHeaderSent = ""
		}
		mac := signature(token, nonce, baseHeaderSent, signedKind, digest, body)
		if len(body) > maxSnapshotBytes || subtle.ConstantTimeCompare([]byte(mac), []byte(resp.Header.Get(macHeader))) != 1 {
			return Snapshot{}, errInvalidSnapshot
		}
		if len(codings) > 0 {
			body, err = decodeBlock(body)
			if err != nil {
				return Snapshot{}, err
			}
		}

		var nextSnap Snapshot
		var nextBody []byte
		if kind == feedType {
			if curBase == nil || checksum(body) != digest {
				return Snapshot{}, errInvalidSnapshot
			}
			current, err := decode(bytes.Clone(curBase.body))
			if err != nil {
				return Snapshot{}, err
			}
			nextSnap, err = applyFeed(current, body)
			if err != nil {
				return Snapshot{}, err
			}
			nextBody, err = encode(nextSnap)
			if err != nil {
				return Snapshot{}, err
			}
		} else {
			if kind == deltaType {
				body, err = expand(curBase, body)
				if err != nil {
					return Snapshot{}, err
				}
			}
			if checksum(body) != digest {
				return Snapshot{}, errInvalidSnapshot
			}
			nextSnap, err = decode(body)
			if err != nil {
				return Snapshot{}, err
			}
			nextBody = bytes.Clone(body)
		}

		lastBase = &baseline{body: nextBody, digest: checksum(nextBody), slot: nextSnap.Slot, rows: len(nextSnap.Rows)}
		return nextSnap, nil
	}, nil
}

func appendEncodedCell(buf []byte, x any) ([]byte, bool) {
	switch a := x.(type) {
	case nil:
		return append(buf, 0), true
	case int64:
		return binary.BigEndian.AppendUint64(append(buf, 1), uint64(a)), true
	case float64:
		return binary.BigEndian.AppendUint64(append(buf, 2), math.Float64bits(a)), true
	case string:
		if len(a) > maxSnapshotBytes-len(buf)-5 {
			return nil, false
		}
		buf = append(buf, 3)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(a)))
		return append(buf, a...), true
	case []byte:
		if len(a) > maxSnapshotBytes-len(buf)-5 {
			return nil, false
		}
		buf = append(buf, 4)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(a)))
		return append(buf, a...), true
	default:
		return nil, false
	}
}

func typedRowKey(row []any, cols []int) (string, bool) {
	var buf []byte
	for _, ci := range cols {
		if ci < 0 || ci >= len(row) {
			return "", false
		}
		var ok bool
		buf, ok = appendEncodedCell(buf, row[ci])
		if !ok {
			return "", false
		}
	}
	return string(buf), true
}

func encodeFeed(scope Scope, cols []string, pkCols []int, fromSlot, toSlot uint64, batches []feedBatch) ([]byte, error) {
	if !scope.valid() || len(cols) == 0 || len(pkCols) == 0 || toSlot <= fromSlot || len(batches) == 0 {
		return nil, errInvalidSnapshot
	}
	for _, ci := range pkCols {
		if ci < 0 || ci >= len(cols) {
			return nil, errInvalidSnapshot
		}
	}
	p := slices.Index(cols, "partition_id")
	if p < 0 {
		return nil, errInvalidSnapshot
	}
	b := []byte(feedMagic)
	push := func(v []byte) bool {
		if len(v) > maxSnapshotBytes-len(b)-4 {
			return false
		}
		b = binary.BigEndian.AppendUint32(b, uint32(len(v)))
		b = append(b, v...)
		return true
	}
	for _, s := range []string{scope.SourceID, scope.Partition, scope.Table} {
		if !push([]byte(s)) {
			return nil, errInvalidSnapshot
		}
	}
	b = binary.BigEndian.AppendUint64(b, fromSlot)
	b = binary.BigEndian.AppendUint64(b, toSlot)
	b = binary.BigEndian.AppendUint32(b, uint32(len(cols)))
	for _, c := range cols {
		if !push([]byte(c)) {
			return nil, errInvalidSnapshot
		}
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(pkCols)))
	for _, ci := range pkCols {
		b = binary.BigEndian.AppendUint32(b, uint32(ci))
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(batches)))
	for _, batch := range batches {
		b = binary.BigEndian.AppendUint64(b, batch.slot)
		b = binary.BigEndian.AppendUint32(b, uint32(len(batch.ops)))
		for _, op := range batch.ops {
			if (op.Kind != OpUpsert && op.Kind != OpDelete) || len(op.Row) != len(cols) || op.Row[p] != scope.Partition {
				return nil, errInvalidSnapshot
			}
			b = append(b, byte(op.Kind))
			for _, x := range op.Row {
				var ok bool
				b, ok = appendEncodedCell(b, x)
				if !ok {
					return nil, errInvalidSnapshot
				}
			}
		}
	}
	if len(b) > maxSnapshotBytes {
		return nil, errInvalidSnapshot
	}
	return b, nil
}

func applyFeed(base Snapshot, data []byte) (Snapshot, error) {
	if len(data) > maxSnapshotBytes || !bytes.HasPrefix(data, []byte(feedMagic)) {
		return Snapshot{}, errInvalidSnapshot
	}
	r := bytes.NewBuffer(data[len(feedMagic):])
	bad := false
	take := func(n int) []byte {
		if n < 0 || n > r.Len() {
			bad = true
			return nil
		}
		return r.Next(n)
	}
	size := func() int {
		b := take(4)
		if bad {
			return 0
		}
		return int(binary.BigEndian.Uint32(b))
	}
	number := func() uint64 {
		b := take(8)
		if bad {
			return 0
		}
		return binary.BigEndian.Uint64(b)
	}
	text := func() string { return string(take(size())) }

	sourceID, part, table := text(), text(), text()
	fromSlot, toSlot := number(), number()
	colCount := size()
	if bad || sourceID != base.SourceID || part != base.Partition || table != base.Table || fromSlot != base.Slot || toSlot <= fromSlot || colCount != len(base.Columns) {
		return Snapshot{}, errInvalidSnapshot
	}
	for i := 0; i < colCount; i++ {
		if text() != base.Columns[i] {
			return Snapshot{}, errInvalidSnapshot
		}
	}
	pkCount := size()
	if bad || pkCount <= 0 || pkCount > colCount {
		return Snapshot{}, errInvalidSnapshot
	}
	pkCols := make([]int, pkCount)
	for i := 0; i < pkCount; i++ {
		ci := size()
		if bad || ci < 0 || ci >= colCount {
			return Snapshot{}, errInvalidSnapshot
		}
		pkCols[i] = ci
	}
	p := slices.Index(base.Columns, "partition_id")
	if p < 0 {
		return Snapshot{}, errInvalidSnapshot
	}

	rowMap := make(map[string][]any, len(base.Rows))
	for _, row := range base.Rows {
		k, ok := typedRowKey(row, pkCols)
		if !ok {
			return Snapshot{}, errInvalidSnapshot
		}
		rowMap[k] = slices.Clone(row)
	}

	batchCount := size()
	if bad || batchCount <= 0 {
		return Snapshot{}, errInvalidSnapshot
	}
	for bi := 0; bi < batchCount; bi++ {
		slot := number()
		opCount := size()
		if bad || slot <= fromSlot || slot > toSlot || opCount <= 0 {
			return Snapshot{}, errInvalidSnapshot
		}
		for oi := 0; oi < opCount; oi++ {
			kindTag := take(1)
			if bad || len(kindTag) != 1 {
				return Snapshot{}, errInvalidSnapshot
			}
			kind := ChangeOpKind(kindTag[0])
			row := make([]any, colCount)
			for ci := 0; ci < colCount; ci++ {
				tag := take(1)
				if bad || len(tag) != 1 {
					return Snapshot{}, errInvalidSnapshot
				}
				switch tag[0] {
				case 0:
				case 1:
					row[ci] = int64(number())
				case 2:
					row[ci] = math.Float64frombits(number())
				case 3:
					row[ci] = text()
				case 4:
					row[ci] = bytes.Clone(take(size()))
				default:
					return Snapshot{}, errInvalidSnapshot
				}
			}
			if bad || row[p] != base.Partition {
				return Snapshot{}, errInvalidSnapshot
			}
			pk, ok := typedRowKey(row, pkCols)
			if !ok {
				return Snapshot{}, errInvalidSnapshot
			}
			switch kind {
			case OpUpsert:
				rowMap[pk] = row
			case OpDelete:
				delete(rowMap, pk)
			default:
				return Snapshot{}, errInvalidSnapshot
			}
		}
	}
	if bad || r.Len() != 0 {
		return Snapshot{}, errInvalidSnapshot
	}

	// Materialize in deterministic typed PK order.
	keys := make([]string, 0, len(rowMap))
	for k := range rowMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	rows := make([][]any, 0, len(keys))
	for _, k := range keys {
		rows = append(rows, rowMap[k])
	}
	return Snapshot{
		SourceID:  base.SourceID,
		Partition: base.Partition,
		Table:     base.Table,
		Slot:      toSlot,
		Columns:   slices.Clone(base.Columns),
		Rows:      rows,
	}, nil
}
