package partition

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/s2"
)

const (
	defaultDiskCacheMaxBytes = 64 << 20
	diskCacheMagic           = "RHC1"
)

// Scope identifies one table partition served to a learner.
// Rhiza enforces partition isolation and caching by Scope, while the
// embedding application (such as Grant) handles authentication and authorization.
type Scope struct {
	SourceID  string
	Table     string
	Partition string
}

func (s Scope) valid() bool {
	return s.SourceID != "" && !strings.ContainsRune(s.SourceID, 0) &&
		validName(s.Table) &&
		s.Partition != "" && !strings.ContainsRune(s.Partition, 0)
}

func (s Scope) key() string {
	sum := sha256.Sum256([]byte(s.SourceID + "\x00" + s.Table + "\x00" + s.Partition))
	return hex.EncodeToString(sum[:])
}

// ResolvedSource binds an authorized Scope to its underlying Source and MAC key.
type ResolvedSource struct {
	Scope  Scope
	Source Source
	// Key signs responses with X-Rhiza-MAC. Required for authenticated learners.
	Key string
}

// SourceResolver lets an embedding application authenticate requests and enforce
// per-partition access control before Rhiza reads, caches, or serves data.
type SourceResolver func(r *http.Request) (ResolvedSource, error)

// HTTPError allows a SourceResolver to return a specific HTTP status code
// (such as 401 Unauthorized or 403 Forbidden).
type HTTPError struct {
	Code int
	Err  error
}

func (e *HTTPError) Error() string {
	if e.Err != nil {
		return e.Err.Error()
	}
	return http.StatusText(e.Code)
}

func (e *HTTPError) Unwrap() error { return e.Err }

type cachedSnapshot struct {
	base    *baseline
	s2Body  []byte
	s2Coded bool
}

func buildCachedSnapshot(s Snapshot) (*cachedSnapshot, error) {
	base, err := pack(s)
	if err != nil {
		return nil, err
	}
	wireBody, coding := adaptiveBlock(base.body)
	return &cachedSnapshot{
		base:    base,
		s2Body:  wireBody,
		s2Coded: coding == blockCoding,
	}, nil
}

// flightGroup deduplicates concurrent snapshot builds for the same key.
// Waiters respect their own ctx cancellation without poisoning the shared build.
type flightGroup[V any] struct {
	mu    sync.Mutex
	calls map[string]*flightCall[V]
}

type flightCall[V any] struct {
	done chan struct{}
	val  V
	err  error
}

func (g *flightGroup[V]) Do(ctx context.Context, key string, fn func() (V, error)) (V, error, bool) {
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*flightCall[V])
	}
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		select {
		case <-c.done:
			return c.val, c.err, true
		case <-ctx.Done():
			var zero V
			return zero, ctx.Err(), false
		}
	}
	c := &flightCall[V]{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	go func() {
		defer func() {
			if r := recover(); r != nil && c.err == nil {
				c.err = errors.New("partition snapshot build panicked")
			}
			close(c.done)
			g.mu.Lock()
			delete(g.calls, key)
			g.mu.Unlock()
		}()
		c.val, c.err = fn()
	}()

	select {
	case <-c.done:
		return c.val, c.err, false
	case <-ctx.Done():
		var zero V
		return zero, ctx.Err(), false
	}
}

// DiskCache stores encoded and optionally S2-compressed partition snapshots on
// disk, keyed by (SourceID, Table, Partition, Slot) with exact-size LRU eviction.
type DiskCache struct {
	dir      string
	maxBytes int64

	mu       sync.Mutex
	inMem    map[string]*cachedSnapshot
	sizes    map[string]int64
	accessed map[string]time.Time
	total    int64
}

// NewDiskCache creates a bounded disk-backed snapshot cache in dir.
// If dir is empty, an in-memory bounded cache is used.
func NewDiskCache(dir string, maxBytes int64) (*DiskCache, error) {
	if maxBytes <= 0 {
		maxBytes = defaultDiskCacheMaxBytes
	}
	if dir != "" {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return nil, err
		}
	}
	c := &DiskCache{
		dir:      dir,
		maxBytes: maxBytes,
		inMem:    make(map[string]*cachedSnapshot),
		sizes:    make(map[string]int64),
		accessed: make(map[string]time.Time),
	}
	if dir != "" {
		c.scanExisting()
	}
	return c, nil
}

func cacheSlotKey(scope Scope, slot uint64) string {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], slot)
	sum := sha256.Sum256(append([]byte(scope.SourceID+"\x00"+scope.Table+"\x00"+scope.Partition+"\x00"), buf[:]...))
	return hex.EncodeToString(sum[:])
}

func (c *DiskCache) scanExisting() {
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if strings.HasPrefix(e.Name(), ".tmp-") {
			_ = os.Remove(filepath.Join(c.dir, e.Name()))
			continue
		}
		if filepath.Ext(e.Name()) != ".rhc" {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		key := e.Name()[:len(e.Name())-4]
		sz := info.Size()
		c.sizes[key] = sz
		c.total += sz
		c.accessed[key] = info.ModTime()
	}
	c.evictLocked()
}

func matchesScopeSlot(snap *cachedSnapshot, scope Scope, slot uint64) bool {
	return snap != nil && snap.base != nil &&
		snap.base.source == scope.SourceID &&
		snap.base.table == scope.Table &&
		snap.base.partition == scope.Partition &&
		snap.base.slot == slot
}

// Get loads a cached snapshot for (scope, slot) from memory or disk.
func (c *DiskCache) Get(scope Scope, slot uint64) (*cachedSnapshot, bool) {
	if c == nil || !scope.valid() || slot == 0 {
		return nil, false
	}
	key := cacheSlotKey(scope, slot)

	c.mu.Lock()
	if snap, ok := c.inMem[key]; ok {
		if !matchesScopeSlot(snap, scope, slot) {
			c.mu.Unlock()
			return nil, false
		}
		c.accessed[key] = time.Now()
		c.mu.Unlock()
		return snap, true
	}
	dir := c.dir
	c.mu.Unlock()
	if dir == "" {
		return nil, false
	}
	data, err := os.ReadFile(filepath.Join(dir, key+".rhc"))
	if err != nil {
		return nil, false
	}
	snap, err := decodeDiskCacheRecord(data)
	if err != nil || !matchesScopeSlot(snap, scope, slot) {
		return nil, false
	}
	c.mu.Lock()
	if existing, ok := c.inMem[key]; ok && matchesScopeSlot(existing, scope, slot) {
		c.accessed[key] = time.Now()
		c.mu.Unlock()
		return existing, true
	}
	// Only populate inMem if the entry is still tracked on disk; if a
	// concurrent evictLocked() deleted key while we read it, do not resurrect
	// a diskless ghost entry.
	if _, tracked := c.sizes[key]; tracked {
		c.inMem[key] = snap
		c.accessed[key] = time.Now()
	}
	c.mu.Unlock()
	return snap, true
}

// Put stores a built snapshot in memory and atomically on disk.
func (c *DiskCache) Put(snap *cachedSnapshot) error {
	if c == nil || snap == nil || snap.base == nil {
		return nil
	}
	scope := Scope{SourceID: snap.base.source, Table: snap.base.table, Partition: snap.base.partition}
	if !scope.valid() || snap.base.slot == 0 {
		return nil
	}
	key := cacheSlotKey(scope, snap.base.slot)
	record := encodeDiskCacheRecord(snap)
	size := int64(len(record))
	if size > c.maxBytes {
		return nil
	}

	var tmpName string
	if c.dir != "" {
		tmp, err := os.CreateTemp(c.dir, ".tmp-"+key+"-*")
		if err != nil {
			return err
		}
		tmpName = tmp.Name()
		_, writeErr := tmp.Write(record)
		closeErr := tmp.Close()
		if writeErr != nil || closeErr != nil {
			_ = os.Remove(tmpName)
			if writeErr != nil {
				return writeErr
			}
			return closeErr
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if tmpName != "" {
		if err := os.Rename(tmpName, filepath.Join(c.dir, key+".rhc")); err != nil {
			_ = os.Remove(tmpName)
			return err
		}
	}
	if old, exists := c.sizes[key]; exists {
		c.total -= old
	}
	c.sizes[key] = size
	c.total += size
	c.inMem[key] = snap
	c.accessed[key] = time.Now()
	c.evictLocked()
	return nil
}

func (c *DiskCache) evictLocked() {
	if c.total <= c.maxBytes {
		return
	}
	type item struct {
		key string
		at  time.Time
	}
	items := make([]item, 0, len(c.accessed))
	for k, t := range c.accessed {
		items = append(items, item{key: k, at: t})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].at.Before(items[j].at) })
	for _, it := range items {
		if c.total <= c.maxBytes {
			break
		}
		sz := c.sizes[it.key]
		delete(c.inMem, it.key)
		delete(c.sizes, it.key)
		delete(c.accessed, it.key)
		if c.dir != "" {
			_ = os.Remove(filepath.Join(c.dir, it.key+".rhc"))
		}
		if sz > c.total {
			c.total = 0
		} else {
			c.total -= sz
		}
	}
}

func encodeDiskCacheRecord(snap *cachedSnapshot) []byte {
	var flags byte
	if snap.s2Coded {
		flags = 1
	}
	rawLen := len(snap.base.body)
	s2Len := 0
	if snap.s2Coded {
		s2Len = len(snap.s2Body)
	}
	buf := make([]byte, 0, len(diskCacheMagic)+1+8+rawLen+s2Len)
	buf = append(buf, diskCacheMagic...)
	buf = append(buf, flags)
	buf = binary.BigEndian.AppendUint32(buf, uint32(rawLen))
	buf = binary.BigEndian.AppendUint32(buf, uint32(s2Len))
	buf = append(buf, snap.base.body...)
	if snap.s2Coded {
		buf = append(buf, snap.s2Body...)
	}
	return buf
}

func decodeDiskCacheRecord(data []byte) (*cachedSnapshot, error) {
	headerLen := len(diskCacheMagic) + 1 + 8
	if len(data) < headerLen || string(data[:len(diskCacheMagic)]) != diskCacheMagic {
		return nil, errors.New("invalid disk cache record")
	}
	flags := data[len(diskCacheMagic)]
	rawLen := int(binary.BigEndian.Uint32(data[len(diskCacheMagic)+1 : len(diskCacheMagic)+5]))
	s2Len := int(binary.BigEndian.Uint32(data[len(diskCacheMagic)+5 : headerLen]))
	if rawLen <= 0 || rawLen > 64<<20 || s2Len < 0 || s2Len > maxSnapshotBytes || headerLen+rawLen+s2Len != len(data) {
		return nil, errors.New("corrupt disk cache record")
	}
	rawBody := append([]byte(nil), data[headerLen:headerLen+rawLen]...)
	l := Limits{MaxRows: 1_000_000, MaxBytes: 64 << 20}
	s, err := decodeRows(rawBody, l, nil)
	if err != nil {
		return nil, err
	}
	base, err := packLimited(s, l, true)
	if err != nil {
		return nil, err
	}
	s2Coded := flags&1 != 0
	s2Body := rawBody
	if s2Coded {
		s2Body = append([]byte(nil), data[headerLen+rawLen:]...)
		n, err := s2.DecodedLen(s2Body)
		if err != nil || n != rawLen {
			return nil, errors.New("corrupt cached s2 block")
		}
	}
	return &cachedSnapshot{
		base:    base,
		s2Body:  s2Body,
		s2Coded: s2Coded,
	}, nil
}
