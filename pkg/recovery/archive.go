package recovery

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	objmetrics "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
	"golang.org/x/sync/errgroup"
)

const (
	maxExtentSize      = 8 << 20
	maxExtentItems     = 1024
	maxExtentPayload   = maxExtentSize - extentHeaderSize - archiveCRCSize - 8
	maxHeadSize        = 64 << 10
	maxArchiveHeadSize = headHeaderSize + 16 + maxExtentPayload + sha256.Size + archiveCRCSize
	maxPublishRetries  = 8
	maxCachedExtents   = 2
	archivePinLease    = 2 * time.Minute
)

var archiveSyncTimeout = 5 * time.Minute

var (
	ErrArchiveClosed = errors.New("archive manager is closed")
	ErrArchiveBusy   = errors.New("archive maintenance is active")
	// ErrActiveGCLock is only a pre-entry refusal by a live GC lease.
	// Direct callers still observe ErrArchiveBusy through errors.Is.
	ErrActiveGCLock error = activeGCLockError{}
	// ErrActiveRecoveryPin identifies only the trim guard's live-pin refusal.
	// It retains ErrArchiveBusy compatibility without conflating lock failures.
	ErrActiveRecoveryPin   error = activeRecoveryPinError{}
	ErrArchiveSealed             = errors.New("archive is sealed for recovery")
	errArchiveStateChanged       = errors.New("archive state changed during I/O")
)

type activeRecoveryPinError struct{}

func (activeRecoveryPinError) Error() string { return ErrArchiveBusy.Error() }
func (activeRecoveryPinError) Unwrap() error { return ErrArchiveBusy }

type activeGCLockError struct{}

func (activeGCLockError) Error() string { return ErrArchiveBusy.Error() }
func (activeGCLockError) Unwrap() error { return ErrArchiveBusy }

type Extent struct {
	ConfigID       uint                   `json:"config_id"`
	Start          quepaxa.Slot           `json:"start"`
	End            quepaxa.Slot           `json:"end"`
	StartPrefix    [32]byte               `json:"start_prefix"`
	EndPrefix      [32]byte               `json:"end_prefix"`
	PreviousHash   [32]byte               `json:"previous_hash"`
	PreviousObject uint64                 `json:"previous_object"`
	Decisions      []quepaxa.DecidedValue `json:"decisions"`
	hash           [32]byte
	object         uint64
	prefixes       [][32]byte
	inline         []byte
}

type archiveHead struct {
	InlineFormat  bool           `json:"-"`
	Inline        []byte         `json:"-"`
	Maintenance   *archiveGCLock `json:"-"`
	ConfigID      uint           `json:"config_id"`
	Generation    uint64
	Base          quepaxa.Slot            `json:"base"`
	BasePrefix    [32]byte                `json:"base_prefix"`
	BaseSeal      *quepaxa.CheckpointSeal `json:"base_seal,omitempty"`
	BaseDecision  *quepaxa.DecidedValue   `json:"base_decision,omitempty"`
	BaseAnchor    *archiveAnchorRef       `json:"base_anchor,omitempty"`
	LineageAnchor *archiveAnchorRef       `json:"lineage_anchor,omitempty"`
	Tip           quepaxa.Slot            `json:"tip"`
	TailHash      [32]byte                `json:"tail_hash"`
	TailObject    uint64                  `json:"tail_object"`
	Sealed        bool                    `json:"-"`
	SealOwner     [32]byte                `json:"-"`
}

// archiveAnchorRef identifies an externally fenced generation base. It is not
// a consensus certificate and can only be consumed through GenerationAnchor.
type archiveAnchorRef struct{ Hash [32]byte }

type archiveGCLock struct {
	OwnerID      string `json:"owner_id"`
	Generation   uint64 `json:"generation"`
	LeaseUntilMS int64  `json:"lease_until_unix_ms"`
	version      *objstore.ObjectVersion
}

type archiveRecoveryPin struct {
	OwnerID      string       `json:"owner_id"`
	Token        string       `json:"token"`
	Base         quepaxa.Slot `json:"base"`
	Tip          quepaxa.Slot `json:"tip"`
	TailHash     [32]byte     `json:"tail_hash"`
	TailObject   uint64       `json:"tail_object"`
	LeaseUntilMS int64        `json:"lease_until_unix_ms"`
	version      *objstore.ObjectVersion
}

// RecoverySnapshot pins one immutable archive head while a node replays its
// suffix, with or without a checkpoint recovery base.
type RecoverySnapshot struct {
	manager *Manager
	head    archiveHead
	refs    []Extent
	pinKey  string
	pin     archiveRecoveryPin
}

type source interface {
	DecisionsFromBounded(quepaxa.Slot, int, int) ([]quepaxa.DecidedValue, quepaxa.Slot, error)
	PrefixHash(quepaxa.Slot) ([32]byte, bool)
	Tip() quepaxa.Slot
}

type syncBatch struct {
	target quepaxa.Slot
	done   chan struct{}
	err    error
}

type extentObject struct {
	hash [32]byte
	id   uint64
}

type Manager struct {
	validateValue func([]byte) error
	compression   atomic.Bool
	inline        atomic.Bool

	requireExistingHead bool

	appendOnly        bool
	bucket            objstore.Bucket
	prefix            string
	configID          uint
	mu                sync.Mutex
	transitionMu      sync.Mutex
	extents           []Extent // Immutable external prefix; copy the replaceable inline tail under mu.
	chainChecked      bool     // Every join back to BasePrefix was checked.
	cache             map[extentObject]Extent
	cacheLRU          []extentObject
	cacheMu           sync.Mutex
	reads             map[extentObject]*extentRead
	head              archiveHead
	tip               quepaxa.Slot
	headCAS           *objstore.ObjectVersion
	cachedFreePubLock *archiveGCLock
	cas               bool
	batchMu           sync.Mutex
	batch             *syncBatch
	ctx               context.Context
	cancel            context.CancelFunc
	batchWG           sync.WaitGroup
	groupDelay        time.Duration
	closed            bool
	gcMu              sync.Mutex
	readMu            sync.Mutex
	readCond          *sync.Cond
	readers           int
}

// NewAppendOnlyManager opens an HA namespace without online deletion.
func NewAppendOnlyManager(bucket objstore.Bucket, prefix string, configID uint) (*Manager, error) {
	return NewAppendOnlyManagerWithValueValidator(bucket, prefix, configID, nil)
}

// NewAppendOnlyManagerWithValueValidator binds the startup-selected execution
// policy before any archive reads. Nil preserves the legacy value budget.
func NewAppendOnlyManagerWithValueValidator(bucket objstore.Bucket, prefix string, configID uint, validateValue func([]byte) error) (*Manager, error) {
	if bucket == nil {
		return nil, fmt.Errorf("append-only archive requires an object store")
	}
	options := bucket.SupportedObjectUploadOptions()
	if !slices.Contains(options, objstore.IfNotExists) || !slices.Contains(options, objstore.IfMatch) {
		return nil, fmt.Errorf("append-only archive requires conditional object writes")
	}
	m := NewManager(bucket, prefix, configID)
	m.validateValue = validateValue
	m.appendOnly = true
	return m, nil
}

// EnableArchiveCompression opts future append-only publications into S2
// blocks. Call after validating cluster policy, before starting publication.
// Reading either format does not require opting into compressed writes.
func (m *Manager) EnableArchiveCompression(ctx context.Context) error {
	return m.enableArchiveCodec(ctx, ArchiveCodecS2)
}

// NewManager opens one archive namespace. configID is the immutable archive
// identity, not Core.ConfigID(): certificates inside extents may span multiple
// consensus configurations. Keep this identity stable during voter replacement.
func NewManager(bucket objstore.Bucket, prefix string, configID uint) *Manager {
	options := bucket.SupportedObjectUploadOptions()
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{bucket: bucket, prefix: prefix, configID: configID, cas: slices.Contains(options, objstore.IfMatch) && slices.Contains(options, objstore.IfNotExists), cache: make(map[extentObject]Extent), ctx: ctx, cancel: cancel}
	m.readCond = sync.NewCond(&m.readMu)
	return m
}

// SetGroupDelay selects the linger for cost-oriented batching. The default
// profile coalesces during publication admission without a separate timer.
func (m *Manager) SetGroupDelay(delay time.Duration) {
	if delay > 0 {
		m.groupDelay = delay
	}
}

func (m *Manager) Close() {
	m.batchMu.Lock()
	if !m.closed {
		m.closed = true
		m.cancel()
	}
	m.batchMu.Unlock()
	m.batchWG.Wait()
}

func (m *Manager) Load(ctx context.Context) error {
	return m.LoadForCatchUp(ctx, 0)
}

// LoadForCatchUp uses the local decided tip only to choose the first read.
// It is not evidence of remote publication or a minimum required archive tip.
func (m *Manager) LoadForCatchUp(ctx context.Context, decided quepaxa.Slot) error {
	return m.loadWithRetries(ctx, make(map[extentObject]Extent), maxPublishRetries, decided)
}

func (m *Manager) loadWithRetries(ctx context.Context, verified map[extentObject]Extent, attempts int, decided quepaxa.Slot) error {
	// Keep validated immutable references across HEAD retries. A live writer
	// must not force each retry to download the entire historical chain again.
	for range attempts {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := m.loadHeadWithHint(ctx, verified, false, decided); !errors.Is(err, errArchiveStateChanged) {
			return err
		}
		decided = 0
	}
	return fmt.Errorf("shared archive state changed too often")
}

func (m *Manager) loadLocked(ctx context.Context, verified map[extentObject]Extent) error {
	return m.loadHead(ctx, verified, false)
}

func (m *Manager) loadHead(ctx context.Context, verified map[extentObject]Extent, fixed bool) error {
	return m.loadHeadWithHint(ctx, verified, fixed, 0)
}

func (m *Manager) loadHeadWithHint(ctx context.Context, verified map[extentObject]Extent, fixed bool, decided quepaxa.Slot) error {
	m.mu.Lock()
	oldHead, oldCAS, oldChainChecked := m.head, m.headCAS, m.chainChecked
	m.mu.Unlock()
	if m.inline.Load() && oldCAS != nil && !oldHead.InlineFormat {
		return fmt.Errorf("inline archive requires an inline head")
	}
	name := m.key("archive/head.bin")
	knownCAS := oldCAS
	if !fixed && oldCAS != nil && !oldChainChecked && oldHead.Tip > oldHead.Base {
		knownCAS = nil
	}
	getFirst := !fixed && oldCAS != nil && decided > oldHead.Tip
	attributes, headData, unchanged, err := m.readObjectSnapshot(ctx, name, knownCAS, oldHead.Tip == 0, maxInlineHeadSize, !fixed, getFirst)
	if err != nil {
		if fixed {
			return fmt.Errorf("read required archive head: %w", err)
		}
		if !m.bucket.IsObjNotFoundErr(err) {
			return err
		}
		unsupported := false
		if err := m.bucket.Iter(ctx, m.key("archive/extents"), func(string) error { unsupported = true; return nil }); err != nil {
			return err
		}
		if unsupported {
			return fmt.Errorf("unsupported shared archive layout")
		}
		if oldHead.Tip != 0 {
			return fmt.Errorf("shared archive head disappeared")
		}
		m.mu.Lock()
		if !sameNullableObjectVersion(m.headCAS, oldCAS) {
			m.mu.Unlock()
			return errArchiveStateChanged
		}
		m.extents, m.head, m.tip, m.headCAS = nil, archiveHead{ConfigID: m.configID}, 0, nil
		m.chainChecked = false
		m.mu.Unlock()
		return nil
	}
	if unchanged {
		return nil
	}
	head, err := decodeHead(headData)
	if err != nil {
		return err
	}
	return m.validateLoadedHead(ctx, verified, fixed, head, attributes, oldCAS)
}

// Ordinary loads and publication readbacks both validate the chain against
// the same local snapshot, then recheck live HEAD before installation.
func (m *Manager) validateLoadedHead(ctx context.Context, verified map[extentObject]Extent, fixed bool, head archiveHead, attributes objstore.ObjectAttributes, oldCAS *objstore.ObjectVersion) error {
	m.mu.Lock()
	oldExtents, oldTail := m.splitRefsLocked()
	oldHead := m.head
	chainChecked := m.chainChecked
	unchanged := sameNullableObjectVersion(m.headCAS, oldCAS)
	m.mu.Unlock()
	if !unchanged {
		return errArchiveStateChanged
	}
	if m.inline.Load() && !head.InlineFormat {
		return fmt.Errorf("inline archive requires an inline head")
	}
	var err error
	if head.ConfigID != m.configID || head.Generation == 0 || head.Tip < head.Base || (head.Tip > head.Base) != (head.TailHash != [32]byte{}) {
		return fmt.Errorf("invalid shared archive head")
	}
	if fixed && head.Tip-head.Base > maxReadOnlyDecisions {
		return fmt.Errorf("read-only archive suffix exceeds decision limit")
	}
	if head.BaseAnchor != nil && (head.BaseSeal != nil || head.BaseDecision != nil) {
		return fmt.Errorf("invalid shared archive mixed recovery base")
	}
	if head.Base > 0 && (head.BaseSeal == nil || head.BaseDecision == nil || head.BaseSeal.Index != head.Base || head.BaseSeal.PrefixHash != head.BasePrefix) && (head.BaseAnchor == nil || head.BaseAnchor.Hash == ([32]byte{})) {
		return fmt.Errorf("invalid shared archive recovery base")
	}
	extents := make([]Extent, 0)
	if oldHead.Sealed && !archiveHeadsEqual(oldHead, head) || head.Generation < oldHead.Generation || head.Base < oldHead.Base || head.Tip < oldHead.Tip || oldHead.ConfigID != 0 && head.Base == oldHead.Base && !archiveBaseEqual(head, oldHead) {
		return fmt.Errorf("shared archive head regressed or changed recovery base")
	}
	var known map[extentObject]int
	var appendPrefix []Extent
	// Inline tails are replaced, not appended to. Reuse only the verified
	// external prefix; an old inline hash never proves an object exists.
	overlapTip := oldHead.Tip
	overlapHash, overlapObject := oldHead.TailHash, oldHead.TailObject
	if len(oldTail.inline) != 0 {
		overlapTip, overlapHash, overlapObject = oldTail.Start-1, oldTail.PreviousHash, oldTail.PreviousObject
	}
	hash, object, end := head.TailHash, head.TailObject, head.Tip
	if len(head.Inline) != 0 {
		tail, err := m.decodeStoredExtent(head.Inline, hash, object)
		if err != nil {
			return err
		}
		if tail.End != end || end <= head.Base {
			return fmt.Errorf("invalid inline archive tail")
		}
		tail.inline = head.Inline
		extents = append(extents, extentRef(tail))
		hash, object, end = tail.PreviousHash, tail.PreviousObject, tail.Start-1
	}
	reused := false
	for end > head.Base {
		if fixed && len(extents) >= maxReadOnlyDecisions {
			return fmt.Errorf("read-only archive suffix exceeds extent limit")
		}
		if hash == ([32]byte{}) {
			return fmt.Errorf("invalid shared archive block chain")
		}
		// No old reference can end beyond the validated tip. On a normal
		// append the first overlap is its exact immutable tail, so neither
		// index nor copy the old chain. Trim and repacking still use the
		// general overlap path below.
		if end <= overlapTip && len(oldExtents) != 0 && known == nil {
			tail := oldExtents[len(oldExtents)-1]
			if chainChecked && !fixed && oldCAS != nil && (head.Tip > oldHead.Tip || head.InlineFormat) && end == overlapTip &&
				end == tail.End && hash == tail.hash && object == tail.object &&
				hash == overlapHash && object == overlapObject && archiveBaseEqual(head, oldHead) {
				appendPrefix = oldExtents
				break
			}
			known = make(map[extentObject]int, len(oldExtents))
			for i, ref := range oldExtents {
				known[extentObject{hash: ref.hash, id: ref.object}] = i
			}
		}
		if index, ok := known[extentObject{hash: hash, id: object}]; ok && oldExtents[index].End == end {
			prefix := make([]Extent, 0, index+1)
			for _, ref := range oldExtents[:index+1] {
				if ref.End > head.Base {
					prefix = append(prefix, ref)
				}
			}
			slices.Reverse(extents)
			extents = append(prefix, extents...)
			end = head.Base
			reused = true
			break
		}
		key := extentObject{hash: hash, id: object}
		extent, ok := verified[key]
		if !ok {
			extent, err = m.readExtent(ctx, hash, object)
			if err != nil {
				return err
			}
			extent = extentRef(extent)
			verified[key] = extent
		}
		if extent.End != end {
			return fmt.Errorf("invalid shared archive block chain")
		}
		extents = append(extents, extentRef(extent))
		hash, object, end = extent.PreviousHash, extent.PreviousObject, extent.Start-1
	}
	if !reused {
		slices.Reverse(extents)
	}
	if len(extents) != 0 && extents[0].Start <= head.Base {
		extent, err := m.readExtentRef(ctx, extents[0])
		if err != nil {
			return err
		}
		offset := int(head.Base - extent.Start + 1)
		extent.Decisions = append([]quepaxa.DecidedValue(nil), extent.Decisions[offset:]...)
		extent.Start = head.Base + 1
		extent.StartPrefix = head.BasePrefix
		if err := m.validateExtent(extent); err != nil {
			return fmt.Errorf("invalid shared archive checkpoint boundary: %w", err)
		}
		extents[0].Start = extent.Start
		extents[0].StartPrefix = extent.StartPrefix
	}
	next, prefix := head.Base+1, head.BasePrefix
	if appendPrefix != nil {
		tail := appendPrefix[len(appendPrefix)-1]
		next, prefix = tail.End+1, tail.EndPrefix
	}
	for i, extent := range extents {
		if extent.Start != next || extent.StartPrefix != prefix {
			return fmt.Errorf("invalid shared archive block chain")
		}
		next, prefix = extent.End+1, extent.EndPrefix
		extents[i] = extentRef(extents[i])
	}
	if next-1 != head.Tip {
		return fmt.Errorf("shared archive head tip mismatch")
	}
	finalAttributes := attributes
	if !fixed {
		finalAttributes, err = m.bucket.Attributes(ctx, m.key("archive/head.bin"))
	}
	if err != nil || !fixed && !sameObjectVersion(attributes.Version, finalAttributes.Version) {
		if err != nil {
			return err
		}
		return errArchiveStateChanged
	}
	m.mu.Lock()
	if !sameNullableObjectVersion(m.headCAS, oldCAS) {
		m.mu.Unlock()
		return errArchiveStateChanged
	}
	if appendPrefix != nil {
		extents = (publishedExtents{prefix: appendPrefix, suffix: extents}).metadata(m.extents)
	}
	m.extents, m.head, m.tip, m.headCAS = extents, head, head.Tip, finalAttributes.Version
	m.chainChecked = true
	m.mu.Unlock()
	return nil
}

func (m *Manager) readStableObject(ctx context.Context, name string, known *objstore.ObjectVersion, allowMissing bool, limit int64) (objstore.ObjectAttributes, []byte, bool, error) {
	return m.readObjectSnapshot(ctx, name, known, allowMissing, limit, false, false)
}

func (m *Manager) readObjectSnapshot(ctx context.Context, name string, known *objstore.ObjectVersion, allowMissing bool, limit int64, callerRechecks, getFirst bool) (objstore.ObjectAttributes, []byte, bool, error) {
	if getFirst && callerRechecks {
		// Only a version bound to the GET body can replace the first HEAD.
		// validateLoadedHead still checks the live version after validation.
		r, version, err := objmetrics.OpenVersioned(ctx, m.bucket, name)
		if err != nil {
			return objstore.ObjectAttributes{}, nil, false, err
		}
		if r != nil {
			data, err := readLimitedObject(r, name, limit)
			return objstore.ObjectAttributes{Version: version}, data, false, errors.Join(err, r.Close())
		}
	}
	for range maxPublishRetries {
		beforeCtx := ctx
		if allowMissing {
			beforeCtx = objmetrics.WithExpectedNotFound(ctx)
		}
		before, err := m.bucket.Attributes(beforeCtx, name)
		if err != nil {
			return objstore.ObjectAttributes{}, nil, false, err
		}
		if sameObjectVersion(known, before.Version) {
			return before, nil, true, nil
		}
		// A live refresh rechecks HEAD after validating the block chain.
		// Bind the changed body to the first HEAD without an intermediate HEAD.
		if callerRechecks && !getFirst && known != nil && before.Version != nil {
			r, version, err := objmetrics.OpenVersioned(ctx, m.bucket, name)
			if err != nil {
				return objstore.ObjectAttributes{}, nil, false, err
			}
			if r != nil {
				data, err := readLimitedObject(r, name, limit)
				if err = errors.Join(err, r.Close()); err != nil {
					return objstore.ObjectAttributes{}, nil, false, err
				}
				if !sameObjectVersion(before.Version, version) {
					continue
				}
				return before, data, false, nil
			}
		}
		data, err := m.readObject(ctx, name, limit)
		if err != nil {
			return objstore.ObjectAttributes{}, nil, false, err
		}
		after, err := m.bucket.Attributes(ctx, name)
		if err != nil {
			return objstore.ObjectAttributes{}, nil, false, err
		}
		if sameObjectVersion(before.Version, after.Version) {
			return after, data, false, nil
		}
	}
	return objstore.ObjectAttributes{}, nil, false, fmt.Errorf("shared archive object did not stabilize")
}

func sameObjectVersion(a, b *objstore.ObjectVersion) bool {
	return a != nil && b != nil && *a == *b
}

func sameNullableObjectVersion(a, b *objstore.ObjectVersion) bool {
	return a == nil && b == nil || sameObjectVersion(a, b)
}

func archiveBaseEqual(a, b archiveHead) bool {
	if a.Base != b.Base || a.BasePrefix != b.BasePrefix {
		return false
	}
	return a.ConfigID == b.ConfigID && checkpointSealsEqual(a.BaseSeal, b.BaseSeal) && archiveDecisionsEqual(a.BaseDecision, b.BaseDecision) &&
		archiveAnchorsEqual(a.BaseAnchor, b.BaseAnchor) && archiveAnchorsEqual(a.LineageAnchor, b.LineageAnchor)
}

// CASSupported reports whether the shared mutable head can be published
// without regressing under concurrent writers.
func (m *Manager) CASSupported() bool { return m.cas }

// InitializeFencedGeneration publishes an empty archive whose first future
// decision follows an externally attested materialized generation base.
func (m *Manager) InitializeFencedGeneration(ctx context.Context, tip quepaxa.Slot, prefix, anchorHash [32]byte) error {
	if tip == 0 || prefix == ([32]byte{}) || anchorHash == ([32]byte{}) || !m.cas {
		return fmt.Errorf("invalid fenced generation archive base")
	}
	if m.inline.Load() {
		return errInlineGeneration
	}
	return m.withPublicationLock(ctx, "archive-initialize", func(ctx context.Context) error {
		m.transitionMu.Lock()
		defer m.transitionMu.Unlock()
		return m.initializeFencedGeneration(ctx, tip, prefix, anchorHash)
	})
}

func (m *Manager) initializeFencedGeneration(ctx context.Context, tip quepaxa.Slot, prefix, anchorHash [32]byte) error {
	if err := m.Load(ctx); err != nil {
		return err
	}
	m.mu.Lock()
	head, cas := m.head, m.headCAS
	m.mu.Unlock()
	want := archiveHead{ConfigID: m.configID, Generation: 1, Base: tip, BasePrefix: prefix, Tip: tip, BaseAnchor: &archiveAnchorRef{Hash: anchorHash}, LineageAnchor: &archiveAnchorRef{Hash: anchorHash}}
	if archiveHeadsEqual(head, want) {
		return nil
	}
	if head.Tip != 0 || head.Base != 0 {
		return fmt.Errorf("fenced generation archive is not empty")
	}
	if err := m.publishHead(ctx, want, cas); err != nil {
		return err
	}
	return m.Load(ctx)
}

// TrimThrough removes decisions covered by a certified checkpoint while
// retaining the authenticated prefix needed to validate the remaining tail.
func (m *Manager) TrimThrough(ctx context.Context, sealed quepaxa.SealedCheckpoint, decision quepaxa.DecidedValue) error {
	return m.withGCLock(ctx, "archive-trim", func(ctx context.Context) error {
		active, err := m.hasActiveRecoveryPins(ctx)
		if err != nil {
			return err
		}
		if active {
			m.traceArchiveBusy(ctx, "archive-trim", m.key("archive/recovery-pins"), "active_recovery_pin", "site", true)
			return ErrActiveRecoveryPin
		}
		return m.withPublicationLock(ctx, "archive-trim", func(ctx context.Context) error {
			if err := m.Load(ctx); err != nil {
				return err
			}
			return m.trimThrough(ctx, sealed, decision)
		})
	})
}

func (m *Manager) trimThrough(ctx context.Context, sealed quepaxa.SealedCheckpoint, decision quepaxa.DecidedValue) error {
	through, prefix := sealed.Index, sealed.PrefixHash
	if err := validateArchivePayloadWithValueValidator(decision.Value, decision.Certificate, m.validateValue); err != nil {
		return fmt.Errorf("archive trim decision: %w", err)
	}
	encoded, err := quepaxa.EncodeCheckpointSeal(sealed.CheckpointSeal)
	if err != nil || !bytes.Equal(encoded, decision.Value) || decision.Slot != sealed.DecisionSlot {
		return fmt.Errorf("archive trim requires the certified checkpoint decision")
	}
	m.transitionMu.Lock()
	defer m.transitionMu.Unlock()
	for attempt := 0; attempt < maxPublishRetries; attempt++ {
		m.mu.Lock()
		head, tip, refs, headCAS := m.head, m.tip, slices.Clone(m.extents), m.headCAS
		m.mu.Unlock()
		if head.Sealed {
			return ErrArchiveSealed
		}
		if through <= head.Base {
			return nil
		}
		if through > tip {
			return fmt.Errorf("archive tip %d is behind trim slot %d", tip, through)
		}
		if head.Generation == ^uint64(0) {
			return fmt.Errorf("archive generation exhausted")
		}
		sealCopy, decisionCopy := sealed.CheckpointSeal, decision
		head.Base, head.BasePrefix, head.BaseSeal, head.BaseDecision, head.BaseAnchor = through, prefix, &sealCopy, &decisionCopy, nil
		head.Generation++
		extents := make([]Extent, 0, len(refs))
		for _, extent := range refs {
			if extent.End <= through {
				continue
			}
			if extent.Start <= through {
				extent.Start = through + 1
				extent.StartPrefix = prefix
				if len(extent.inline) != 0 {
					var err error
					extent, err = m.trimInlineTail(&head, extent)
					if err != nil {
						return err
					}
				}
			}
			extents = append(extents, extentRef(extent))
		}
		if through == tip {
			head.TailHash, head.TailObject = [32]byte{}, 0
			head.Inline = nil
		}
		if err := m.publishHead(ctx, head, headCAS); err == nil {
			if m.cas {
				return m.refreshPublishedHead(ctx, head, headCAS, extents)
			}
			m.mu.Lock()
			m.extents, m.head = extents, head
			m.chainChecked = false
			m.mu.Unlock()
			return nil
		} else if !m.cas {
			return err
		}
		if err := m.Load(ctx); err != nil {
			return err
		}
	}
	return fmt.Errorf("shared archive trim conflicted too many times")
}

func (m *Manager) refreshPublishedHead(ctx context.Context, expected archiveHead, priorCAS *objstore.ObjectVersion, refs []Extent) error {
	metadata := make([]Extent, len(refs))
	for i := range refs {
		metadata[i] = extentRef(refs[i])
	}
	return m.installPublishedHead(ctx, expected, priorCAS, publishedExtents{prefix: metadata, candidates: refs})
}

type publishedExtents struct {
	prefix, suffix []Extent // exact metadata used for publication
	candidates     []Extent // bounded cache input for ordinary appends
	chainChecked   bool
}

// Called under mu after readback and version checks. Only the current chain
// owns spare capacity. A detached snapshot must never write into that space.
func (p publishedExtents) metadata(current []Extent) []Extent {
	if len(p.suffix) == 0 {
		return p.prefix
	}
	n := len(p.prefix)
	if n > 0 && len(current) >= n && &current[0] == &p.prefix[0] &&
		(len(current) == n || len(current) == n+1 && len(current[n].inline) != 0) {
		return append(current[:n], p.suffix...)
	}
	return append(slices.Clip(p.prefix), p.suffix...)
}

func (m *Manager) installPublishedHead(ctx context.Context, expected archiveHead, priorCAS *objstore.ObjectVersion, publication publishedExtents, uploaded ...*objstore.ObjectVersion) error {
	if len(uploaded) == 1 && uploaded[0] != nil && uploaded[0].Value != "" && m.cas {
		// Conditional single-shot PUT returned a strong ETag directly from the
		// object store. Skip redundant GET+HEAD readback; the next write uses
		// If-Match on this exact version.
		m.mu.Lock()
		if !sameNullableObjectVersion(m.headCAS, priorCAS) {
			if archiveHeadsEqual(m.head, expected) && sameObjectVersion(m.headCAS, uploaded[0]) {
				m.mu.Unlock()
				return nil
			}
			m.mu.Unlock()
			return errArchiveStateChanged
		}
		m.extents, m.head, m.tip, m.headCAS = publication.metadata(m.extents), expected, expected.Tip, uploaded[0]
		m.chainChecked = publication.chainChecked
		m.mu.Unlock()
		for _, ref := range publication.candidates {
			if len(ref.Decisions) != 0 {
				m.rememberExtent(ref)
			}
		}
		return nil
	}
	name := m.key("archive/head.bin")
	attributes, head, err := m.readPublishedHead(ctx, name, expected.Generation, priorCAS != nil)
	if err != nil {
		return err
	}
	if !archiveHeadsEqual(head, expected) {
		// A competing publisher won before readback. We already have its
		// version-bound body. Never install it before the final live check.
		if err := ctx.Err(); err != nil {
			return err
		}
		verified := make(map[extentObject]Extent)
		err := m.validateLoadedHead(ctx, verified, false, head, attributes, priorCAS)
		if errors.Is(err, errArchiveStateChanged) {
			err = m.loadWithRetries(ctx, verified, maxPublishRetries-1, 0)
		}
		if err != nil {
			return err
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.head.Base < expected.Base || m.head.Tip < expected.Tip {
			return fmt.Errorf("published archive head regressed")
		}
		return nil
	}
	m.mu.Lock()
	if !sameNullableObjectVersion(m.headCAS, priorCAS) {
		if archiveHeadsEqual(m.head, expected) && sameObjectVersion(m.headCAS, attributes.Version) {
			m.mu.Unlock()
			return nil
		}
		m.mu.Unlock()
		return errArchiveStateChanged
	}
	m.extents, m.head, m.tip, m.headCAS = publication.metadata(m.extents), head, head.Tip, attributes.Version
	// Readback alone does not prove a trim's new join to BasePrefix.
	m.chainChecked = publication.chainChecked
	m.mu.Unlock()
	for _, ref := range publication.candidates {
		if len(ref.Decisions) != 0 {
			m.rememberExtent(ref)
		}
	}
	return nil
}

// A competing publication must pass validateLoadedHead, which performs its
// own final live version check after chain validation. Only that path may
// defer the Attributes call; never install a GET version alone.
func (m *Manager) readPublishedHead(ctx context.Context, name string, generation uint64, warm bool) (objstore.ObjectAttributes, archiveHead, error) {
	r, version, err := objmetrics.OpenVersioned(ctx, m.bucket, name)
	if err != nil {
		return objstore.ObjectAttributes{}, archiveHead{}, err
	}
	if r != nil {
		data, err := readLimitedObject(r, name, maxInlineHeadSize)
		if err = errors.Join(err, r.Close()); err != nil {
			return objstore.ObjectAttributes{}, archiveHead{}, err
		}
		head, decodeErr := decodeHead(data)
		if warm && decodeErr == nil && head.Generation > generation {
			return objstore.ObjectAttributes{Version: version}, head, nil
		}
		after, err := m.bucket.Attributes(ctx, name)
		if err != nil {
			return objstore.ObjectAttributes{}, archiveHead{}, err
		}
		if sameObjectVersion(version, after.Version) {
			return after, head, decodeErr
		}
	}
	attrs, data, _, err := m.readStableObject(ctx, name, nil, false, maxInlineHeadSize)
	if err != nil {
		return objstore.ObjectAttributes{}, archiveHead{}, err
	}
	head, err := decodeHead(data)
	return attrs, head, err
}

func extentRef(extent Extent) Extent {
	extent.Decisions = nil
	extent.prefixes = nil
	return extent
}

// HeadVersion returns the conditional-write identity of the loaded archive head.
// Call Load before using it to check whether remote state has changed.
func (m *Manager) HeadVersion() (objstore.ObjectVersion, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.headCAS == nil {
		return objstore.ObjectVersion{}, false
	}
	return *m.headCAS, true
}

func (m *Manager) RecoveryBase() (quepaxa.CheckpointSeal, quepaxa.DecidedValue, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.head.BaseSeal == nil || m.head.BaseDecision == nil {
		return quepaxa.CheckpointSeal{}, quepaxa.DecidedValue{}, false
	}
	return *m.head.BaseSeal, *m.head.BaseDecision, true
}

// GenerationAnchor returns the immutable external base reference, if this
// archive begins at a fenced generation anchor.
func (m *Manager) GenerationAnchor() ([32]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	anchor := m.head.LineageAnchor
	if anchor == nil {
		anchor = m.head.BaseAnchor
	}
	if anchor == nil {
		return [32]byte{}, false
	}
	return anchor.Hash, true
}

func (m *Manager) BeginRecoverySnapshot(ctx context.Context, owner string, lease time.Duration) (*RecoverySnapshot, error) {
	if owner == "" || lease <= 0 {
		return nil, fmt.Errorf("archive recovery snapshot requires owner and lease")
	}
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return nil, err
	}
	var snapshot *RecoverySnapshot
	// Concurrent startup snapshots and GC briefly share this lock. Wait only
	// for acquisition; never retry work after a pin might have been written.
	waitCtx, cancel := context.WithTimeout(ctx, lease)
	defer cancel()
	var err error
	for {
		entered := false
		err = m.withGCLock(waitCtx, "snapshot:"+owner, func(ctx context.Context) error {
			entered = true
			if err := m.Load(ctx); err != nil {
				return err
			}
			m.mu.Lock()
			head, refs := m.head, slices.Clone(m.extents)
			m.mu.Unlock()
			pin := archiveRecoveryPin{OwnerID: owner, Token: hex.EncodeToString(token[:]), Base: head.Base, Tip: head.Tip, TailHash: head.TailHash, TailObject: head.TailObject, LeaseUntilMS: time.Now().Add(lease).UnixMilli()}
			key := m.recoveryPinKey(owner)
			for range maxPublishRetries {
				existing, err := m.readRecoveryPin(objmetrics.WithExpectedNotFound(ctx), key)
				if err != nil && !m.bucket.IsObjNotFoundErr(err) {
					return err
				}
				if err == nil && existing.LeaseUntilMS > time.Now().UnixMilli() {
					return ErrArchiveBusy
				}
				m.traceRecoveryPinCreateAttempt(ctx, key, existing)
				options := []objstore.ObjectUploadOption{objstore.WithIfNotExists()}
				if err == nil {
					options = []objstore.ObjectUploadOption{objstore.WithIfMatch(existing.version)}
				}
				if err := m.writeRecoveryPin(ctx, key, pin, options...); err != nil {
					if m.bucket.IsConditionNotMetErr(err) {
						continue
					}
					return err
				}
				stored, err := m.confirmRecoveryPin(ctx, key, pin)
				if err != nil {
					return err
				}
				// confirmRecoveryPin re-reads and compares the stored record, so this
				// event is a verified readback rather than an upload ACK alone.
				m.traceRecoveryPinReadback(ctx, key, localtesthooks.RecoveryPinCreateConfirmed, *stored)
				snapshot = &RecoverySnapshot{manager: m, head: head, refs: refs, pinKey: key, pin: *stored}
				return nil
			}
			return ErrArchiveBusy
		})
		if entered || !errors.Is(err, ErrArchiveBusy) {
			break
		}
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-waitCtx.Done():
			timer.Stop()
			return nil, waitCtx.Err()
		case <-timer.C:
		}
	}
	if err != nil {
		return nil, err
	}
	if snapshot == nil || snapshot.pin.LeaseUntilMS <= time.Now().UnixMilli() {
		return nil, ErrArchiveBusy
	}
	return snapshot, nil
}

func (s *RecoverySnapshot) RecoveryBase() (quepaxa.CheckpointSeal, quepaxa.DecidedValue, bool) {
	if s == nil || s.head.BaseSeal == nil || s.head.BaseDecision == nil {
		return quepaxa.CheckpointSeal{}, quepaxa.DecidedValue{}, false
	}
	return *s.head.BaseSeal, *s.head.BaseDecision, true
}

func (s *RecoverySnapshot) GenerationAnchor() ([32]byte, bool) {
	if s == nil {
		return [32]byte{}, false
	}
	anchor := s.head.LineageAnchor
	if anchor == nil {
		anchor = s.head.BaseAnchor
	}
	if anchor == nil {
		return [32]byte{}, false
	}
	return anchor.Hash, true
}

func (s *RecoverySnapshot) Tip() quepaxa.Slot {
	if s == nil {
		return 0
	}
	return s.head.Tip
}

func (s *RecoverySnapshot) DecisionsFrom(ctx context.Context, from quepaxa.Slot, limit int) ([]quepaxa.DecidedValue, quepaxa.Slot, error) {
	if s == nil {
		return nil, 0, ErrArchiveClosed
	}
	if from <= s.head.Base {
		return nil, s.head.Tip, fmt.Errorf("%w: archive starts after checkpoint %d", quepaxa.ErrCompacted, s.head.Base)
	}
	if limit <= 0 {
		limit = 256
	}
	values := make([]quepaxa.DecidedValue, 0, limit)
	for _, ref := range decisionPage(s.refs, from, limit) {
		extent, err := s.manager.extentForRef(ctx, ref)
		if err != nil {
			return nil, s.head.Tip, err
		}
		for _, decision := range extent.Decisions {
			if decision.Slot < from {
				continue
			}
			if decision.Slot != from+quepaxa.Slot(len(values)) {
				return nil, s.head.Tip, fmt.Errorf("shared archive decision gap")
			}
			values = append(values, decision)
			if len(values) == limit {
				return values, s.head.Tip, nil
			}
		}
	}
	return values, s.head.Tip, nil
}

func (s *RecoverySnapshot) Renew(ctx context.Context, lease time.Duration) error {
	if s == nil || s.manager == nil || lease <= 0 {
		return ErrArchiveClosed
	}
	pin, err := s.manager.readRecoveryPin(objmetrics.WithExpectedNotFound(ctx), s.pinKey)
	if err != nil {
		return err
	}
	if pin.OwnerID != s.pin.OwnerID || pin.Token != s.pin.Token || pin.Base != s.pin.Base || pin.Tip != s.pin.Tip || pin.TailHash != s.pin.TailHash || pin.TailObject != s.pin.TailObject || pin.LeaseUntilMS <= time.Now().UnixMilli() {
		return ErrArchiveBusy
	}
	pin.LeaseUntilMS = time.Now().Add(lease).UnixMilli()
	s.manager.traceRecoveryPin(ctx, s.pinKey, localtesthooks.RecoveryPinRenewAttempt, *pin)
	if err := s.manager.writeRecoveryPin(ctx, s.pinKey, *pin, objstore.WithIfMatch(pin.version)); err != nil {
		if s.manager.bucket.IsConditionNotMetErr(err) {
			s.manager.traceRecoveryPinWrite(ctx, s.pinKey, localtesthooks.RecoveryPinRenewAttempt, localtesthooks.RecoveryPinWriteCondMet)
			return ErrArchiveBusy
		}
		s.manager.traceRecoveryPinWrite(ctx, s.pinKey, localtesthooks.RecoveryPinRenewAttempt, localtesthooks.RecoveryPinWriteUnknown)
		return err
	}
	// A renewal ACK is not a readback: no re-read happens on this path.
	s.manager.traceRecoveryPinWrite(ctx, s.pinKey, localtesthooks.RecoveryPinRenewConfirmed, localtesthooks.RecoveryPinWriteOK)
	if pin.LeaseUntilMS <= time.Now().UnixMilli() {
		return ErrArchiveBusy
	}
	return nil
}

func (s *RecoverySnapshot) Close(ctx context.Context) error {
	if s == nil || s.manager == nil {
		return nil
	}
	pin, err := s.manager.readRecoveryPin(ctx, s.pinKey)
	if err != nil {
		if s.manager.bucket.IsObjNotFoundErr(err) {
			s.manager.traceRecoveryPinRead(ctx, s.pinKey, localtesthooks.RecoveryPinCloseAttempt, localtesthooks.RecoveryPinReadMissing)
			return nil
		}
		// One event carries the whole boundary: the read was invalid and no
		// write was attempted. No error content is retained.
		s.manager.traceRecoveryPinReadFailure(ctx, s.pinKey, localtesthooks.RecoveryPinCloseError, localtesthooks.RecoveryPinReadInvalid)
		return err
	}
	if pin.OwnerID != s.pin.OwnerID || pin.Token != s.pin.Token || pin.Base != s.pin.Base || pin.Tip != s.pin.Tip || pin.TailHash != s.pin.TailHash || pin.TailObject != s.pin.TailObject {
		// The stored record was already read and does not match this snapshot, so
		// no conditional upload is attempted. This is an identity mismatch, not a
		// storage condition-not-met response.
		s.manager.traceRecoveryPinIdentityMismatch(ctx, s.pinKey)
		return ErrArchiveBusy
	}
	pin.LeaseUntilMS = time.Now().UnixMilli()
	s.manager.traceRecoveryPin(ctx, s.pinKey, localtesthooks.RecoveryPinCloseAttempt, *pin)
	if err := s.manager.writeRecoveryPin(ctx, s.pinKey, *pin, objstore.WithIfMatch(pin.version)); err != nil {
		if s.manager.bucket.IsConditionNotMetErr(err) {
			s.manager.traceRecoveryPinWrite(ctx, s.pinKey, localtesthooks.RecoveryPinCloseConflict, localtesthooks.RecoveryPinWriteCondMet)
			return ErrArchiveBusy
		}
		s.manager.traceRecoveryPinWrite(ctx, s.pinKey, localtesthooks.RecoveryPinCloseError, localtesthooks.RecoveryPinWriteUnknown)
		return err
	}
	// A close ACK is not a readback: no re-read happens on this path.
	s.manager.traceRecoveryPinWrite(ctx, s.pinKey, localtesthooks.RecoveryPinCloseConfirmed, localtesthooks.RecoveryPinWriteOK)
	return nil
}

// SyncThrough publishes all decisions through the requested slot. Concurrent
// callers share a bounded delay and one immutable block/head publication.
func (m *Manager) SyncThrough(ctx context.Context, core source, through quepaxa.Slot) error {
	if through == 0 || m.Tip() >= through {
		return nil
	}
	m.batchMu.Lock()
	if m.closed {
		m.batchMu.Unlock()
		return ErrArchiveClosed
	}
	if batch := m.batch; batch != nil {
		if through > batch.target {
			batch.target = through
		}
		m.batchMu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-batch.done:
			if batch.err != nil {
				return batch.err
			}
			return m.SyncThrough(ctx, core, through)
		}
	}
	batch := &syncBatch{target: through, done: make(chan struct{})}
	m.batch = batch
	m.batchWG.Add(1)
	m.batchMu.Unlock()
	go m.flushBatch(batch, core)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-batch.done:
		return batch.err
	}
}

func (m *Manager) flushBatch(batch *syncBatch, core source) {
	defer m.batchWG.Done()
	if m.groupDelay > 0 {
		timer := time.NewTimer(m.groupDelay)
		select {
		case <-m.ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	if m.ctx.Err() != nil {
		batch.err = ErrArchiveClosed
	} else {
		m.batchMu.Lock()
		target := batch.target
		m.batchMu.Unlock()
		if tip := core.Tip(); tip > target {
			target = tip
		}
		ctx, cancel := context.WithTimeout(m.ctx, archiveSyncTimeout)
		batch.err = m.syncNowBatch(ctx, core, target, batch)
		cancel()
	}
	m.batchMu.Lock()
	if m.batch == batch {
		m.batch = nil
	}
	close(batch.done)
	m.batchMu.Unlock()
}

func (m *Manager) syncNow(ctx context.Context, core source, through quepaxa.Slot) error {
	return m.syncNowBatch(ctx, core, through, nil)
}

func (m *Manager) syncNowBatch(ctx context.Context, core source, through quepaxa.Slot, batch *syncBatch) error {
	if m.Tip() >= through {
		return nil
	}
	m.mu.Lock()
	exhausted := m.head.Generation == ^uint64(0)
	sealed := m.head.Sealed
	hasCAS := m.cas && m.headCAS != nil
	m.mu.Unlock()
	if exhausted {
		return fmt.Errorf("archive generation exhausted")
	}
	if sealed {
		return ErrArchiveSealed
	}
	if !hasCAS {
		// Another manager may already have durably published this batch's effective
		// target. Only a validated, non-sealed remote HEAD can skip admission.
		if err := m.Load(ctx); err == nil {
			m.mu.Lock()
			tip, sealed := m.tip, m.head.Sealed
			m.mu.Unlock()
			if sealed {
				return ErrArchiveSealed
			}
			if tip >= through {
				return nil
			}
		}
	}
	recheckWithHint := func(ctx context.Context, decided quepaxa.Slot) (bool, error) {
		if err := m.LoadForCatchUp(ctx, decided); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return false, ctxErr
			}
			return false, nil
		}
		m.mu.Lock()
		tip, sealed := m.tip, m.head.Sealed
		m.mu.Unlock()
		if sealed {
			return false, ErrArchiveSealed
		}
		return tip >= through, nil
	}
	recheck := func(ctx context.Context) (bool, error) {
		return recheckWithHint(ctx, 0)
	}
	publish := func(ctx context.Context, casFirst bool) error {
		if batch != nil {
			// Honor late waiters, but don't start a new publication for an
			// unrequested suffix if a peer already covered the whole batch.
			m.batchMu.Lock()
			through = max(through, batch.target)
			m.batchMu.Unlock()
			if tip := core.Tip(); tip > through && m.Tip() < through {
				through = tip
			}
		}
		return m.syncNowAttemptLocked(ctx, core, through, casFirst)
	}
	work := func(ctx context.Context) error {
		m.transitionMu.Lock()
		defer m.transitionMu.Unlock()
		// A conditional HEAD write itself checks the previous version,
		// including maintenance on inline archives and append-only non-inline
		// archives. Never bypass PUBLISH_LOCK on non-append-only non-inline
		// archives where Cleanup/TrimThrough may race.
		m.mu.Lock()
		canCASFirst := m.cas && m.chainChecked && (m.inline.Load() || m.appendOnly) &&
			m.headCAS != nil && m.headCAS.Value != "" && !m.head.Sealed
		m.mu.Unlock()
		if canCASFirst {
			if err := publish(ctx, true); err != errInlineNeedsLoad {
				return err
			}
		}
		if m.cas && !m.inline.Load() {
			type lockResult struct {
				fast bool
				err  error
			}
			lockResCh := make(chan lockResult, 1)
			go func() {
				fast, err := m.ensurePublicationLockFree(ctx)
				lockResCh <- lockResult{fast: fast, err: err}
			}()
			loadErr := m.Load(ctx)
			lockRes := <-lockResCh
			if lockRes.err != nil {
				return lockRes.err
			}
			if !lockRes.fast {
				// PUBLISH_LOCK was read from S3 (e.g. after GC/Seal/Trim); refresh
				// headCAS after lock observation so stale pre-GC headCAS is not used.
				loadErr = m.Load(ctx)
			}
			if loadErr != nil {
				return loadErr
			}
		} else {
			if err := m.Load(ctx); err != nil {
				return err
			}
		}
		return publish(ctx, false)
	}
	if m.cas {
		err := m.withOptimisticPublicationRecheck(ctx, "archive-sync", recheck, work)
		if !errors.Is(err, errOptimisticCASConflict) {
			return err
		}
		// A lost HEAD CAS suggests a new version. Only hint the first read;
		// even a just-verified block collision is not proof of continued existence.
		if covered, checkErr := recheckWithHint(ctx, through); checkErr != nil {
			return checkErr
		} else if covered {
			return nil
		}
		lockedWork := func(ctx context.Context) error {
			m.transitionMu.Lock()
			defer m.transitionMu.Unlock()
			if err := m.Load(ctx); err != nil {
				return err
			}
			return publish(ctx, false)
		}
		return m.withPublicationLockRecheck(ctx, "archive-sync", recheck, lockedWork)
	}
	return m.withPublicationLockRecheck(ctx, "archive-sync", recheck, work)
}

// RequireExistingHeadForSync disables genesis publication for this manager.
// Configure it before use. Peers can still load a HEAD created by a virgin voter.
func (m *Manager) RequireExistingHeadForSync() {
	m.mu.Lock()
	m.requireExistingHead = true
	m.mu.Unlock()
}

func (m *Manager) syncNowLocked(ctx context.Context, core source, through quepaxa.Slot) error {
	return m.syncNowAttemptLocked(ctx, core, through, false)
}

func (m *Manager) syncNowAttemptLocked(ctx context.Context, core source, through quepaxa.Slot, casFirst bool) error {
retry:
	for attempt := 0; attempt < maxPublishRetries; attempt++ {
		m.mu.Lock()
		inlinePolicy := m.inline.Load()
		if casFirst && (!m.chainChecked || m.head.InlineFormat != inlinePolicy || (!m.head.InlineFormat && !m.appendOnly) ||
			m.head.Generation == 0 || m.headCAS == nil || m.headCAS.Value == "" ||
			m.tip >= through || m.head.Sealed || checkInlineAdmission(ctx, m.head) != nil) {
			m.mu.Unlock()
			return errInlineNeedsLoad
		}
		if m.requireExistingHead && m.headCAS == nil {
			m.mu.Unlock()
			return ErrArchiveHeadMissing
		}
		// Only the live slice under mu may reuse spare capacity after readback.
		tip, head, headCAS := m.tip, m.head, m.headCAS
		refs, last := m.splitRefsLocked()
		checked := m.chainChecked || len(m.extents) == 0 && head.Tip == head.Base
		m.mu.Unlock()
		if head.Sealed {
			return ErrArchiveSealed
		}
		if tip >= through {
			return nil
		}
		if head.Generation == 0 && headCAS == nil {
			head.InlineFormat = m.inline.Load()
		}
		if head.InlineFormat != m.inline.Load() {
			return fmt.Errorf("archive inline format does not match publication policy")
		}
		if err := checkInlineAdmission(ctx, head); err != nil {
			return err
		}
		added := make([]Extent, 0, 1)
		var cacheTail [2]Extent
		cacheTailCount := 0
		_, optimistic := ctx.Value(optimisticSyncContextKey{}).(bool)
		head.ConfigID = m.configID
		if head.Generation == ^uint64(0) {
			return fmt.Errorf("archive generation exhausted")
		}
		nextGeneration := head.Generation + 1
		previous, previousObject := head.TailHash, head.TailObject
		if len(head.Inline) != 0 {
			// A spill is a new immutable object, above any earlier GC cut.
			previousObject = nextGeneration
		}
		prefix := head.BasePrefix
		if len(last.inline) != 0 {
			prefix = last.EndPrefix
		} else if len(refs) != 0 {
			prefix = refs[len(refs)-1].EndPrefix
		}
		buildAndUpload := func() (bool, error) {
			uploadCtx, cancelUpload := context.WithCancel(ctx)
			sem := make(chan struct{}, 8)
			var uploadErr error
			var uploadErrMu sync.Mutex
			var uploadWG sync.WaitGroup
			defer func() {
				cancelUpload()
				uploadWG.Wait()
			}()
			firstUpload := true
			enqueueUpload := func(hash [32]byte, data []byte, generation uint64, release func()) error {
				firstUpload = false
				select {
				case sem <- struct{}{}:
				case <-uploadCtx.Done():
					if release != nil {
						release()
					}
					uploadWG.Wait()
					uploadErrMu.Lock()
					err := uploadErr
					uploadErrMu.Unlock()
					if err != nil {
						return err
					}
					return uploadCtx.Err()
				}
				uploadWG.Add(1)
				go func() {
					defer func() {
						if release != nil {
							release()
						}
						<-sem
						uploadWG.Done()
					}()
					if err := m.uploadExtent(uploadCtx, hash, data, generation); err != nil {
						uploadErrMu.Lock()
						if uploadErr == nil {
							uploadErr = err
							cancelUpload()
						}
						uploadErrMu.Unlock()
					}
				}()
				return nil
			}
			from := tip + 1
			for from <= through {
				if uploadCtx.Err() != nil {
					uploadWG.Wait()
					uploadErrMu.Lock()
					err := uploadErr
					uploadErrMu.Unlock()
					if err != nil {
						return false, err
					}
					return false, uploadCtx.Err()
				}
				extent, data, releaseData, sourceTip, err := m.buildExtentPooled(core, from, through, previous, previousObject)
				if casFirst && len(added) == 0 && (err != nil || extent.StartPrefix != prefix || sourceTip < through) {
					if releaseData != nil {
						releaseData()
					}
					return false, errInlineNeedsLoad
				}
				if err != nil {
					if releaseData != nil {
						releaseData()
					}
					return false, err
				}
				if extent.StartPrefix != prefix {
					if releaseData != nil {
						releaseData()
					}
					return false, fmt.Errorf("archive prefix mismatch before slot %d", from)
				}
				prefix = extent.EndPrefix
				spill, mergedSpill := false, false
				if len(head.Inline) != 0 {
					merged, encoded, err := m.mergeInlineExtent(ctx, last, extent, head.Inline, len(data))
					if err != nil {
						if releaseData != nil {
							releaseData()
						}
						return false, err
					}
					if encoded != nil {
						if releaseData != nil {
							releaseData()
							releaseData = nil
						}
						extent, data = merged, encoded
						mergedSpill = len(encoded) > inlineMergeTarget
					} else {
						spill = true
					}
				}
				inline := head.InlineFormat && !mergedSpill && extent.End == through && len(data) <= maxInlineExtentSize
				if casFirst && head.InlineFormat && (spill || !inline) {
					// Only reuse prepared bytes if the predecessor and lease still match.
					if err := m.Load(ctx); err != nil {
						if releaseData != nil {
							releaseData()
						}
						return false, err
					}
					casFirst = false
					if version, ok := m.HeadVersion(); !ok || version != *headCAS {
						if releaseData != nil {
							releaseData()
						}
						return true, nil
					}
					if err := checkInlineAdmission(ctx, head); err != nil {
						if releaseData != nil {
							releaseData()
						}
						return false, err
					}
				}
				if spill {
					if err := enqueueUpload(last.hash, head.Inline, nextGeneration, nil); err != nil {
						if releaseData != nil {
							releaseData()
						}
						return false, err
					}
					last.inline, last.object = nil, nextGeneration
					added = append(added, last)
				}
				head.Inline = nil
				if inline {
					head.Inline = slices.Clone(data)
					if releaseData != nil {
						releaseData()
						releaseData = nil
					}
					extent.inline = head.Inline
				} else {
					if extent.End == through && firstUpload {
						firstUpload = false
						err := m.uploadExtent(ctx, extent.hash, data, nextGeneration)
						if releaseData != nil {
							releaseData()
							releaseData = nil
						}
						if err != nil {
							return false, err
						}
					} else {
						if err := enqueueUpload(extent.hash, data, nextGeneration, releaseData); err != nil {
							return false, err
						}
					}
				}
				extent.object = nextGeneration
				if cacheTailCount < len(cacheTail) {
					cacheTail[cacheTailCount] = extent
					cacheTailCount++
				} else {
					cacheTail[0] = Extent{}
					cacheTail[0] = cacheTail[1]
					cacheTail[1] = Extent{}
					cacheTail[1] = extent
				}
				added = append(added, extentRef(extent))
				head.Tip, head.TailHash, head.TailObject = extent.End, extent.hash, nextGeneration
				previous, previousObject = extent.hash, nextGeneration
				if sourceTip < through && extent.End == sourceTip {
					return false, fmt.Errorf("archive source tip %d is behind required slot %d", sourceTip, through)
				}
				if extent.End == through {
					break
				}
				from = extent.End + 1
			}
			uploadWG.Wait()
			if uploadErr != nil {
				return false, uploadErr
			}
			return false, nil
		}
		if shouldRetry, err := buildAndUpload(); err != nil {
			return err
		} else if shouldRetry {
			continue retry
		}
		head.Generation = nextGeneration
		if uploaded, err := m.publishHeadVersioned(ctx, head, headCAS); err == nil {
			return m.installPublishedHead(ctx, head, headCAS, publishedExtents{
				prefix: refs, suffix: added, candidates: cacheTail[:cacheTailCount],
				chainChecked: checked,
			}, uploaded)
		} else if !m.cas {
			return err
		} else if optimistic {
			if m.bucket.IsConditionNotMetErr(err) {
				return errOptimisticCASConflict
			}
			return err
		}
		if err := m.Load(ctx); err != nil {
			return err
		}
	}
	return fmt.Errorf("shared archive publication conflicted too many times")
}

func (m *Manager) publishHead(ctx context.Context, head archiveHead, headCAS *objstore.ObjectVersion) error {
	_, err := m.publishHeadVersioned(ctx, head, headCAS)
	return err
}

func (m *Manager) publishHeadVersioned(ctx context.Context, head archiveHead, headCAS *objstore.ObjectVersion) (*objstore.ObjectVersion, error) {
	if head.InlineFormat != m.inline.Load() {
		return nil, fmt.Errorf("archive inline format does not match publication policy")
	}
	if err := checkInlineAdmission(ctx, head); err != nil {
		return nil, err
	}
	if _, optimistic := ctx.Value(optimisticSyncContextKey{}).(bool); !optimistic {
		if err := m.confirmPublicationLease(ctx); err != nil {
			return nil, err
		}
	}
	data, err := encodeHead(head)
	if err != nil {
		return nil, err
	}
	if len(data) > maxInlineHeadSize {
		return nil, fmt.Errorf("archive head exceeds %d bytes", maxInlineHeadSize)
	}
	var options []objstore.ObjectUploadOption
	if m.cas {
		if headCAS == nil {
			options = append(options, objstore.WithIfNotExists())
		} else {
			options = append(options, objstore.WithIfMatch(headCAS))
		}
	}
	uploadCtx, getVersion := objmetrics.WithUploadETag(ctx)
	if err := m.bucket.Upload(uploadCtx, m.key("archive/head.bin"), bytes.NewReader(data), options...); err != nil {
		return nil, err
	}
	if !m.cas {
		return nil, nil
	}
	return getVersion(), nil
}

func (m *Manager) confirmPublicationLease(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	lease, ok := ctx.Value(publicationLeaseContextKey{}).(archiveGCLock)
	if !ok {
		m.traceArchiveBusy(ctx, "unknown", m.publicationLockKey(), "missing_lease_context", "site", true)
		return ErrArchiveBusy
	}
	current, err := m.readArchiveLockVersion(ctx, m.publicationLockKey(), &lease)
	if err != nil {
		return err
	}
	if current.OwnerID != lease.OwnerID || current.Generation != lease.Generation ||
		current.LeaseUntilMS <= time.Now().UnixMilli() {
		m.traceArchiveBusy(ctx, "unknown", m.publicationLockKey(), "confirm_mismatch_or_expired", "site", true)
		return ErrArchiveBusy
	}
	return nil
}

func (m *Manager) uploadExtent(ctx context.Context, hash [32]byte, data []byte, generation uint64) error {
	ctx, attribution := objmetrics.BeginExtentUploadAttribution(ctx)
	var options []objstore.ObjectUploadOption
	if m.cas {
		options = append(options, objstore.WithIfNotExists())
	}
	err := m.bucket.Upload(ctx, m.key(extentObjectKey(hash, generation)), bytes.NewReader(data), options...)
	typed := m.cas && err != nil && m.bucket.IsConditionNotMetErr(err)
	guard := "not_attempted"
	if attribution != nil {
		defer func() {
			attribution.Complete(err, typed, guard)
		}()
	}
	if !m.cas || err == nil {
		return err
	}
	if !typed && !errors.Is(err, syscall.EPIPE) {
		return err
	}
	if ctx.Err() != nil {
		guard = "context_done"
		return err
	}
	if _, readErr := m.readExtent(ctx, hash, generation); readErr == nil && ctx.Err() == nil {
		guard = "verified"
		return nil
	}
	guard = "unverified"
	return err
}

func (m *Manager) buildExtent(core source, from, through quepaxa.Slot, previous [32]byte, previousObject uint64) (Extent, []byte, quepaxa.Slot, error) {
	extent, data, release, tip, err := m.buildExtentPooled(core, from, through, previous, previousObject)
	if err != nil {
		return Extent{}, nil, tip, err
	}
	if release == nil {
		return extent, data, tip, nil
	}
	out := append([]byte(nil), data...)
	release()
	return extent, out, tip, nil
}

func (m *Manager) buildExtentPooled(core source, from, through quepaxa.Slot, previous [32]byte, previousObject uint64) (Extent, []byte, func(), quepaxa.Slot, error) {
	if from == 0 || through < from {
		return Extent{}, nil, nil, 0, fmt.Errorf("invalid archive slot range %d-%d", from, through)
	}
	itemLimit := maxExtentItems
	if remaining := uint64(through) - uint64(from) + 1; remaining < uint64(itemLimit) {
		itemLimit = int(remaining)
	}
	decisions, tip, err := core.DecisionsFromBounded(from, itemLimit, maxExtentPayload)
	if err != nil {
		return Extent{}, nil, nil, tip, err
	}
	if len(decisions) == 0 || decisions[0].Slot != from {
		return Extent{}, nil, nil, tip, fmt.Errorf("shared archive source omitted slot %d", from)
	}
	var startPrefix [32]byte
	if from > 1 {
		var ok bool
		startPrefix, ok = core.PrefixHash(from - 1)
		if !ok {
			return Extent{}, nil, nil, tip, fmt.Errorf("archive start prefix %d is unavailable", from-1)
		}
	}
	encodedBytes := extentHeaderSize + archiveCRCSize
	selected := 0
	for selected < len(decisions) && selected < maxExtentItems {
		decisionSize := archiveDecisionSize(decisions[selected])
		if decisionSize > maxExtentSize-encodedBytes {
			break
		}
		encodedBytes += decisionSize
		selected++
	}
	if selected == 0 {
		return Extent{}, nil, nil, tip, fmt.Errorf("decision %d exceeds archive extent limit", decisions[0].Slot)
	}
	clear(decisions[selected:])
	decisions = decisions[:selected:selected]
	end := decisions[len(decisions)-1].Slot
	endPrefix, ok := core.PrefixHash(end)
	if !ok {
		return Extent{}, nil, nil, tip, fmt.Errorf("archive end prefix %d is unavailable", end)
	}
	extent := Extent{ConfigID: m.configID, Start: from, End: end, StartPrefix: startPrefix, EndPrefix: endPrefix, PreviousHash: previous, PreviousObject: previousObject, Decisions: decisions}
	data, releaseRaw, err := encodeExtentPooledWithValueValidator(extent, m.validateValue)
	if err != nil {
		return Extent{}, nil, nil, tip, err
	}
	if len(data) > maxExtentSize {
		if releaseRaw != nil {
			releaseRaw()
		}
		return Extent{}, nil, nil, tip, fmt.Errorf("archive extent exceeds %d bytes", maxExtentSize)
	}
	release := releaseRaw
	if m.compression.Load() {
		compressed, releaseComp, compErr := compressArchiveExtentPooled(data)
		if compErr != nil {
			if releaseRaw != nil {
				releaseRaw()
			}
			return Extent{}, nil, nil, tip, compErr
		}
		if releaseComp != nil {
			if releaseRaw != nil {
				releaseRaw()
			}
			data = compressed
			release = releaseComp
		}
	}
	hash := sha256.Sum256(data)
	extent.hash = hash
	return extent, data, release, tip, nil
}

func extentEncodedSize(extent Extent, decisionsBytes, decisions int) (int, error) {
	if decisions <= 0 || decisions > maxExtentItems {
		return 0, fmt.Errorf("invalid archive extent item count")
	}
	return extentHeaderSize + decisionsBytes + archiveCRCSize, nil
}

func (m *Manager) DecisionsFrom(ctx context.Context, from quepaxa.Slot, limit int) ([]quepaxa.DecidedValue, quepaxa.Slot, error) {
	m.mu.Lock()
	if from <= m.head.Base {
		tip, base := m.tip, m.head.Base
		m.mu.Unlock()
		return nil, tip, fmt.Errorf("%w: archive starts after checkpoint %d", quepaxa.ErrCompacted, base)
	}
	m.readMu.Lock()
	m.readers++
	m.readMu.Unlock()
	if limit <= 0 {
		limit = 256
	}
	refs, tip := slices.Clone(decisionPage(m.extents, from, limit)), m.tip
	m.mu.Unlock()
	defer m.endRead()
	values := make([]quepaxa.DecidedValue, 0, limit)
	for _, ref := range refs {
		extent, err := m.extentForRef(ctx, ref)
		if err != nil {
			return nil, tip, err
		}
		for _, decision := range extent.Decisions {
			if decision.Slot < from {
				continue
			}
			if decision.Slot != from+quepaxa.Slot(len(values)) {
				return nil, tip, fmt.Errorf("shared archive decision gap")
			}
			values = append(values, decision)
			if len(values) == limit {
				return values, tip, nil
			}
		}
	}
	return values, tip, nil
}

// Validated extents have strictly increasing ends. Subtract only after
// locating the first overlapping extent so a page near MaxUint64 cannot wrap.
func decisionPage(refs []Extent, from quepaxa.Slot, limit int) []Extent {
	start := sort.Search(len(refs), func(i int) bool { return refs[i].End >= from })
	refs = refs[start:]
	end := sort.Search(len(refs), func(i int) bool {
		return refs[i].End-from >= quepaxa.Slot(limit-1)
	})
	return refs[:min(len(refs), end+1)]
}

func (m *Manager) endRead() {
	m.readMu.Lock()
	m.readers--
	if m.readers == 0 {
		m.readCond.Broadcast()
	}
	m.readMu.Unlock()
}

func (m *Manager) waitReaders() {
	m.readMu.Lock()
	for m.readers != 0 {
		m.readCond.Wait()
	}
	m.readMu.Unlock()
}

func (m *Manager) Tip() quepaxa.Slot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tip
}

// Sealed reports whether the loaded archive head permanently rejects new
// publication for recovery. Call Load before using it as remote state.
func (m *Manager) Sealed() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.head.Sealed
}

// Cleanup removes obsolete immutable blocks after the grace period.
// Every block reachable from the current head is always retained.
func (m *Manager) Cleanup(ctx context.Context, grace time.Duration) error {
	if m.appendOnly {
		return fmt.Errorf("archive cleanup is disabled for append-only manager")
	}
	if grace < 0 {
		return fmt.Errorf("archive GC grace period must not be negative")
	}
	localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:manager-lock:begin")
	m.gcMu.Lock()
	localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:manager-lock:success")
	defer m.gcMu.Unlock()
	return m.withGCLock(ctx, "archive-gc", func(ctx context.Context) error {
		return m.cleanup(ctx, grace)
	})
}

// archiveGCTrace marks only a finite cleanup phase and its terminal outcome.
// Local test hooks compile to no-ops outside rhiza_local_testhooks builds.
func archiveGCTrace(ctx context.Context, phase string, work func() error) (err error) {
	if !localtesthooks.Enabled {
		return work()
	}
	localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:"+phase+":begin")
	defer func() {
		if err != nil {
			localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:"+phase+":error")
		} else {
			localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:"+phase+":success")
		}
	}()
	return work()
}

func (m *Manager) cleanup(ctx context.Context, grace time.Duration) error {
	// Packing is advisory until publication admission. It performs no upload
	// and leaves ordinary publishers free during the expensive first pass.
	if err := archiveGCTrace(ctx, "load", func() error { return m.Load(ctx) }); err != nil {
		return err
	}
	m.mu.Lock()
	priorHead, priorRefs := m.head, slices.Clone(m.extents)
	m.mu.Unlock()
	if priorHead.Sealed {
		return ErrArchiveSealed
	}
	if priorHead.InlineFormat != m.inline.Load() {
		return fmt.Errorf("archive inline format does not match cleanup policy")
	}
	var priorPacked []Extent
	if err := archiveGCTrace(ctx, "compaction", func() error {
		localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:compaction-choice:full")
		var err error
		priorPacked, err = m.compactExtents(ctx, priorRefs, priorHead.BasePrefix)
		return err
	}); err != nil {
		return err
	}
	// Without a compaction there is no HEAD publication to admit. Writers may
	// append after this snapshot, but they must retain these refs and their new
	// extent object generation is above this snapshot's GC generation.
	if len(priorPacked) >= len(priorRefs) {
		keep := make(map[string]struct{}, len(priorRefs))
		for _, extent := range priorRefs {
			keep[m.key(extentObjectKey(extent.hash, extent.object))] = struct{}{}
		}
		return m.cleanupDeletes(ctx, grace, keep, priorHead.Generation)
	}
	var keep map[string]struct{}
	var gcGeneration uint64
	if err := m.withPublicationLock(ctx, "archive-gc-publish", func(ctx context.Context) error {
		for !m.transitionMu.TryLock() {
			timer := time.NewTimer(time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		defer m.transitionMu.Unlock()
		if err := m.cleanupPublication(ctx, priorHead, priorRefs, priorPacked); err != nil {
			return err
		}
		m.mu.Lock()
		keep = make(map[string]struct{}, len(m.extents))
		gcGeneration = m.head.Generation
		for _, extent := range m.extents {
			keep[m.key(extentObjectKey(extent.hash, extent.object))] = struct{}{}
		}
		m.mu.Unlock()
		return nil
	}); err != nil {
		return err
	}
	return m.cleanupDeletes(ctx, grace, keep, gcGeneration)
}

// cleanupPublication begins with a fresh remote Load after admission. No
// optimistic object upload or deletion state is carried across that boundary.
func (m *Manager) cleanupPublication(ctx context.Context, priorHead archiveHead, priorRefs, priorPacked []Extent) error {
	settled := false
	var priorUploaded []Extent
	for attempt := 0; attempt < maxPublishRetries; attempt++ {
		if err := archiveGCTrace(ctx, "load", func() error { return m.Load(ctx) }); err != nil {
			return err
		}
		m.mu.Lock()
		refs, snapshotHead, snapshotCAS := slices.Clone(m.extents), m.head, m.headCAS
		m.mu.Unlock()
		if snapshotHead.Sealed {
			return ErrArchiveSealed
		}
		reusePacking := canReuseCleanupCompaction(ctx, m.configID, snapshotHead, priorHead, refs, priorRefs, priorPacked)
		var compacted []Extent
		err := archiveGCTrace(ctx, "compaction", func() error {
			var err error
			if reusePacking {
				localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:compaction-choice:reuse")
				compacted, err = m.compactExtentsFrom(ctx, refs[len(priorRefs):], snapshotHead.BasePrefix, priorPacked)
			} else {
				localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:compaction-choice:full")
				compacted, err = m.compactExtents(ctx, refs, snapshotHead.BasePrefix)
			}
			return err
		})
		if err != nil {
			return err
		}
		if len(compacted) >= len(refs) {
			settled = true
			break
		}
		// Keep only this invocation's validated packing decision. Publication
		// changes extent metadata below; the retained slice must stay pristine.
		priorHead, priorRefs, priorPacked = snapshotHead, refs, slices.Clone(compacted)
		head := snapshotHead
		head.Inline = nil
		if head.Generation == ^uint64(0) {
			return fmt.Errorf("archive generation exhausted")
		}
		nextGeneration := head.Generation + 1
		previous, previousObject := [32]byte{}, uint64(0)
		reuseUploaded := reusePacking
		localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:extent-upload:begin")
		for i := range compacted {
			extent := &compacted[i]
			extent.inline = nil
			extent.PreviousHash, extent.PreviousObject = previous, previousObject
			data, err := encodeExtentWithValueValidator(*extent, m.validateValue)
			if err != nil {
				localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:extent-upload:error")
				return fmt.Errorf("encode compacted archive extent: %w", err)
			}
			if len(data) > maxExtentSize {
				localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:extent-upload:error")
				return fmt.Errorf("compacted archive extent exceeds %d bytes", maxExtentSize)
			}
			hash := sha256.Sum256(data)
			extent.hash = hash
			// Only complete groups can survive appended decisions. The current
			// predecessor is part of the encoded hash, and the saved object was
			// acknowledged or verified earlier in this Cleanup invocation.
			if reuseUploaded && i < len(compacted)-1 && i < len(priorUploaded) &&
				canReuseCleanupUpload(hash, priorUploaded[i], snapshotHead.Generation) {
				extent.object = priorUploaded[i].object
				previous, previousObject = hash, extent.object
				continue
			}
			reuseUploaded = false
			if err := m.uploadExtent(ctx, hash, data, nextGeneration); err != nil {
				localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:extent-upload:error")
				return err
			}
			extent.object = nextGeneration
			previous, previousObject = hash, nextGeneration
		}
		// The mutable final group is never retained. An error above leaves no
		// new eligible upload state for a later attempt.
		priorUploaded = slices.Clone(compacted[:max(0, len(compacted)-1)])
		localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:extent-upload:success")
		head.TailHash, head.TailObject = previous, previousObject
		head.Generation = nextGeneration
		if err := archiveGCTrace(ctx, "publication", func() error {
			err := m.publishHead(ctx, head, snapshotCAS)
			if localtesthooks.Enabled {
				switch {
				case err == nil:
					localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:publication-result:success")
				case m.bucket.IsConditionNotMetErr(err):
					localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:publication-result:typed_condition")
				case ctx.Err() != nil && errors.Is(err, ctx.Err()):
					localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:publication-result:context_done")
				default:
					localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:publication-result:other")
				}
			}
			return err
		}); err != nil {
			if m.cas {
				continue
			}
			return err
		}
		if err := archiveGCTrace(ctx, "readback", func() error { return m.refreshPublishedHead(ctx, head, snapshotCAS, compacted) }); err != nil {
			return err
		}
		verifier := NewManager(m.bucket, m.prefix, m.configID)
		verifier.validateValue = m.validateValue
		if err := archiveGCTrace(ctx, "readback", func() error { return verifier.Load(ctx) }); err != nil {
			verifier.Close()
			return fmt.Errorf("verify compacted archive: %w", err)
		}
		if verifier.head.Base < head.Base || verifier.head.Tip < head.Tip {
			verifier.Close()
			return fmt.Errorf("compacted archive head regressed during verification")
		}
		verifier.Close()
		settled = true
		break
	}
	if !settled {
		return fmt.Errorf("archive cleanup conflicted too many times")
	}
	return nil
}

// cleanupDeletes runs without publication admission but still under GC_LOCK.
func (m *Manager) cleanupDeletes(ctx context.Context, grace time.Duration, keep map[string]struct{}, gcGeneration uint64) error {
	cutoff := time.Now().Add(-grace)
	var pinnedGeneration uint64
	err := archiveGCTrace(ctx, "pins", func() error {
		var err error
		pinnedGeneration, err = m.maxActiveRecoveryGeneration(ctx)
		return err
	})
	if err != nil {
		return err
	}
	_ = archiveGCTrace(ctx, "readers", func() error { m.waitReaders(); return nil })
	markers := make(map[string]time.Time)
	localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:candidate-scan:begin")
	err = m.bucket.IterWithAttributes(ctx, m.key("archive/gc-candidates"), func(attributes objstore.IterObjectAttributes) error {
		modified, ok := attributes.LastModified()
		if !ok {
			objectAttributes, err := m.bucket.Attributes(ctx, attributes.Name)
			if err != nil {
				return err
			}
			modified = objectAttributes.LastModified
		}
		markers[attributes.Name] = modified
		return nil
	}, objstore.WithUpdatedAt(), objstore.WithRecursiveIter())
	if err != nil {
		localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:candidate-scan:error")
		return err
	}
	localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:candidate-scan:success")
	deleteCtx, cancelDeletes := context.WithCancel(ctx)
	defer cancelDeletes()
	deletes, deleteCtx := errgroup.WithContext(deleteCtx)
	deletes.SetLimit(4)
	for _, dir := range []string{"archive/manifests", "archive/blocks"} {
		localtesthooks.HitArchiveGCPhase(deleteCtx, "archive-gc:object-scan:begin")
		err := m.bucket.Iter(deleteCtx, m.key(dir), func(name string) error {
			if err := deleteCtx.Err(); err != nil {
				return err
			}
			marker := m.gcMarkerKey(name)
			markedAt, marked := markers[marker]
			delete(markers, marker)
			if dir == "archive/blocks" {
				generation, ok := extentObjectGeneration(name)
				if !ok {
					return nil
				}
				if generation > gcGeneration {
					if marked {
						return m.bucket.Delete(ctx, marker)
					}
					return nil
				}
				if pinnedGeneration != 0 && generation <= pinnedGeneration {
					if marked {
						return m.bucket.Delete(ctx, marker)
					}
					return nil
				}
			}
			if _, ok := keep[name]; ok {
				if marked {
					if err := m.bucket.Delete(ctx, marker); err != nil && !m.bucket.IsObjNotFoundErr(err) {
						return err
					}
				}
				return nil
			}
			if !marked {
				err := m.bucket.Upload(ctx, marker, bytes.NewReader([]byte(name)), objstore.WithIfNotExists())
				if err != nil && !m.bucket.IsConditionNotMetErr(err) {
					return err
				}
				return nil
			}
			if markedAt.After(cutoff) {
				return nil
			}
			deletes.Go(func() error {
				if err := deleteCtx.Err(); err != nil {
					return err
				}
				if err := m.bucket.Delete(deleteCtx, name); err != nil && !m.bucket.IsObjNotFoundErr(err) {
					return err
				}
				if err := m.bucket.Delete(deleteCtx, marker); err != nil && !m.bucket.IsObjNotFoundErr(err) {
					return err
				}
				return nil
			})
			return deleteCtx.Err()
		})
		if err != nil {
			localtesthooks.HitArchiveGCPhase(deleteCtx, "archive-gc:object-scan:error")
			cancelDeletes()
			return errors.Join(err, deletes.Wait())
		}
		localtesthooks.HitArchiveGCPhase(deleteCtx, "archive-gc:object-scan:success")
	}
	if err := archiveGCTrace(deleteCtx, "delete-wait", deletes.Wait); err != nil {
		return err
	}
	localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:marker-cleanup:begin")
	for marker := range markers {
		if err := m.bucket.Delete(ctx, marker); err != nil && !m.bucket.IsObjNotFoundErr(err) {
			localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:marker-cleanup:error")
			return err
		}
	}
	localtesthooks.HitArchiveGCPhase(ctx, "archive-gc:marker-cleanup:success")
	return nil
}

func (m *Manager) gcMarkerKey(name string) string {
	hash := sha256.Sum256([]byte(name))
	return m.key(fmt.Sprintf("archive/gc-candidates/%x", hash))
}

func (m *Manager) gcLockKey() string { return m.key("archive/GC_LOCK") }

func (m *Manager) publicationLockKey() string { return m.key("archive/PUBLISH_LOCK") }

type publicationLeaseContextKey struct{}

type optimisticSyncContextKey struct{}

var errOptimisticCASConflict = errors.New("optimistic archive CAS conflict")

func (m *Manager) recoveryPinKey(owner string) string {
	hash := sha256.Sum256([]byte(owner))
	return m.key(fmt.Sprintf("archive/recovery-pins/%x", hash))
}

func (m *Manager) withGCLock(ctx context.Context, owner string, work func(context.Context) error) error {
	entered := false
	err := m.withArchiveLock(ctx, m.gcLockKey(), owner, true, func(workCtx context.Context) error {
		entered = true
		return work(workCtx)
	})
	if errors.Is(err, ErrArchiveBusy) {
		m.traceArchiveBusy(ctx, owner, m.gcLockKey(), "returned", "terminal", entered)
	}
	return err
}

// traceArchiveBusy emits only allowlisted diagnostic categories. The disabled
// hook returns before constructing a key or retaining a lock identity.
func (m *Manager) traceArchiveBusy(ctx context.Context, owner, key, branch, stage string, entered bool) {
	if !localtesthooks.Enabled {
		return
	}
	operation := "other"
	switch owner {
	case "archive-sync":
		operation = "archive-sync"
	case "archive-trim":
		operation = "archive-trim"
	case "archive-gc", "archive-gc-publish":
		operation = "archive-gc"
	case "archive-initialize":
		operation = "archive-initialize"
	}
	resource := "other"
	switch key {
	case m.gcLockKey():
		resource = "gc_lock"
	case m.publicationLockKey():
		resource = "publication_lock"
	case m.key("archive/recovery-pins"):
		resource = "recovery_pin"
	}
	localtesthooks.HitArchiveBusy(ctx, localtesthooks.ArchiveBusyEvent{
		Operation: operation, Resource: resource, Branch: branch, Stage: stage, Entered: entered,
	})
}

// recoveryPinKeyHash returns the bounded hash suffix already used for the pin
// object key. It accepts only the exact Manager namespace for recovery pins —
// including the cluster prefix Node adds — and never returns the owner string
// or the full object key. Any foreign or malformed key stays unknown.
func (m *Manager) recoveryPinKeyHash(key string) string {
	const namespace = "archive/recovery-pins/"
	// The Manager prefix is the authoritative namespace; the unprefixed form is
	// accepted only because an empty prefix already yields that exact value.
	prefix := m.key(namespace)
	if !strings.HasPrefix(key, prefix) {
		return "unknown"
	}
	hash := strings.TrimPrefix(key, prefix)
	// The suffix is always a full lowercase SHA-256 hex digest of the owner.
	// Requiring that exact shape before truncating keeps arbitrary plaintext from
	// being emitted as a key hash: a key that is not an owner digest never
	// contributes any of its own characters.
	if len(hash) != 64 || !isLowerHex(hash) {
		return "unknown"
	}
	return hash[:16]
}

// isLowerHex reports whether s is entirely lowercase hexadecimal.
func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return len(s) > 0
}

// recoveryPinLeaseState classifies a stored lease without retaining its value.
func recoveryPinLeaseState(leaseUntilMS, nowMS int64) (string, int64) {
	switch {
	case leaseUntilMS == 0:
		return localtesthooks.RecoveryPinLeaseZero, 0
	case leaseUntilMS <= nowMS:
		return localtesthooks.RecoveryPinLeaseExpired, leaseUntilMS - nowMS
	default:
		return localtesthooks.RecoveryPinLeaseActive, leaseUntilMS - nowMS
	}
}

// traceRecoveryPin emits one lifecycle event derived only from a pin already
// read on this path. It performs no additional provider IO.
func (m *Manager) traceRecoveryPin(ctx context.Context, key, phase string, pin archiveRecoveryPin) {
	if !localtesthooks.Enabled {
		return
	}
	nowMS := time.Now().UnixMilli()
	state, delta := recoveryPinLeaseState(pin.LeaseUntilMS, nowMS)
	localtesthooks.HitRecoveryPin(ctx, localtesthooks.RecoveryPinEvent{
		Phase: phase, KeyHash: m.recoveryPinKeyHash(key), OwnerCategory: localtesthooks.RecoveryPinCategory(ctx),
		LeaseState: state, LeaseDeltaMS: delta, ReadStatus: localtesthooks.RecoveryPinReadOK,
		WriteStatus: localtesthooks.RecoveryPinWriteUnknown, ReadbackStatus: localtesthooks.RecoveryPinReadbackNone,
		VersionPresent: pin.version != nil, ObservedAtMS: nowMS,
	})
}

// traceRecoveryPinReadback emits a create event whose stored record was
// traceRecoveryPinCreateAttempt emits the pre-upload create boundary using
// only the record the caller already read. A missing record is reported as a
// read miss; no additional provider IO is performed.
func (m *Manager) traceRecoveryPinCreateAttempt(ctx context.Context, key string, existing *archiveRecoveryPin) {
	if !localtesthooks.Enabled {
		return
	}
	nowMS := time.Now().UnixMilli()
	event := localtesthooks.RecoveryPinEvent{
		Phase: localtesthooks.RecoveryPinCreateAttempt, KeyHash: m.recoveryPinKeyHash(key),
		OwnerCategory: localtesthooks.RecoveryPinCategory(ctx), LeaseState: localtesthooks.RecoveryPinLeaseUnknown,
		ReadStatus: localtesthooks.RecoveryPinReadMissing, WriteStatus: localtesthooks.RecoveryPinWriteUnknown,
		ReadbackStatus: localtesthooks.RecoveryPinReadbackNone, ObservedAtMS: nowMS,
	}
	if existing != nil {
		state, delta := recoveryPinLeaseState(existing.LeaseUntilMS, nowMS)
		event.LeaseState, event.LeaseDeltaMS = state, delta
		event.ReadStatus, event.VersionPresent = localtesthooks.RecoveryPinReadOK, existing.version != nil
	}
	localtesthooks.HitRecoveryPin(ctx, event)
}

// traceRecoveryPinReadback emits a create event whose stored record was
// already re-read and compared by the existing confirm helper.
func (m *Manager) traceRecoveryPinReadback(ctx context.Context, key, phase string, pin archiveRecoveryPin) {
	if !localtesthooks.Enabled {
		return
	}
	nowMS := time.Now().UnixMilli()
	state, delta := recoveryPinLeaseState(pin.LeaseUntilMS, nowMS)
	localtesthooks.HitRecoveryPin(ctx, localtesthooks.RecoveryPinEvent{
		Phase: phase, KeyHash: m.recoveryPinKeyHash(key), OwnerCategory: localtesthooks.RecoveryPinCategory(ctx),
		LeaseState: state, LeaseDeltaMS: delta, ReadStatus: localtesthooks.RecoveryPinReadOK,
		WriteStatus: localtesthooks.RecoveryPinWriteOK, ReadbackStatus: localtesthooks.RecoveryPinReadbackDone,
		VersionPresent: pin.version != nil, ObservedAtMS: nowMS,
	})
}

// traceRecoveryPinRead emits a finite read outcome without the pin body.
// traceRecoveryPinIdentityMismatch emits the pre-upload close boundary where
// the stored record does not match the snapshot. No write is attempted, so the
// write status stays not_attempted and never claims a conditional conflict.
// traceRecoveryPinReadFailure emits one terminal row for a failed read. The
// write status stays not_attempted because no upload followed the read.
func (m *Manager) traceRecoveryPinReadFailure(ctx context.Context, key, phase, readStatus string) {
	if !localtesthooks.Enabled {
		return
	}
	localtesthooks.HitRecoveryPin(ctx, localtesthooks.RecoveryPinEvent{
		Phase: phase, KeyHash: m.recoveryPinKeyHash(key), OwnerCategory: localtesthooks.RecoveryPinCategory(ctx),
		LeaseState: localtesthooks.RecoveryPinLeaseUnknown, ReadStatus: readStatus,
		WriteStatus: localtesthooks.RecoveryPinWriteNotAttempted, ReadbackStatus: localtesthooks.RecoveryPinReadbackNone,
		ObservedAtMS: time.Now().UnixMilli(),
	})
}

func (m *Manager) traceRecoveryPinIdentityMismatch(ctx context.Context, key string) {
	if !localtesthooks.Enabled {
		return
	}
	localtesthooks.HitRecoveryPin(ctx, localtesthooks.RecoveryPinEvent{
		Phase: localtesthooks.RecoveryPinCloseConflict, KeyHash: m.recoveryPinKeyHash(key),
		OwnerCategory: localtesthooks.RecoveryPinCategory(ctx), LeaseState: localtesthooks.RecoveryPinLeaseUnknown,
		ReadStatus: localtesthooks.RecoveryPinReadIdentityMismatch, WriteStatus: localtesthooks.RecoveryPinWriteNotAttempted,
		ReadbackStatus: localtesthooks.RecoveryPinReadbackNone, ObservedAtMS: time.Now().UnixMilli(),
	})
}

func (m *Manager) traceRecoveryPinRead(ctx context.Context, key, phase, status string) {
	if !localtesthooks.Enabled {
		return
	}
	localtesthooks.HitRecoveryPin(ctx, localtesthooks.RecoveryPinEvent{
		Phase: phase, KeyHash: m.recoveryPinKeyHash(key), OwnerCategory: localtesthooks.RecoveryPinCategory(ctx),
		LeaseState: localtesthooks.RecoveryPinLeaseUnknown, ReadStatus: status,
		WriteStatus: localtesthooks.RecoveryPinWriteUnknown, ReadbackStatus: localtesthooks.RecoveryPinReadbackNone,
		ObservedAtMS: time.Now().UnixMilli(),
	})
}

// traceRecoveryPinWrite emits a finite write outcome without the pin body.
func (m *Manager) traceRecoveryPinWrite(ctx context.Context, key, phase, status string) {
	if !localtesthooks.Enabled {
		return
	}
	localtesthooks.HitRecoveryPin(ctx, localtesthooks.RecoveryPinEvent{
		Phase: phase, KeyHash: m.recoveryPinKeyHash(key), OwnerCategory: localtesthooks.RecoveryPinCategory(ctx),
		LeaseState: localtesthooks.RecoveryPinLeaseUnknown, ReadStatus: localtesthooks.RecoveryPinReadUnknown,
		WriteStatus: status, ReadbackStatus: localtesthooks.RecoveryPinReadbackNone,
		ObservedAtMS: time.Now().UnixMilli(),
	})
}

// withPublicationLock waits only before work begins. An error after entry may
// follow an ambiguous HEAD write and must never replay the whole operation.
func (m *Manager) withPublicationLock(ctx context.Context, owner string, work func(context.Context) error) error {
	return m.withPublicationLockRecheck(ctx, owner, nil, work)
}

// withPublicationLockRecheck may acknowledge completed work only after a busy,
// unentered admission attempt. Other publication paths keep their old behavior.
func (m *Manager) withPublicationLockRecheck(ctx context.Context, owner string, recheck func(context.Context) (bool, error), work func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for {
		entered := false
		err := m.withArchiveLock(ctx, m.publicationLockKey(), owner, false, func(workCtx context.Context) error {
			entered = true
			return work(workCtx)
		})
		if entered || !errors.Is(err, ErrArchiveBusy) {
			if errors.Is(err, ErrArchiveBusy) {
				m.traceArchiveBusy(ctx, owner, m.publicationLockKey(), "returned", "terminal", entered)
			}
			return err
		}
		if _, bounded := ctx.Deadline(); !bounded {
			m.traceArchiveBusy(ctx, owner, m.publicationLockKey(), "returned", "terminal", false)
			return err
		}
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if recheck != nil {
			covered, err := recheck(ctx)
			if err != nil {
				return err
			}
			if covered {
				return nil
			}
		}
	}
}

func (m *Manager) withOptimisticPublicationRecheck(ctx context.Context, owner string, recheck func(context.Context) (bool, error), work func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	workCtx := context.WithValue(ctx, optimisticSyncContextKey{}, true)
	for {
		err := work(workCtx)
		if !errors.Is(err, ErrArchiveBusy) {
			return err
		}
		if _, bounded := ctx.Deadline(); !bounded {
			m.traceArchiveBusy(ctx, owner, m.publicationLockKey(), "returned", "terminal", false)
			return err
		}
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if recheck != nil {
			covered, err := recheck(ctx)
			if err != nil {
				return err
			}
			if covered {
				return nil
			}
		}
	}
}

func (m *Manager) ensurePublicationLockFree(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	key := m.publicationLockKey()
	attrs, err := m.bucket.Attributes(objmetrics.WithExpectedNotFound(ctx), key)
	if err != nil {
		if m.bucket.IsObjNotFoundErr(err) {
			return true, nil
		}
		return false, err
	}
	m.mu.Lock()
	cached := m.cachedFreePubLock
	m.mu.Unlock()
	if cached != nil && sameObjectVersion(cached.version, attrs.Version) && cached.LeaseUntilMS <= time.Now().UnixMilli() {
		return true, nil
	}
	stored, err := m.readArchiveLock(ctx, key)
	if err != nil {
		if m.bucket.IsObjNotFoundErr(err) {
			return false, nil
		}
		return false, err
	}
	if stored.LeaseUntilMS > time.Now().UnixMilli() {
		m.traceArchiveBusy(ctx, "archive-sync", key, "held", "site", false)
		return false, ErrArchiveBusy
	}
	m.mu.Lock()
	m.cachedFreePubLock = stored
	m.mu.Unlock()
	return false, nil
}

func (m *Manager) withArchiveLock(ctx context.Context, key, owner string, gcTrace bool, work func(context.Context) error) error {
	var lock *archiveGCLock
	acquire := func() error {
		var err error
		lock, err = m.acquireArchiveLock(ctx, key, owner, archivePinLease)
		return err
	}
	var err error
	if gcTrace {
		err = archiveGCTrace(ctx, "remote-lock", acquire)
	} else {
		err = acquire()
	}
	if err != nil {
		return err
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if !gcTrace {
		workCtx = context.WithValue(workCtx, publicationLeaseContextKey{}, *lock)
	}
	var lockMu sync.Mutex
	current := lock
	renewErr := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(archivePinLease / 3)
		defer ticker.Stop()
		for {
			select {
			case <-workCtx.Done():
				return
			case <-ticker.C:
				lockMu.Lock()
				next, err := m.renewArchiveLock(workCtx, key, current, archivePinLease)
				if err == nil {
					current = next
				}
				lockMu.Unlock()
				if err != nil {
					select {
					case renewErr <- err:
					default:
					}
					cancel()
					return
				}
			}
		}
	}()
	err = work(workCtx)
	if !gcTrace && err == nil {
		// A lease that expired during an in-flight HEAD write cannot turn an
		// ambiguous publication into a reported durable success.
		err = m.confirmPublicationLease(workCtx)
	}
	cancel()
	<-done
	lockMu.Lock()
	lock = current
	lockMu.Unlock()
	releaseCtx, releaseCancel := context.WithTimeout(context.Background(), 5*time.Second)
	// The release keeps its own fresh background deadline and cancellation. It
	// carries only the archive Busy observer so a release-side Busy return stays
	// attributable; no other value, deadline, or lock policy crosses over.
	releaseCtx = localtesthooks.CarryArchiveBusyObserver(releaseCtx, ctx)
	release := func() error { return m.releaseArchiveLock(releaseCtx, key, lock) }
	var releaseErr error
	if gcTrace {
		releaseErr = archiveGCTrace(ctx, "lock-release", release)
	} else if !m.inline.Load() && err == nil && len(renewErr) == 0 && lock.version != nil && lock.version.Value != "" {
		// Renewal has stopped. Use the last confirmed version without masking a
		// failed or ambiguous conditional release with another attempt.
		releaseErr = m.expireArchiveLock(releaseCtx, key, *lock)
	} else {
		releaseErr = release()
	}
	releaseCancel()
	if err == nil && releaseErr != nil && (!gcTrace || !errors.Is(releaseErr, ErrArchiveBusy)) {
		err = releaseErr
	} else if gcTrace && errors.Is(releaseErr, ErrArchiveBusy) {
		m.traceArchiveBusy(ctx, owner, key, "release_mismatch_or_conflict", "suppressed", true)
	}
	if errors.Is(releaseErr, ErrArchiveBusy) && !gcTrace {
		m.traceArchiveBusy(releaseCtx, owner, key, "release_mismatch_or_conflict", "terminal", true)
	}
	// Only a cleanly released, live-pin refusal can be deferred by the
	// certified-checkpoint caller. Preserve any concurrent lease or context
	// failure as a distinct, terminal outcome.
	if err == ErrActiveRecoveryPin {
		if releaseErr != nil {
			err = errors.Join(err, releaseErr)
		}
		select {
		case renewFailure := <-renewErr:
			err = errors.Join(err, renewFailure)
		default:
		}
		if ctx.Err() != nil {
			err = errors.Join(err, ctx.Err())
		}
	}
	if err == nil {
		select {
		case err := <-renewErr:
			return err
		default:
		}
	}
	return err
}

func (m *Manager) acquireGCLock(ctx context.Context, owner string, lease time.Duration) (*archiveGCLock, error) {
	return m.acquireArchiveLock(ctx, m.gcLockKey(), owner, lease)
}

func (m *Manager) acquireArchiveLock(ctx context.Context, key, owner string, lease time.Duration) (*archiveGCLock, error) {
	if owner == "" || lease <= 0 {
		m.traceArchiveBusy(ctx, owner, key, "invalid_admission", "site", false)
		return nil, ErrArchiveBusy
	}
	for range maxPublishRetries {
		current, err := m.readArchiveLock(objmetrics.WithExpectedNotFound(ctx), key)
		if err != nil && !m.bucket.IsObjNotFoundErr(err) {
			return nil, err
		}
		now := time.Now()
		if err == nil && current.LeaseUntilMS > now.UnixMilli() {
			m.traceArchiveBusy(ctx, owner, key, "active_live_lease", "site", false)
			if key == m.gcLockKey() {
				return nil, ErrActiveGCLock
			}
			return nil, ErrArchiveBusy
		}
		lock := archiveGCLock{OwnerID: owner, Generation: 1, LeaseUntilMS: now.Add(lease).UnixMilli()}
		options := []objstore.ObjectUploadOption{objstore.WithIfNotExists()}
		if err == nil {
			if current.Generation == ^uint64(0) {
				return nil, fmt.Errorf("archive lock generation exhausted")
			}
			lock.version = current.version
			lock.Generation = current.Generation + 1
			options = []objstore.ObjectUploadOption{objstore.WithIfMatch(current.version)}
		}
		if err := m.writeArchiveLock(ctx, key, lock, options...); err != nil {
			if m.bucket.IsConditionNotMetErr(err) {
				continue
			}
			return nil, err
		}
		confirmed, err := m.confirmArchiveLock(ctx, key, lock, false)
		if canceled := ctx.Err(); canceled != nil && (err == nil || errors.Is(err, canceled)) {
			// The conditional PUT succeeded, but the caller cannot enter work.
			// Require the exact live lease (including expiry) and expire only
			// its observed version. Never clean up an ambiguous acquisition PUT.
			releaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			releaseCtx = localtesthooks.CarryArchiveBusyObserver(releaseCtx, ctx)
			if confirmed == nil {
				confirmed, err = m.confirmArchiveLock(releaseCtx, key, lock, false)
			}
			if err == nil && confirmed.version != nil && confirmed.version.Value != "" {
				err = m.expireArchiveLock(releaseCtx, key, *confirmed)
			}
			if err != nil {
				return nil, errors.Join(canceled, err)
			}
			return nil, canceled
		}
		return confirmed, err
	}
	m.traceArchiveBusy(ctx, owner, key, "conditional_exhausted", "site", false)
	return nil, ErrArchiveBusy
}

func (m *Manager) releaseGCLock(ctx context.Context, lock *archiveGCLock) error {
	return m.releaseArchiveLock(ctx, m.gcLockKey(), lock)
}

func (m *Manager) releaseArchiveLock(ctx context.Context, key string, lock *archiveGCLock) error {
	current, err := m.readArchiveLock(ctx, key)
	if err != nil {
		return err
	}
	if lock == nil || current.OwnerID != lock.OwnerID || current.Generation != lock.Generation {
		m.traceArchiveBusy(ctx, "unknown", key, "release_mismatch_or_conflict", "site", true)
		return ErrArchiveBusy
	}
	return m.expireArchiveLock(ctx, key, *current)
}

func (m *Manager) expireArchiveLock(ctx context.Context, key string, lock archiveGCLock) error {
	lock.LeaseUntilMS = time.Now().UnixMilli()
	if err := m.writeArchiveLock(ctx, key, lock, objstore.WithIfMatch(lock.version)); err != nil {
		if m.bucket.IsConditionNotMetErr(err) {
			m.traceArchiveBusy(ctx, "unknown", key, "release_mismatch_or_conflict", "site", true)
			return ErrArchiveBusy
		}
		return err
	}
	return nil
}

func (m *Manager) renewGCLock(ctx context.Context, lock *archiveGCLock, lease time.Duration) (*archiveGCLock, error) {
	return m.renewArchiveLock(ctx, m.gcLockKey(), lock, lease)
}

func (m *Manager) renewArchiveLock(ctx context.Context, key string, lock *archiveGCLock, lease time.Duration) (*archiveGCLock, error) {
	if lock == nil || lease <= 0 {
		m.traceArchiveBusy(ctx, "unknown", key, "renew_invalid", "site", true)
		return nil, ErrArchiveBusy
	}
	current, err := m.readArchiveLock(ctx, key)
	if err != nil {
		return nil, err
	}
	if current.OwnerID != lock.OwnerID || current.Generation != lock.Generation || current.LeaseUntilMS <= time.Now().UnixMilli() {
		m.traceArchiveBusy(ctx, "unknown", key, "renew_mismatch_or_expired", "site", true)
		return nil, ErrArchiveBusy
	}
	current.LeaseUntilMS = time.Now().Add(lease).UnixMilli()
	if err := m.writeArchiveLock(ctx, key, *current, objstore.WithIfMatch(current.version)); err != nil {
		if m.bucket.IsConditionNotMetErr(err) {
			m.traceArchiveBusy(ctx, "unknown", key, "renew_mismatch_or_conflict", "site", true)
			return nil, ErrArchiveBusy
		}
		return nil, err
	}
	return m.confirmArchiveLock(ctx, key, *current, true)
}

func (m *Manager) confirmGCLock(ctx context.Context, expected archiveGCLock) (*archiveGCLock, error) {
	return m.confirmArchiveLock(ctx, m.gcLockKey(), expected, false)
}

func (m *Manager) confirmArchiveLock(ctx context.Context, key string, expected archiveGCLock, entered bool) (*archiveGCLock, error) {
	stored, err := m.readArchiveLock(ctx, key)
	if err != nil {
		if m.bucket.IsObjNotFoundErr(err) {
			m.traceArchiveBusy(ctx, "unknown", key, "confirm_missing", "site", entered)
			return nil, ErrArchiveBusy
		}
		return nil, err
	}
	observed := *stored
	observed.version, expected.version = nil, nil
	if observed != expected || observed.LeaseUntilMS <= time.Now().UnixMilli() {
		m.traceArchiveBusy(ctx, "unknown", key, "confirm_mismatch_or_expired", "site", entered)
		return nil, ErrArchiveBusy
	}
	return stored, nil
}

func (m *Manager) readGCLock(ctx context.Context) (*archiveGCLock, error) {
	return m.readArchiveLock(ctx, m.gcLockKey())
}

func (m *Manager) readArchiveLock(ctx context.Context, key string) (*archiveGCLock, error) {
	return m.readArchiveLockVersion(ctx, key, nil)
}

func (m *Manager) readArchiveLockVersion(ctx context.Context, key string, known *archiveGCLock) (*archiveGCLock, error) {
	if m.inline.Load() && key == m.publicationLockKey() {
		return m.readInlineLock(ctx)
	}
	var version *objstore.ObjectVersion
	if known != nil {
		version = known.version
	}
	attributes, data, unchanged, err := m.readStableObject(ctx, key, version, false, maxHeadSize)
	if err != nil {
		return nil, err
	}
	if unchanged {
		// The version binds the fields decoded when the lease was acquired.
		return known, nil
	}
	var lock archiveGCLock
	if err := json.Unmarshal(data, &lock); err != nil {
		return nil, err
	}
	if lock.OwnerID == "" || lock.Generation == 0 {
		return nil, fmt.Errorf("invalid archive GC lock")
	}
	lock.version = attributes.Version
	return &lock, nil
}

func (m *Manager) writeGCLock(ctx context.Context, lock archiveGCLock, options ...objstore.ObjectUploadOption) error {
	return m.writeArchiveLock(ctx, m.gcLockKey(), lock, options...)
}

func (m *Manager) writeArchiveLock(ctx context.Context, key string, lock archiveGCLock, options ...objstore.ObjectUploadOption) error {
	if m.inline.Load() && key == m.publicationLockKey() {
		return m.writeInlineLock(ctx, lock)
	}
	lock.version = nil
	data, err := json.Marshal(lock)
	if err != nil {
		return err
	}
	return m.bucket.Upload(ctx, key, bytes.NewReader(data), options...)
}

func (m *Manager) readRecoveryPin(ctx context.Context, key string) (*archiveRecoveryPin, error) {
	attributes, data, _, err := m.readStableObject(ctx, key, nil, false, maxHeadSize)
	if err != nil {
		return nil, err
	}
	var pin archiveRecoveryPin
	if err := json.Unmarshal(data, &pin); err != nil {
		return nil, err
	}
	if pin.OwnerID == "" || pin.Token == "" || pin.Tip < pin.Base || pin.Tip > pin.Base && pin.TailHash == ([32]byte{}) || (pin.TailHash == ([32]byte{})) != (pin.TailObject == 0) {
		return nil, fmt.Errorf("invalid archive recovery pin")
	}
	pin.version = attributes.Version
	return &pin, nil
}

func (m *Manager) confirmRecoveryPin(ctx context.Context, key string, expected archiveRecoveryPin) (*archiveRecoveryPin, error) {
	stored, err := m.readRecoveryPin(ctx, key)
	if err != nil {
		if m.bucket.IsObjNotFoundErr(err) {
			return nil, ErrArchiveBusy
		}
		return nil, err
	}
	observed := *stored
	observed.version, expected.version = nil, nil
	if observed != expected || observed.LeaseUntilMS <= time.Now().UnixMilli() {
		return nil, ErrArchiveBusy
	}
	return stored, nil
}

func (m *Manager) writeRecoveryPin(ctx context.Context, key string, pin archiveRecoveryPin, options ...objstore.ObjectUploadOption) error {
	pin.version = nil
	data, err := json.Marshal(pin)
	if err != nil {
		return err
	}
	return m.bucket.Upload(ctx, key, bytes.NewReader(data), options...)
}

func (m *Manager) maxActiveRecoveryGeneration(ctx context.Context) (uint64, error) {
	var generation uint64
	now := time.Now().UnixMilli()
	err := m.bucket.Iter(ctx, m.key("archive/recovery-pins"), func(key string) error {
		pin, err := m.readRecoveryPin(objmetrics.WithExpectedNotFound(ctx), key)
		if err != nil {
			if m.bucket.IsObjNotFoundErr(err) {
				return nil
			}
			return err
		}
		if pin.LeaseUntilMS == 0 {
			return nil
		}
		if pin.LeaseUntilMS <= now {
			// The stored lease is already past its expiry. Report the observed
			// classification before the tombstone write, using only the record the
			// guard already read.
			m.traceRecoveryPin(ctx, key, localtesthooks.RecoveryPinGuardRead, *pin)
			pin.LeaseUntilMS = 0
			if err := m.writeRecoveryPin(ctx, key, *pin, objstore.WithIfMatch(pin.version)); err != nil {
				if m.bucket.IsConditionNotMetErr(err) {
					m.traceArchiveBusy(ctx, "unknown", m.key("archive/recovery-pins"), "pin_expiry_conflict", "site", true)
					return ErrArchiveBusy
				}
				return err
			}
			return nil
		}
		generation = max(generation, pin.TailObject)
		return nil
	})
	return generation, err
}

func (m *Manager) hasActiveRecoveryPins(ctx context.Context) (bool, error) {
	active := false
	now := time.Now().UnixMilli()
	err := m.bucket.Iter(ctx, m.key("archive/recovery-pins"), func(key string) error {
		pin, err := m.readRecoveryPin(objmetrics.WithExpectedNotFound(ctx), key)
		if err != nil {
			if m.bucket.IsObjNotFoundErr(err) {
				return nil
			}
			return err
		}
		if pin.LeaseUntilMS == 0 {
			return nil
		}
		if pin.LeaseUntilMS <= now {
			// The stored lease is already past its expiry. Report the observed
			// classification from the record the guard already read, before the
			// tombstone write.
			m.traceRecoveryPin(ctx, key, localtesthooks.RecoveryPinGuardRead, *pin)
			pin.LeaseUntilMS = 0
			if err := m.writeRecoveryPin(ctx, key, *pin, objstore.WithIfMatch(pin.version)); err != nil {
				if m.bucket.IsConditionNotMetErr(err) {
					m.traceArchiveBusy(ctx, "unknown", m.key("archive/recovery-pins"), "pin_expiry_conflict", "site", true)
					m.traceRecoveryPinWrite(ctx, key, localtesthooks.RecoveryPinGuardRead, localtesthooks.RecoveryPinWriteCondMet)
					return ErrArchiveBusy
				}
				m.traceRecoveryPinWrite(ctx, key, localtesthooks.RecoveryPinGuardRead, localtesthooks.RecoveryPinWriteUnknown)
				return err
			}
			m.traceRecoveryPinWrite(ctx, key, localtesthooks.RecoveryPinGuardRead, localtesthooks.RecoveryPinWriteOK)
			return nil
		}
		active = true
		// This is the exact pin that made the guard report an active recovery
		// pin. The guard cannot know which caller created it.
		m.traceRecoveryPinRead(ctx, key, localtesthooks.RecoveryPinGuardRead, localtesthooks.RecoveryPinReadOK)
		m.traceRecoveryPin(ctx, key, localtesthooks.RecoveryPinGuardRead, *pin)
		return nil
	})
	return active, err
}

func (m *Manager) compactExtents(ctx context.Context, refs []Extent, prefix [32]byte) ([]Extent, error) {
	if len(refs) < 2 {
		return refs, nil
	}
	return m.compactExtentsFrom(ctx, refs, prefix, nil)
}

// compactExtentsFrom resumes a validated packing decision at its last group.
// An appended decision can still change that group, so it is copied and
// repacked; earlier complete groups remain immutable within this Cleanup call.
func (m *Manager) compactExtentsFrom(ctx context.Context, refs []Extent, prefix [32]byte, packed []Extent) ([]Extent, error) {
	result := make([]Extent, 0, len(packed)+len(refs))
	var current Extent
	encodedDecisions := 0
	if len(packed) != 0 {
		result = append(result, packed[:len(packed)-1]...)
		current = packed[len(packed)-1]
		current.Decisions = slices.Clone(current.Decisions)
		prefix = current.EndPrefix
		for _, decision := range current.Decisions {
			encodedDecisions += archiveDecisionSize(decision)
		}
	}
	flush := func() {
		if len(current.Decisions) != 0 {
			result = append(result, current)
		}
	}
	for _, ref := range refs {
		extent, err := m.extentForRef(ctx, ref)
		if err != nil {
			return nil, err
		}
		for _, decision := range extent.Decisions {
			encodedSize := archiveDecisionSize(decision)
			if len(current.Decisions) == maxExtentItems {
				flush()
				current, encodedDecisions = Extent{}, 0
			}
			candidate := current
			if len(candidate.Decisions) == 0 {
				candidate = Extent{ConfigID: m.configID, Start: decision.Slot, StartPrefix: prefix}
			}
			candidate.End = decision.Slot
			candidate.EndPrefix = quepaxa.AdvancePrefixHash(prefix, decision.Slot, decision.Hash)
			nextSize, err := extentEncodedSize(candidate, encodedDecisions+encodedSize, len(current.Decisions)+1)
			if err != nil {
				return nil, err
			}
			if len(current.Decisions) != 0 && nextSize > maxExtentSize {
				flush()
				current, encodedDecisions = Extent{}, 0
			}
			if len(current.Decisions) == 0 {
				current = Extent{ConfigID: m.configID, Start: decision.Slot, StartPrefix: prefix}
			}
			current.Decisions = append(current.Decisions, decision)
			current.End = decision.Slot
			prefix = quepaxa.AdvancePrefixHash(prefix, decision.Slot, decision.Hash)
			current.EndPrefix = prefix
			encodedDecisions += encodedSize
		}
	}
	flush()
	return result, nil
}

func archiveRefPrefixEqual(refs, prefix []Extent) bool {
	if len(prefix) == 0 || len(refs) < len(prefix) {
		return false
	}
	for i, old := range prefix {
		ref := refs[i]
		if ref.ConfigID != old.ConfigID || ref.Start != old.Start || ref.End != old.End ||
			ref.StartPrefix != old.StartPrefix || ref.EndPrefix != old.EndPrefix ||
			ref.PreviousHash != old.PreviousHash || ref.PreviousObject != old.PreviousObject ||
			ref.hash != old.hash || ref.object != old.object {
			return false
		}
	}
	return true
}

func canReuseCleanupCompaction(ctx context.Context, configID uint, head, previous archiveHead, refs, previousRefs, packed []Extent) bool {
	return ctx.Err() == nil && !head.Sealed && head.ConfigID == configID && len(packed) != 0 &&
		archiveBaseEqual(head, previous) && archiveRefPrefixEqual(refs, previousRefs)
}

// The candidate hash is encoded using the current predecessor immediately
// before this check. Keep the acknowledged object's identity, not a fictitious
// copy in the new generation.
func canReuseCleanupUpload(hash [32]byte, saved Extent, currentGeneration uint64) bool {
	return saved.hash == hash && saved.object != 0 && saved.object <= currentGeneration
}

func archiveHeadsEqual(a, b archiveHead) bool {
	return a.InlineFormat == b.InlineFormat && bytes.Equal(a.Inline, b.Inline) && reflect.DeepEqual(a.Maintenance, b.Maintenance) &&
		a.ConfigID == b.ConfigID && a.Generation == b.Generation && a.Base == b.Base && a.BasePrefix == b.BasePrefix &&
		checkpointSealsEqual(a.BaseSeal, b.BaseSeal) && archiveDecisionsEqual(a.BaseDecision, b.BaseDecision) &&
		archiveAnchorsEqual(a.BaseAnchor, b.BaseAnchor) && archiveAnchorsEqual(a.LineageAnchor, b.LineageAnchor) &&
		a.Tip == b.Tip && a.TailHash == b.TailHash && a.TailObject == b.TailObject && a.Sealed == b.Sealed && a.SealOwner == b.SealOwner
}

func checkpointSealsEqual(a, b *quepaxa.CheckpointSeal) bool {
	return a == nil && b == nil || a != nil && b != nil && reflect.DeepEqual(*a, *b)
}

func archiveDecisionsEqual(a, b *quepaxa.DecidedValue) bool {
	return a == nil && b == nil || a != nil && b != nil && a.Slot == b.Slot && a.Hash == b.Hash && bytes.Equal(a.Value, b.Value) && bytes.Equal(a.Certificate, b.Certificate)
}

func archiveAnchorsEqual(a, b *archiveAnchorRef) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}

type extentRead struct {
	done   chan struct{}
	extent Extent
	err    error
	retry  bool
}

// Share only immutable block downloads. Each reader still validates its own
// reference, and a cancelled downloader cannot cancel independent readers.
func (m *Manager) cachedExtent(ctx context.Context, ref Extent) (Extent, error) {
	key := extentObject{hash: ref.hash, id: ref.object}
retry:
	m.cacheMu.Lock()
	extent, ok := m.cache[key]
	if ok {
		m.touchExtentLocked(key)
		m.cacheMu.Unlock()
		return extent, nil
	}
	if len(ref.inline) != 0 {
		m.cacheMu.Unlock()
		extent, err := m.readExtentRef(ctx, ref)
		if err == nil {
			m.rememberExtent(extent)
		}
		return extent, err
	}
	if pending := m.reads[key]; pending != nil {
		m.cacheMu.Unlock()
		select {
		case <-ctx.Done():
			return Extent{}, ctx.Err()
		case <-pending.done:
			if pending.retry && ctx.Err() == nil {
				goto retry
			}
			return pending.extent, pending.err
		}
	}
	if m.reads == nil {
		m.reads = make(map[extentObject]*extentRead)
	}
	pending := &extentRead{done: make(chan struct{})}
	m.reads[key] = pending
	m.cacheMu.Unlock()
	pending.extent, pending.err = m.readExtentRef(ctx, ref)
	if pending.err == nil {
		m.rememberExtent(pending.extent)
	}
	pending.retry = pending.err != nil && ctx.Err() != nil
	m.cacheMu.Lock()
	delete(m.reads, key)
	close(pending.done)
	m.cacheMu.Unlock()
	return pending.extent, pending.err
}

func (m *Manager) extentForRef(ctx context.Context, ref Extent) (Extent, error) {
	extent, err := m.cachedExtent(ctx, ref)
	if err != nil {
		return Extent{}, err
	}
	if ref.Start < extent.Start || ref.End != extent.End || ref.EndPrefix != extent.EndPrefix || ref.PreviousHash != extent.PreviousHash || ref.PreviousObject != extent.PreviousObject {
		return Extent{}, fmt.Errorf("invalid shared archive extent reference")
	}
	if ref.Start > extent.Start {
		offset := int(ref.Start - extent.Start)
		if offset >= len(extent.Decisions) {
			return Extent{}, fmt.Errorf("invalid shared archive extent reference")
		}
		if len(extent.prefixes) != len(extent.Decisions)+1 || extent.prefixes[offset] != ref.StartPrefix {
			return Extent{}, fmt.Errorf("invalid shared archive extent reference")
		}
		extent.Decisions = slices.Clone(extent.Decisions[offset:])
		extent.Start = ref.Start
		extent.StartPrefix = ref.StartPrefix
	} else if ref.StartPrefix != extent.StartPrefix {
		return Extent{}, fmt.Errorf("invalid shared archive extent reference")
	}
	return extent, nil
}

func (m *Manager) rememberExtent(extent Extent) {
	if len(extent.prefixes) != len(extent.Decisions)+1 {
		extent.prefixes = extentPrefixes(extent)
	}
	m.cacheMu.Lock()
	defer m.cacheMu.Unlock()
	key := extentObject{hash: extent.hash, id: extent.object}
	if _, ok := m.cache[key]; !ok && len(m.cacheLRU) == maxCachedExtents {
		delete(m.cache, m.cacheLRU[0])
		m.cacheLRU = m.cacheLRU[1:]
	}
	m.cache[key] = extent
	m.touchExtentLocked(key)
}

func (m *Manager) touchExtentLocked(key extentObject) {
	for i, existing := range m.cacheLRU {
		if existing == key {
			m.cacheLRU = append(m.cacheLRU[:i], m.cacheLRU[i+1:]...)
			break
		}
	}
	m.cacheLRU = append(m.cacheLRU, key)
}

func (m *Manager) readExtent(ctx context.Context, expected [32]byte, object uint64) (Extent, error) {
	if object == 0 {
		return Extent{}, fmt.Errorf("invalid archive extent object")
	}
	data, err := m.readObject(ctx, m.key(extentObjectKey(expected, object)), maxExtentSize)
	if err != nil {
		return Extent{}, err
	}
	return m.decodeStoredExtent(data, expected, object)
}

func (m *Manager) decodeStoredExtent(data []byte, expected [32]byte, object uint64) (Extent, error) {
	if object == 0 || sha256.Sum256(data) != expected {
		return Extent{}, fmt.Errorf("archive extent integrity mismatch")
	}
	data, err := decompressArchiveExtent(data)
	if err != nil {
		return Extent{}, fmt.Errorf("decompress archive extent: %w", err)
	}
	extent, err := decodeExtentWithValueValidator(data, m.validateValue)
	if err != nil {
		return Extent{}, err
	}
	if err := m.validateExtent(extent); err != nil {
		return Extent{}, err
	}
	if extent.PreviousObject > object {
		return Extent{}, fmt.Errorf("archive extent generation regressed")
	}
	extent.hash = expected
	extent.object = object
	extent.prefixes = extentPrefixes(extent)
	return extent, nil
}

func extentPrefixes(extent Extent) [][32]byte {
	prefixes := make([][32]byte, len(extent.Decisions)+1)
	prefixes[0] = extent.StartPrefix
	for i, decision := range extent.Decisions {
		prefixes[i+1] = quepaxa.AdvancePrefixHash(prefixes[i], decision.Slot, decision.Hash)
	}
	return prefixes
}

func (m *Manager) readObject(ctx context.Context, name string, limit int64) ([]byte, error) {
	r, err := m.bucket.Get(ctx, name)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return readLimitedObject(r, name, limit)
}

func readLimitedObject(r io.Reader, name string, limit int64) ([]byte, error) {
	data, buffered := objmetrics.TakeBufferedObject(r)
	if !buffered {
		var err error
		data, err = io.ReadAll(io.LimitReader(r, limit+1))
		if err != nil {
			return nil, err
		}
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("object %s exceeds size limit", name)
	}
	return data, nil
}

func (m *Manager) validateExtent(extent Extent) error {
	if extent.ConfigID != m.configID || extent.Start == 0 || extent.End < extent.Start || extent.PreviousHash == ([32]byte{}) && extent.PreviousObject != 0 || extent.PreviousHash != ([32]byte{}) && extent.PreviousObject == 0 || len(extent.Decisions) == 0 || len(extent.Decisions) > maxExtentItems || int(extent.End-extent.Start+1) != len(extent.Decisions) {
		return fmt.Errorf("invalid archive extent")
	}
	prefix := extent.StartPrefix
	for i, decision := range extent.Decisions {
		if decision.Slot != extent.Start+quepaxa.Slot(i) || sha256.Sum256(decision.Value) != decision.Hash || len(decision.Certificate) == 0 {
			return fmt.Errorf("invalid archived decision")
		}
		prefix = quepaxa.AdvancePrefixHash(prefix, decision.Slot, decision.Hash)
	}
	if prefix != extent.EndPrefix {
		return fmt.Errorf("archive extent prefix mismatch")
	}
	return nil
}

func extentKey(hash [32]byte) string {
	return fmt.Sprintf("archive/blocks/%x.bin", hash)
}

func extentObjectKey(hash [32]byte, object uint64) string {
	return fmt.Sprintf("archive/blocks/%x_%020d.bin", hash, object)
}

func extentObjectGeneration(name string) (uint64, bool) {
	base := path.Base(name)
	if !strings.HasSuffix(base, ".bin") {
		return 0, false
	}
	parts := strings.Split(strings.TrimSuffix(base, ".bin"), "_")
	if len(parts) < 1 || len(parts) > 2 {
		return 0, false
	}
	digest, err := hex.DecodeString(parts[0])
	if err != nil || len(digest) != sha256.Size {
		return 0, false
	}
	if len(parts) == 1 {
		return 0, true
	}
	generation, err := strconv.ParseUint(parts[1], 10, 64)
	return generation, err == nil && generation > 0 && parts[1] == fmt.Sprintf("%020d", generation)
}

func (m *Manager) key(value string) string {
	if m.prefix == "" {
		return value
	}
	return m.prefix + "/" + value
}
