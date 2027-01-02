package qlog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
)

// EntryLocation identifies one encoded WAL entry within a segment file.
// Locations are valid until the WAL is compacted or closed.
type EntryLocation struct {
	Segment uint32
	Offset  int64
	Length  int32
}

// Segment is a single WAL segment file.
type Segment struct {
	file                  *os.File
	index                 uint32
	offset                int64
	mu                    sync.Mutex
	allowTornTailReadOnly bool
}

// WAL is the local write-ahead log for QLog entries.
// It stores proposals, receipts, and decisions for fast recovery.
type WAL struct {
	dir                   string
	segments              []*Segment
	current               *Segment
	mu                    sync.RWMutex
	syncMu                sync.Mutex
	compactMu             sync.Mutex
	generation            uint64
	appendSeq             uint64
	syncedSeq             atomic.Uint64
	maxSize               int64
	maxBytes              int64
	totalBytes            int64
	appendBytes           atomic.Int64
	compactionReserved    int64
	compactionPrefixBytes int64
	identity              []byte
	dirty                 bool
	fatal                 error
	readOnly              bool
	deferCleanup          bool
	pendingCleanup        bool
	syncDir               func(string) error
	remove                func(string) error
	writeAt               func(*os.File, []byte, int64) (int, error)
	syncFile              func(*os.File) error
	syncCount             atomic.Uint64
}

var ErrCapacity = errors.New("WAL capacity reached")

// localWALCrashBoundary is a package-private subprocess-test seam. Production
// leaves it nil; callbacks must not be used for WAL behavior or error policy.
var localWALCrashBoundary func(string)

func hitLocalWALCrashBoundary(name string) {
	localtesthooks.Hit("qlog:" + name)
	if localWALCrashBoundary != nil {
		localWALCrashBoundary(name)
	}
}

// CapacitySnapshot is a coherent view of the configured byte ceiling and the
// bytes currently charged to the WAL. Fatal reports an earlier uncertain WAL
// operation; callers must not use the byte values to admit more writes then.
type CapacitySnapshot struct {
	Used  int64
	Limit int64
	Fatal error
	// RewriteReserved is a logical post-compaction allowance, not allocated disk space.
	RewriteReserved int64
}

// Capacity returns the used bytes, configured hard limit, and fatal state
// under the same WAL lock. A zero Limit means no hard limit is configured.
func (w *WAL) Capacity() CapacitySnapshot {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return CapacitySnapshot{Used: w.admissionBytesLocked(), Limit: w.maxBytes, Fatal: w.fatal, RewriteReserved: w.compactionReserved}
}

func (w *WAL) admissionBytesLocked() int64 {
	if w.compactionReserved == 0 {
		return w.totalBytes
	}
	tail := w.totalBytes - w.compactionPrefixBytes
	if tail > int64(^uint64(0)>>1)-w.compactionReserved {
		return int64(^uint64(0) >> 1)
	}
	return max(w.totalBytes, tail+w.compactionReserved)
}

// Bytes returns the current on-disk segment bytes.
func (w *WAL) Bytes() int64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.bytesLocked()
}

// AppendBytes returns the monotonic cumulative bytes appended to this WAL
// handle (initialized to totalBytes on Open and unaffected by compaction).
func (w *WAL) AppendBytes() int64 {
	return w.appendBytes.Load()
}

// AppendSeq returns the latest monotonic append sequence number.
func (w *WAL) AppendSeq() uint64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.appendSeq
}

// SyncedSeq returns the highest monotonic append sequence number known to have
// completed a durable file sync.
func (w *WAL) SyncedSeq() uint64 {
	return w.syncedSeq.Load()
}

func (w *WAL) advanceSyncedSeq(seq uint64) {
	for {
		cur := w.syncedSeq.Load()
		if seq <= cur {
			return
		}
		if w.syncedSeq.CompareAndSwap(cur, seq) {
			return
		}
	}
}

// ReadOnly reports whether this handle was opened for inspection only.
func (w *WAL) ReadOnly() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.readOnly
}

func (w *WAL) bytesLocked() int64 {
	return w.totalBytes
}

// SetMaxBytes rejects future appends before the WAL exceeds max. Existing
// data above the configured ceiling fails startup instead of filling disk.
func (w *WAL) SetMaxBytes(max int64) error {
	if max <= 0 {
		return fmt.Errorf("WAL capacity must be positive")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if used := w.admissionBytesLocked(); used > max {
		return fmt.Errorf("%w: used=%d max=%d", ErrCapacity, used, max)
	}
	w.maxBytes = max
	return nil
}

const defaultSegmentMaxBytes int64 = 64 * 1024 * 1024 // 64MB per segment

var defaultMaxSize atomic.Int64

func init() {
	defaultMaxSize.Store(defaultSegmentMaxBytes)
}

func defaultWALSegmentMaxBytes() int64 {
	if v := defaultMaxSize.Load(); v > 0 {
		return v
	}
	return defaultSegmentMaxBytes
}

// ConfigureDefaultSegmentMaxBytes sets the default per-segment WAL size.
func ConfigureDefaultSegmentMaxBytes(n int64) error {
	if n < 0 || (n > 0 && (n < 64*1024 || n > 4<<30)) {
		return fmt.Errorf("wal_segment_max_bytes %d out of range [64KiB, 4GiB]", n)
	}
	if n > 0 {
		defaultMaxSize.Store(n)
	}
	return nil
}

// Open opens or creates a WAL in the given directory.
func Open(dir string) (*WAL, error) {
	return open(dir, false)
}

// OpenLocalDeferredCleanup opens a mutable Local WAL but retains unreferenced
// generations and temporary files until startup recovery has restored the
// selected base and replayed its suffix. Call FinalizeDeferredCleanup only
// after that recovery succeeds.
func OpenLocalDeferredCleanup(dir string) (*WAL, error) {
	return open(dir, true)
}

func open(dir string, deferCleanup bool) (*WAL, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, fmt.Errorf("create WAL dir: %w", err)
	}
	if err := os.Chmod(dir, 0700); err != nil {
		return nil, fmt.Errorf("secure WAL dir: %w", err)
	}

	w := &WAL{
		dir:          dir,
		maxSize:      defaultWALSegmentMaxBytes(),
		deferCleanup: deferCleanup,
		syncDir:      syncDir,
		remove:       os.Remove,
		writeAt:      (*os.File).WriteAt,
		syncFile:     (*os.File).Sync,
	}

	if err := w.loadSegments(); err != nil {
		w.closeSegments()
		return nil, fmt.Errorf("load segments: %w", err)
	}
	w.appendBytes.Store(w.totalBytes)

	return w, nil
}

// FinalizeDeferredCleanup removes committed-WAL leftovers only after the
// Local caller has successfully completed exact-base restore and suffix replay.
func (w *WAL) FinalizeDeferredCleanup() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.deferCleanup {
		return fmt.Errorf("WAL cleanup was not deferred")
	}
	if !w.pendingCleanup {
		w.deferCleanup = false
		return nil
	}
	refs := make([]manifestRef, len(w.segments))
	for i, seg := range w.segments {
		refs[i] = manifestRef{index: seg.index, length: uint64(seg.offset), active: i == len(w.segments)-1}
		if refs[i].active {
			refs[i].length = 0
		}
	}
	latest := filepath.Join(w.dir, fmt.Sprintf("manifest_%020d.bin", w.generation))
	if err := w.reconcileCommittedFiles(latest, refs); err != nil {
		return err
	}
	w.pendingCleanup = false
	w.deferCleanup = false
	return nil
}

// OpenReadOnly selects and validates the manifest-backed WAL without creating,
// truncating, chmodding, or removing files. Local startup uses it to validate
// an exact recovered root before normal Open is allowed to repair a torn tail.
func OpenReadOnly(dir string) (*WAL, error) {
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, fmt.Errorf("WAL path is not a directory")
	}
	w := &WAL{dir: dir, maxSize: defaultWALSegmentMaxBytes(), readOnly: true}
	if err := w.loadSegmentsReadOnly(); err != nil {
		w.closeSegments()
		return nil, fmt.Errorf("inspect WAL: %w", err)
	}
	w.appendBytes.Store(w.totalBytes)
	return w, nil
}

func (w *WAL) loadSegmentsReadOnly() error {
	manifests, err := filepath.Glob(filepath.Join(w.dir, "manifest_*.bin"))
	if err != nil {
		return err
	}
	if len(manifests) == 0 {
		segments, err := filepath.Glob(filepath.Join(w.dir, "seg_*.log"))
		if err != nil {
			return err
		}
		for _, file := range segments {
			if _, ok := segmentIndex(file); !ok {
				return fmt.Errorf("noncanonical WAL segment name %q", filepath.Base(file))
			}
			info, err := os.Lstat(file)
			if err != nil {
				return err
			}
			if info.Mode()&os.ModeSymlink != 0 || info.Size() != 0 {
				return fmt.Errorf("nonempty WAL has no authoritative manifest")
			}
		}
		return nil
	}
	for _, manifest := range manifests {
		if !isManifestName(manifest) {
			return fmt.Errorf("noncanonical WAL manifest name %q", filepath.Base(manifest))
		}
		info, err := os.Lstat(manifest)
		if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return fmt.Errorf("WAL manifest is not a regular file: %s", filepath.Base(manifest))
		}
	}
	sort.Strings(manifests)
	latest := manifests[len(manifests)-1]
	manifestInfo, err := os.Lstat(latest)
	if err != nil {
		return err
	}
	if !manifestInfo.Mode().IsRegular() {
		return fmt.Errorf("non-regular WAL manifest %q", filepath.Base(latest))
	}
	data, err := os.ReadFile(latest)
	if err != nil {
		return err
	}
	generation, refs, identity, err := decodeManifest(data)
	if err != nil {
		return fmt.Errorf("decode %s: %w", filepath.Base(latest), err)
	}
	var filenameGeneration uint64
	if _, err := fmt.Sscanf(filepath.Base(latest), "manifest_%d.bin", &filenameGeneration); err != nil || filenameGeneration != generation {
		return fmt.Errorf("WAL manifest generation mismatch")
	}
	for i, ref := range refs {
		path := w.segmentPath(ref.index)
		linkInfo, err := os.Lstat(path)
		if err != nil {
			return fmt.Errorf("stat manifest segment %d: %w", ref.index, err)
		}
		if linkInfo.Mode()&os.ModeSymlink != 0 || !linkInfo.Mode().IsRegular() {
			return fmt.Errorf("manifest segment %d is not a regular file", ref.index)
		}
		f, err := os.Open(path)
		if err != nil {
			return fmt.Errorf("open manifest segment %d: %w", ref.index, err)
		}
		info, err := f.Stat()
		if err != nil {
			f.Close()
			return err
		}
		if !ref.active && uint64(info.Size()) != ref.length {
			f.Close()
			return fmt.Errorf("sealed WAL segment %d length=%d, want %d", ref.index, info.Size(), ref.length)
		}
		seg := &Segment{file: f, index: ref.index, offset: info.Size(), allowTornTailReadOnly: w.readOnly && ref.active}
		if _, err := seg.scan(false); err != nil {
			f.Close()
			return fmt.Errorf("scan segment %d: %w", ref.index, err)
		}
		w.segments = append(w.segments, seg)
		w.current = seg
		w.totalBytes += seg.offset
		if i == len(refs)-1 && !ref.active {
			return fmt.Errorf("WAL manifest has no active segment")
		}
	}
	// Validate every discovered segment path even when it is an unreferenced
	// leftover from an interrupted compaction. The selected manifest remains
	// authoritative; mutable Open may clean leftovers only after Node validates
	// the recovered checkpoint roots.
	segmentFiles, err := filepath.Glob(filepath.Join(w.dir, "seg_*.log"))
	if err != nil {
		return err
	}
	for _, file := range segmentFiles {
		if _, ok := segmentIndex(file); !ok {
			return fmt.Errorf("noncanonical WAL segment name %q", filepath.Base(file))
		}
		info, err := os.Lstat(file)
		if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return fmt.Errorf("WAL segment is not a regular file: %s", filepath.Base(file))
		}
	}
	w.generation = generation
	w.identity = identity
	return nil
}

// loadSegments loads existing segments from the directory.
func (w *WAL) loadSegments() error {
	manifests, err := filepath.Glob(filepath.Join(w.dir, "manifest_*.bin"))
	if err != nil {
		return err
	}
	if len(manifests) == 0 {
		if err := w.reconcileManifestlessFiles(); err != nil {
			return err
		}
		return w.createSegment(1)
	}
	for _, manifest := range manifests {
		if !isManifestName(manifest) {
			return fmt.Errorf("noncanonical WAL manifest name %q", filepath.Base(manifest))
		}
	}
	sort.Strings(manifests)
	latest := manifests[len(manifests)-1]
	manifestInfo, err := os.Lstat(latest)
	if err != nil {
		return err
	}
	if !manifestInfo.Mode().IsRegular() {
		return fmt.Errorf("non-regular WAL manifest %q", filepath.Base(latest))
	}
	data, err := os.ReadFile(latest)
	if err != nil {
		return err
	}
	generation, refs, identity, err := decodeManifest(data)
	if err != nil {
		return fmt.Errorf("decode %s: %w", filepath.Base(latest), err)
	}
	var filenameGeneration uint64
	if _, err := fmt.Sscanf(filepath.Base(latest), "manifest_%d.bin", &filenameGeneration); err != nil || filenameGeneration != generation {
		return fmt.Errorf("WAL manifest generation mismatch")
	}
	for i, ref := range refs {
		path := w.segmentPath(ref.index)
		lstatInfo, err := os.Lstat(path)
		if err != nil {
			w.closeSegments()
			return fmt.Errorf("stat manifest segment %d: %w", ref.index, err)
		}
		if !lstatInfo.Mode().IsRegular() {
			w.closeSegments()
			return fmt.Errorf("non-regular WAL segment %d", ref.index)
		}
		f, err := os.OpenFile(path, os.O_RDWR, 0600)
		if err != nil {
			w.closeSegments()
			return fmt.Errorf("open manifest segment %d: %w", ref.index, err)
		}
		if err := f.Chmod(0600); err != nil {
			f.Close()
			w.closeSegments()
			return err
		}

		info, err := f.Stat()
		if err != nil {
			f.Close()
			w.closeSegments()
			return err
		}

		if !ref.active && uint64(info.Size()) != ref.length {
			f.Close()
			w.closeSegments()
			return fmt.Errorf("sealed WAL segment %d length=%d, want %d", ref.index, info.Size(), ref.length)
		}
		seg := &Segment{file: f, index: ref.index, offset: info.Size()}
		if _, err := seg.scan(i == len(refs)-1); err != nil {
			f.Close()
			w.closeSegments()
			return fmt.Errorf("scan segment %d: %w", ref.index, err)
		}
		w.segments = append(w.segments, seg)
		w.current = seg
		w.totalBytes += seg.offset
	}

	w.generation = generation
	w.identity = identity
	if w.deferCleanup {
		w.pendingCleanup = true
	} else if err := w.reconcileCommittedFiles(latest, refs); err != nil {
		log.Printf("WAL startup cleanup deferred: %v", err)
	}
	return nil
}

func (w *WAL) reconcileManifestlessFiles() error {
	segments, err := filepath.Glob(filepath.Join(w.dir, "seg_*.log"))
	if err != nil {
		return err
	}
	canonical := make([]string, 0, len(segments))
	for _, file := range segments {
		if _, ok := segmentIndex(file); ok {
			canonical = append(canonical, file)
		}
	}
	changed := false
	for _, file := range canonical {
		index, _ := segmentIndex(file)
		info, err := os.Stat(file)
		if err != nil {
			return err
		}
		if index != 1 || info.Size() != 0 || len(canonical) != 1 {
			return fmt.Errorf("unsupported WAL layout without manifest")
		}
		if err := w.remove(file); err != nil {
			return err
		}
		changed = true
	}
	cleaned, err := w.removeInternalTemps()
	if err != nil {
		return err
	}
	if changed || cleaned {
		return w.syncDir(w.dir)
	}
	return nil
}

func (w *WAL) reconcileCommittedFiles(latest string, refs []manifestRef) error {
	referenced := make(map[uint32]struct{}, len(refs))
	for _, ref := range refs {
		referenced[ref.index] = struct{}{}
	}
	changed := false
	segments, err := filepath.Glob(filepath.Join(w.dir, "seg_*.log"))
	if err != nil {
		return err
	}
	for _, file := range segments {
		index, ok := segmentIndex(file)
		if !ok {
			continue
		}
		if _, ok := referenced[index]; ok {
			continue
		}
		if err := w.remove(file); err != nil && !os.IsNotExist(err) {
			return err
		}
		changed = true
	}
	cleaned, err := w.removeInternalTemps()
	if err != nil {
		return err
	}
	changed = changed || cleaned
	manifests, err := filepath.Glob(filepath.Join(w.dir, "manifest_*.bin"))
	if err != nil {
		return err
	}
	for _, manifest := range manifests {
		if manifest == latest || !isManifestName(manifest) {
			continue
		}
		if err := w.remove(manifest); err != nil && !os.IsNotExist(err) {
			return err
		}
		changed = true
	}
	if changed {
		return w.syncDir(w.dir)
	}
	return nil
}

func (w *WAL) removeInternalTemps() (bool, error) {
	changed := false
	for _, pattern := range []string{".rhiza-segment-*", ".rhiza-compact-*"} {
		files, err := filepath.Glob(filepath.Join(w.dir, pattern))
		if err != nil {
			return false, err
		}
		for _, file := range files {
			if err := w.remove(file); err != nil && !os.IsNotExist(err) {
				return false, err
			}
			changed = true
		}
	}
	return changed, nil
}

func segmentIndex(file string) (uint32, bool) {
	var index uint32
	base := filepath.Base(file)
	if _, err := fmt.Sscanf(base, "seg_%d.log", &index); err != nil || base != fmt.Sprintf("seg_%03d.log", index) {
		return 0, false
	}
	return index, true
}

func isManifestName(file string) bool {
	var generation uint64
	base := filepath.Base(file)
	_, err := fmt.Sscanf(base, "manifest_%d.bin", &generation)
	return err == nil && base == fmt.Sprintf("manifest_%020d.bin", generation)
}

func (w *WAL) closeSegments() {
	for _, seg := range w.segments {
		_ = seg.file.Close()
	}
	w.segments = nil
	w.current = nil
}

// createSegment creates a new segment file.
func (w *WAL) createSegment(index uint32) error {
	if w.current != nil {
		w.current.mu.Lock()
		err := w.current.file.Sync()
		w.current.mu.Unlock()
		if err != nil {
			return err
		}
		w.dirty = false
		w.advanceSyncedSeq(w.appendSeq)
	}
	path := filepath.Join(w.dir, fmt.Sprintf("seg_%03d.log", index))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if errors.Is(err, os.ErrExist) && !w.hasSegment(index) {
		if removeErr := w.remove(path); removeErr != nil && !os.IsNotExist(removeErr) {
			return removeErr
		}
		if syncErr := w.syncDir(w.dir); syncErr != nil {
			return syncErr
		}
		f, err = os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	}
	if err != nil {
		return err
	}
	if err := w.syncDir(w.dir); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return fmt.Errorf("sync WAL directory after creating segment %d: %w", index, err)
	}

	seg := &Segment{
		file:  f,
		index: index,
	}
	w.segments = append(w.segments, seg)
	w.current = seg
	previousGeneration := w.generation
	if err := w.publishManifestLocked(w.segments); err != nil {
		if w.generation != previousGeneration {
			return err
		}
		w.segments = w.segments[:len(w.segments)-1]
		if len(w.segments) == 0 {
			w.current = nil
		} else {
			w.current = w.segments[len(w.segments)-1]
		}
		_ = f.Close()
		_ = os.Remove(path)
		return err
	}
	return nil
}

func (w *WAL) hasSegment(index uint32) bool {
	for _, segment := range w.segments {
		if segment.index == index {
			return true
		}
	}
	return false
}

func (w *WAL) segmentPath(index uint32) string {
	return filepath.Join(w.dir, fmt.Sprintf("seg_%03d.log", index))
}

func (w *WAL) publishManifestLocked(segments []*Segment) error {
	refs := make([]manifestRef, len(segments))
	for i, seg := range segments {
		refs[i] = manifestRef{index: seg.index, length: uint64(seg.offset), active: i == len(segments)-1}
		if refs[i].active {
			refs[i].length = 0
		}
	}
	generation := w.generation + 1
	data, err := encodeManifest(generation, refs, w.identity)
	if err != nil {
		return err
	}
	target := filepath.Join(w.dir, fmt.Sprintf("manifest_%020d.bin", generation))
	published, err := writeFileAtomicallyWith(target, data, w.writeAt, w.syncFile, w.syncDir)
	if published {
		w.generation = generation
	}
	if err != nil {
		if published {
			w.fatal = fmt.Errorf("WAL manifest durability is uncertain: %w", err)
		}
		return fmt.Errorf("publish WAL manifest: %w", err)
	}
	if cleanupErr := w.cleanupOldManifests(target); cleanupErr != nil {
		log.Printf("WAL manifest cleanup deferred until reopen: %v", cleanupErr)
	}
	return nil
}

// Identity returns the durable identity bound to this WAL. A legacy WAL has
// no identity until BindIdentity is explicitly called during offline enrollment.
func (w *WAL) Identity() ([]byte, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if len(w.identity) == 0 {
		return nil, false
	}
	return append([]byte(nil), w.identity...), true
}

// BindIdentity durably adds an immutable identity to a legacy WAL. It never
// replaces an existing identity and publishes a new manifest referencing the
// same segments, so compaction retains the binding.
func (w *WAL) BindIdentity(identity []byte) error {
	if len(identity) == 0 || len(identity) > maxIdentitySize {
		return fmt.Errorf("invalid WAL identity")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.readOnly {
		return fmt.Errorf("WAL inspection is read-only")
	}
	if w.fatal != nil {
		return w.fatal
	}
	if len(w.identity) != 0 {
		if bytes.Equal(w.identity, identity) {
			return nil
		}
		return fmt.Errorf("WAL identity is already bound")
	}
	previousGeneration := w.generation
	w.identity = append([]byte(nil), identity...)
	if err := w.publishManifestLocked(w.segments); err != nil {
		if w.generation == previousGeneration {
			w.identity = nil
		}
		return err
	}
	return nil
}

func (w *WAL) cleanupOldManifests(current string) error {
	changed := false
	manifests, err := filepath.Glob(filepath.Join(w.dir, "manifest_*.bin"))
	if err != nil {
		return err
	}
	for _, manifest := range manifests {
		if manifest == current || !isManifestName(manifest) {
			continue
		}
		if err := w.remove(manifest); err != nil && !os.IsNotExist(err) {
			return err
		}
		changed = true
	}
	if changed {
		return w.syncDir(w.dir)
	}
	return nil
}

// Append appends an entry to the WAL.
func (w *WAL) Append(entry Entry) error {
	_, err := w.AppendAt(entry)
	return err
}

// AppendAt appends an entry to the WAL and returns its physical location.
func (w *WAL) AppendAt(entry Entry) (EntryLocation, error) {
	totalLen := entryHeaderSize + len(entry.Payload)
	if int64(totalLen) > 1<<31-1 {
		return EntryLocation{}, fmt.Errorf("WAL entry length %d exceeds EntryLocation range", totalLen)
	}
	var data []byte
	var bp *[]byte
	if totalLen <= maxPooledEntryCap {
		bp = entryEncodePool.Get().(*[]byte)
		data = entry.EncodeInto((*bp)[:0])
		*bp = data[:0]
	} else {
		data = entry.EncodeInto(nil)
	}
	loc, _, err := w.appendPreencodedAtWithSeq(data)
	if bp != nil && cap(*bp) <= maxPooledEntryCap {
		entryEncodePool.Put(bp)
	}
	return loc, err
}

// AppendPreencodedAt appends an already-encoded entry slice to the WAL and
// returns its physical location.
func (w *WAL) AppendPreencodedAt(data []byte) (EntryLocation, error) {
	loc, _, err := w.appendPreencodedAtWithSeq(data)
	return loc, err
}

// AppendPreencodedAtWithSeq appends an already-encoded entry slice to the WAL
// and returns its physical location along with the monotonic append sequence.
func (w *WAL) AppendPreencodedAtWithSeq(data []byte) (EntryLocation, uint64, error) {
	return w.appendPreencodedAtWithSeq(data)
}

func (w *WAL) appendPreencodedAtWithSeq(data []byte) (EntryLocation, uint64, error) {
	if len(data) < entryHeaderSize {
		return EntryLocation{}, 0, fmt.Errorf("invalid preencoded WAL entry length %d", len(data))
	}
	if int64(len(data)) > 1<<31-1 {
		return EntryLocation{}, 0, fmt.Errorf("WAL entry length %d exceeds EntryLocation range", len(data))
	}
	payloadLen, ok := entryPayloadLength(binary.LittleEndian.Uint32(data[41:45]))
	if !ok || int64(entryHeaderSize)+int64(payloadLen) != int64(len(data)) {
		return EntryLocation{}, 0, fmt.Errorf("invalid preencoded WAL entry header")
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.readOnly {
		return EntryLocation{}, 0, fmt.Errorf("WAL inspection is read-only")
	}
	if w.fatal != nil {
		return EntryLocation{}, 0, w.fatal
	}
	if w.maxBytes > 0 && int64(len(data)) > w.maxBytes-w.admissionBytesLocked() {
		return EntryLocation{}, 0, fmt.Errorf("%w: used=%d append=%d max=%d", ErrCapacity, w.admissionBytesLocked(), len(data), w.maxBytes)
	}

	// Roll over if needed
	if w.current != nil && w.current.offset+int64(len(data)) > w.maxSize {
		if err := w.createSegment(w.current.index + 1); err != nil {
			return EntryLocation{}, 0, err
		}
	}

	if w.current == nil {
		if err := w.createSegment(1); err != nil {
			return EntryLocation{}, 0, err
		}
	}

	w.current.mu.Lock()
	defer w.current.mu.Unlock()

	offset := w.current.offset
	n, err := w.writeAt(w.current.file, data, offset)
	if err != nil || n != len(data) {
		if err == nil {
			err = io.ErrShortWrite
		}
		// The physical tail is uncertain, even when a full count accompanies an
		// error. Only reopening may validate it; a shorter retry must not overwrite it.
		w.fatal = fmt.Errorf("WAL append at %d is uncertain: %w", w.current.offset, err)
		return EntryLocation{}, 0, w.fatal
	}
	w.current.offset += int64(n)
	w.totalBytes += int64(n)
	w.appendBytes.Add(int64(n))
	w.appendSeq++
	seq := w.appendSeq
	w.dirty = true

	return EntryLocation{
		Segment: w.current.index,
		Offset:  offset,
		Length:  int32(len(data)),
	}, seq, nil
}

// Sync flushes the current segment. Older segments are immutable and synced
// before rollover. file.Sync() runs outside w.mu so concurrent pwrite appends
// (and Core.mu callers) are not stalled behind fsync(2).
func (w *WAL) Sync() error {
	w.syncMu.Lock()
	defer w.syncMu.Unlock()

	w.mu.Lock()
	if w.readOnly {
		w.mu.Unlock()
		return nil
	}
	if w.fatal != nil {
		err := w.fatal
		w.mu.Unlock()
		return err
	}
	if w.current == nil || !w.dirty {
		seq := w.appendSeq
		w.mu.Unlock()
		w.advanceSyncedSeq(seq)
		return nil
	}
	seg := w.current
	file := seg.file
	seq := w.appendSeq
	syncFn := w.syncFile
	if syncFn == nil {
		syncFn = (*os.File).Sync
	}
	w.mu.Unlock()

	if err := syncFn(file); err != nil {
		return err
	}
	w.syncCount.Add(1)
	w.advanceSyncedSeq(seq)

	w.mu.Lock()
	if w.current == seg && w.appendSeq == seq {
		w.dirty = false
	}
	w.mu.Unlock()
	return nil
}

// SyncCount reports successful file-sync operations for measurement and tests.
func (w *WAL) SyncCount() uint64 { return w.syncCount.Load() }

// Read reads all entries from all segments.
func (w *WAL) Read() ([]Entry, error) {
	var entries []Entry
	err := w.Scan(func(entry Entry) error {
		entries = append(entries, entry)
		return nil
	})
	return entries, err
}

// Scan streams validated entries in segment order without retaining the WAL
// tail in a second aggregate slice.
func (w *WAL) Scan(visit func(Entry) error) error {
	if visit == nil {
		return fmt.Errorf("WAL scan callback is required")
	}
	return w.ScanWithLocation(func(entry Entry, _ EntryLocation) error {
		return visit(entry)
	})
}

// ScanWithLocation streams validated entries together with each entry's physical
// WAL location in segment order.
func (w *WAL) ScanWithLocation(visit func(Entry, EntryLocation) error) error {
	if visit == nil {
		return fmt.Errorf("WAL scan callback is required")
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	for _, seg := range w.segments {
		seg.mu.Lock()
		err := seg.scanEntriesWithLocation(false, visit)
		seg.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// ReadEntryAt reads and CRC-verifies a single entry from its recorded WAL location.
func (w *WAL) ReadEntryAt(loc EntryLocation) (Entry, error) {
	if loc.Segment == 0 || loc.Offset < 0 || loc.Length <= 0 {
		return Entry{}, fmt.Errorf("invalid WAL entry location %+v", loc)
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	idx := sort.Search(len(w.segments), func(i int) bool {
		return w.segments[i].index >= loc.Segment
	})
	if idx >= len(w.segments) || w.segments[idx].index != loc.Segment {
		return Entry{}, fmt.Errorf("WAL segment %d not found", loc.Segment)
	}
	seg := w.segments[idx]
	seg.mu.Lock()
	defer seg.mu.Unlock()
	end := loc.Offset + int64(loc.Length)
	if end < loc.Offset || end > seg.offset {
		return Entry{}, fmt.Errorf("WAL location %+v exceeds segment %d offset %d", loc, loc.Segment, seg.offset)
	}
	buf := make([]byte, int(loc.Length))
	if _, err := seg.file.ReadAt(buf, loc.Offset); err != nil {
		return Entry{}, err
	}
	entry, n, err := DecodeEntry(buf)
	if err != nil {
		return Entry{}, err
	}
	if n != len(buf) {
		return Entry{}, fmt.Errorf("WAL entry at %+v decoded %d bytes, want %d", loc, n, len(buf))
	}
	return entry, nil
}

// EstimateCompactedBytes returns the exact encoded size for the base,
// retained proposal values, and nonproposal entries above the base selected
// by Compaction.Build. Local callers serialize all WAL mutation around this
// read-only preflight and the subsequent compaction.
func (w *WAL) EstimateCompactedBytes(base Entry, retainedValues map[[32]byte][]byte) (uint64, error) {
	if base.Type != EntryCheckpoint || base.Slot == 0 {
		return 0, fmt.Errorf("invalid WAL compaction base")
	}
	for hash, value := range retainedValues {
		if len(value) == 0 || sha256.Sum256(value) != hash {
			return 0, fmt.Errorf("invalid retained WAL proposal")
		}
	}
	w.mu.RLock()
	prefix := append([]*Segment(nil), w.segments...)
	w.mu.RUnlock()
	var size uint64
	err := visitCompactedEntries(base, retainedValues, prefix, func(entry Entry) error {
		encoded := uint64(entryHeaderSize) + uint64(len(entry.Payload))
		if size > ^uint64(0)-encoded {
			return fmt.Errorf("compacted WAL size overflow")
		}
		size += encoded
		return nil
	})
	return size, err
}

func visitCompactedEntries(base Entry, retainedValues map[[32]byte][]byte, prefix []*Segment, visit func(Entry) error) error {
	if err := visit(base); err != nil {
		return err
	}
	hashes := make([][32]byte, 0, len(retainedValues))
	for hash := range retainedValues {
		hashes = append(hashes, hash)
	}
	sort.Slice(hashes, func(i, j int) bool { return bytes.Compare(hashes[i][:], hashes[j][:]) < 0 })
	for _, hash := range hashes {
		if err := visit(Entry{Hash: hash, Type: EntryProposal, Payload: retainedValues[hash]}); err != nil {
			return err
		}
	}
	for _, seg := range prefix {
		seg.mu.Lock()
		err := seg.scanEntries(false, func(entry Entry) error {
			if entry.Type == EntryProposal || entry.Slot <= base.Slot {
				return nil
			}
			return visit(entry)
		})
		seg.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// scan validates every entry. Only the active segment may repair a torn final
// write; immutable older segments fail closed on any truncation or corruption.
func (s *Segment) scan(repairTail bool) ([]Entry, error) {
	var entries []Entry
	err := s.scanEntries(repairTail, func(entry Entry) error {
		entries = append(entries, entry)
		return nil
	})
	return entries, err
}

func (s *Segment) scanEntries(repairTail bool, visit func(Entry) error) error {
	return s.scanEntriesWithLocation(repairTail, func(entry Entry, _ EntryLocation) error {
		return visit(entry)
	})
}

func (s *Segment) scanEntriesWithLocation(repairTail bool, visit func(Entry, EntryLocation) error) error {
	info, err := s.file.Stat()
	if err != nil {
		return err
	}
	size := info.Size()
	var offset int64
	buf := make([]byte, entryHeaderSize)

	for offset < size {
		header := buf[:entryHeaderSize]
		remaining := size - offset
		if remaining < int64(len(header)) {
			if s.allowTornTailReadOnly {
				s.offset = offset
				return nil
			}
			header = header[:int(remaining)]
		}
		if _, err := s.file.ReadAt(header, offset); err != nil {
			return err
		}
		payloadLen, _, err := decodeEntryHeader(header)
		if err != nil {
			if s.allowTornTailReadOnly && errors.Is(err, io.ErrUnexpectedEOF) {
				s.offset = offset
				return nil
			}
			if repairTail && errors.Is(err, io.ErrUnexpectedEOF) {
				return s.repairTail(offset, s.file.Truncate, s.file.Sync)
			}
			return err
		}
		totalLen := int64(entryHeaderSize) + int64(payloadLen)
		if totalLen > remaining {
			if s.allowTornTailReadOnly {
				s.offset = offset
				return nil
			}
			if repairTail {
				return s.repairTail(offset, s.file.Truncate, s.file.Sync)
			}
			return io.ErrUnexpectedEOF
		}

		if int64(cap(buf)) < totalLen {
			next := make([]byte, int(totalLen))
			copy(next, header)
			buf = next
		} else {
			buf = buf[:totalLen]
		}
		if payloadLen > 0 {
			if _, err := s.file.ReadAt(buf[len(header):], offset+int64(len(header))); err != nil {
				return err
			}
		}
		entry, _, err := DecodeEntry(buf)
		if err != nil {
			return err
		}
		if err := visit(entry, EntryLocation{Segment: s.index, Offset: offset, Length: int32(totalLen)}); err != nil {
			return err
		}
		offset += totalLen
	}
	s.offset = offset
	return nil
}

// RestoreSegment atomically installs an exact WAL segment downloaded from
// object storage. Existing non-empty segments must match byte-for-byte.
func (w *WAL) RestoreSegment(index uint32, data []byte) error {
	if len(data) == 0 {
		return fmt.Errorf("empty segment %d", index)
	}
	if err := validateSegmentBytes(data); err != nil {
		return fmt.Errorf("invalid segment %d: %w", index, err)
	}

	w.syncMu.Lock()
	defer w.syncMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.compactionReserved != 0 {
		return fmt.Errorf("cannot restore a segment during reserved WAL compaction")
	}
	if w.fatal != nil {
		return w.fatal
	}
	for _, seg := range w.segments {
		if seg.index != index {
			continue
		}
		seg.mu.Lock()
		existing := make([]byte, seg.offset)
		_, err := seg.file.ReadAt(existing, 0)
		if err == io.EOF && len(existing) == 0 {
			err = nil
		}
		seg.mu.Unlock()
		if err != nil {
			return err
		}
		if bytes.Equal(existing, data) {
			return nil
		}
		if seg != w.current {
			return fmt.Errorf("sealed segment %d conflicts with local WAL", index)
		}
		if len(existing) != 0 && !bytes.HasPrefix(data, existing) {
			return fmt.Errorf("segment %d conflicts with local WAL", index)
		}
		if w.maxBytes > 0 && int64(len(data)-len(existing)) > w.maxBytes-w.bytesLocked() {
			return fmt.Errorf("%w: restore segment %d", ErrCapacity, index)
		}
		return w.replaceEmptySegment(seg, data)
	}

	if w.current != nil && index <= w.current.index {
		return fmt.Errorf("restored segment %d is not after active segment %d", index, w.current.index)
	}
	if w.maxBytes > 0 && int64(len(data)) > w.maxBytes-w.bytesLocked() {
		return fmt.Errorf("%w: restore segment %d", ErrCapacity, index)
	}
	path := filepath.Join(w.dir, fmt.Sprintf("seg_%03d.log", index))
	published, err := writeSegmentAtomically(path, data)
	if err != nil {
		if published {
			w.fatal = fmt.Errorf("WAL segment durability is uncertain: %w", err)
		}
		return err
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	seg := &Segment{file: f, index: index, offset: int64(len(data))}
	w.segments = append(w.segments, seg)
	w.totalBytes += int64(len(data))
	w.appendBytes.Add(int64(len(data)))
	w.current = seg
	previousGeneration := w.generation
	if err := w.publishManifestLocked(w.segments); err != nil {
		if w.generation != previousGeneration {
			return err
		}
		w.segments = w.segments[:len(w.segments)-1]
		w.current = w.segments[len(w.segments)-1]
		w.totalBytes -= int64(len(data))
		w.appendBytes.Add(-int64(len(data)))
		_ = f.Close()
		_ = os.Remove(path)
		return err
	}
	return nil
}

func (w *WAL) replaceEmptySegment(seg *Segment, data []byte) error {
	seg.mu.Lock()
	defer seg.mu.Unlock()
	path := filepath.Join(w.dir, fmt.Sprintf("seg_%03d.log", seg.index))
	published, err := writeSegmentAtomically(path, data)
	if err != nil {
		if published {
			w.fatal = fmt.Errorf("WAL segment durability is uncertain: %w", err)
		}
		return err
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	if err := seg.file.Close(); err != nil {
		f.Close()
		return err
	}
	delta := int64(len(data)) - seg.offset
	w.totalBytes += delta
	if delta > 0 {
		w.appendBytes.Add(delta)
	}
	seg.file = f
	seg.offset = int64(len(data))
	return nil
}

func writeSegmentAtomically(path string, data []byte) (bool, error) {
	return writeFileAtomically(path, data, syncDir)
}

func writeFileAtomically(path string, data []byte, syncDirectory func(string) error) (bool, error) {
	return writeFileAtomicallyWith(path, data, (*os.File).WriteAt, (*os.File).Sync, syncDirectory)
}

func writeFileAtomicallyWith(path string, data []byte, writeAt func(*os.File, []byte, int64) (int, error), syncFile func(*os.File) error, syncDirectory func(string) error) (bool, error) {
	f, err := os.CreateTemp(filepath.Dir(path), ".rhiza-segment-*")
	if err != nil {
		return false, err
	}
	temp := f.Name()
	defer os.Remove(temp)
	if err = f.Chmod(0600); err == nil {
		var n int
		n, err = writeAt(f, data, 0)
		if err == nil && n != len(data) {
			err = io.ErrShortWrite
		}
	}
	if err == nil {
		err = syncFile(f)
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return false, err
	}
	if err := os.Rename(temp, path); err != nil {
		return false, err
	}
	return true, syncDirectory(filepath.Dir(path))
}

func validateSegmentBytes(data []byte) error {
	for offset := 0; offset < len(data); {
		_, used, err := DecodeEntry(data[offset:])
		if err != nil {
			return err
		}
		offset += used
	}
	return nil
}

// Compaction is a fenced WAL rewrite. Entries appended after BeginCompaction
// stay in independent tail segments and are never copied by the rewrite.
type Compaction struct {
	wal            *WAL
	base           Entry
	retainedValues map[[32]byte][]byte
	prefix         []*Segment
	tailIndex      uint32
	targetIndex    uint32
	targetPath     string
	maxBytes       int64
	reservedBytes  int64
	cleanupFailed  bool
	offset         int64
	built          bool
	done           bool
}

// BeginCompaction seals the current prefix and switches appends to a durable
// tail generation. The caller may release higher-level locks after it returns.
func (w *WAL) BeginCompaction(base Entry, retainedValues map[[32]byte][]byte) (*Compaction, error) {
	return w.beginCompaction(base, retainedValues, 0)
}

// BeginCompactionReserved protects the post-compaction logical WAL limit while
// allowing concurrent appends. It does not reserve physical disk space.
func (w *WAL) BeginCompactionReserved(base Entry, retainedValues map[[32]byte][]byte, reserved uint64) (*Compaction, error) {
	if reserved == 0 || reserved > uint64(^uint64(0)>>1) {
		return nil, fmt.Errorf("invalid WAL compaction reservation")
	}
	return w.beginCompaction(base, retainedValues, int64(reserved))
}

func (w *WAL) beginCompaction(base Entry, retainedValues map[[32]byte][]byte, reserved int64) (*Compaction, error) {
	if base.Type != EntryCheckpoint || base.Slot == 0 {
		return nil, fmt.Errorf("invalid WAL compaction base")
	}
	retained := make(map[[32]byte][]byte, len(retainedValues))
	for hash, value := range retainedValues {
		if len(value) == 0 || sha256.Sum256(value) != hash {
			return nil, fmt.Errorf("invalid retained WAL proposal")
		}
		retained[hash] = append([]byte(nil), value...)
	}
	w.compactMu.Lock()
	w.mu.Lock()
	if w.readOnly {
		w.mu.Unlock()
		w.compactMu.Unlock()
		return nil, fmt.Errorf("WAL inspection is read-only")
	}
	if w.fatal != nil {
		err := w.fatal
		w.mu.Unlock()
		w.compactMu.Unlock()
		return nil, err
	}
	if w.current == nil {
		w.mu.Unlock()
		w.compactMu.Unlock()
		return nil, fmt.Errorf("WAL has no active segment")
	}
	if w.maxBytes > 0 && reserved > w.maxBytes {
		w.mu.Unlock()
		w.compactMu.Unlock()
		return nil, fmt.Errorf("%w: reserved compacted WAL exceeds limit", ErrCapacity)
	}
	if w.current.index > ^uint32(0)-2 {
		w.mu.Unlock()
		w.compactMu.Unlock()
		return nil, fmt.Errorf("WAL segment index exhausted")
	}
	prefix := append([]*Segment(nil), w.segments...)
	prefixBytes := w.totalBytes
	targetIndex := w.current.index + 1
	tailIndex := targetIndex + 1
	if err := w.createSegment(tailIndex); err != nil {
		w.mu.Unlock()
		w.compactMu.Unlock()
		return nil, err
	}
	w.compactionReserved = reserved
	w.compactionPrefixBytes = prefixBytes
	maxBytes := w.maxBytes
	w.mu.Unlock()
	return &Compaction{wal: w, base: base, retainedValues: retained, prefix: prefix, tailIndex: tailIndex, targetIndex: targetIndex, targetPath: w.segmentPath(targetIndex), maxBytes: maxBytes, reservedBytes: reserved}, nil
}

// Build writes and syncs the compacted prefix without blocking appends.
func (c *Compaction) Build() (resultErr error) {
	if c == nil || c.done || c.built {
		return fmt.Errorf("invalid WAL compaction state")
	}
	w := c.wal
	temp, err := os.CreateTemp(w.dir, ".rhiza-compact-*")
	if err != nil {
		return err
	}
	tempPath := temp.Name()
	defer func() {
		if c.reservedBytes == 0 {
			_ = os.Remove(tempPath)
			return
		}
		if err := c.removeReservedFile(tempPath); err != nil {
			resultErr = errors.Join(resultErr, err)
		}
	}()
	offset := int64(0)
	var scratch []byte
	writeEntry := func(entry Entry) error {
		scratch = entry.EncodeInto(scratch[:0])
		data := scratch
		if c.reservedBytes > 0 && int64(len(data)) > c.reservedBytes-offset {
			return fmt.Errorf("%w: compacted WAL exceeds reserved bytes", ErrCapacity)
		}
		if c.maxBytes > 0 && offset+int64(len(data)) > c.maxBytes {
			return fmt.Errorf("%w: compacted WAL requires more than %d bytes", ErrCapacity, c.maxBytes)
		}
		n, writeErr := w.writeAt(temp, data, offset)
		if writeErr != nil {
			return writeErr
		}
		if n != len(data) {
			return io.ErrShortWrite
		}
		offset += int64(n)
		return nil
	}
	if err := visitCompactedEntries(c.base, c.retainedValues, c.prefix, writeEntry); err != nil {
		temp.Close()
		return err
	}
	if err := w.syncFile(temp); err != nil {
		temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempPath, c.targetPath); err != nil {
		return err
	}
	if err := w.syncDir(w.dir); err != nil {
		return err
	}
	hitLocalWALCrashBoundary("after-compaction-build-synced-before-manifest")
	c.offset = offset
	c.built = true
	return nil
}

// Commit atomically switches the manifest from the old prefix to the built
// prefix plus every post-fence tail segment.
func (c *Compaction) Commit() error {
	if c == nil || c.done || !c.built {
		return fmt.Errorf("invalid WAL compaction state")
	}
	w := c.wal
	file, err := os.OpenFile(c.targetPath, os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	compacted := &Segment{file: file, index: c.targetIndex, offset: c.offset}
	w.mu.Lock()
	if w.fatal != nil {
		err := w.fatal
		w.mu.Unlock()
		file.Close()
		return err
	}
	if w.current == nil {
		w.mu.Unlock()
		file.Close()
		return fmt.Errorf("WAL has no active segment")
	}
	w.current.mu.Lock()
	if err := w.syncFile(w.current.file); err != nil {
		w.current.mu.Unlock()
		w.mu.Unlock()
		file.Close()
		return err
	}
	w.current.mu.Unlock()
	w.dirty = false
	tail := make([]*Segment, 0, len(w.segments))
	for _, seg := range w.segments {
		if seg.index >= c.tailIndex {
			tail = append(tail, seg)
		}
	}
	if len(tail) == 0 || tail[len(tail)-1] != w.current {
		w.mu.Unlock()
		file.Close()
		return fmt.Errorf("WAL compaction tail changed")
	}
	next := append([]*Segment{compacted}, tail...)
	var nextBytes int64
	for _, seg := range next {
		nextBytes += seg.offset
	}
	if w.maxBytes > 0 && nextBytes > w.maxBytes {
		w.mu.Unlock()
		file.Close()
		return fmt.Errorf("%w: compacted WAL requires %d bytes", ErrCapacity, nextBytes)
	}
	previousGeneration := w.generation
	publishErr := w.publishManifestLocked(next)
	if publishErr != nil && w.generation == previousGeneration {
		w.mu.Unlock()
		file.Close()
		return publishErr
	}
	old := c.prefix
	w.segments = next
	w.current = next[len(next)-1]
	w.totalBytes = nextBytes
	w.compactionReserved = 0
	w.compactionPrefixBytes = 0
	w.dirty = false
	if w.deferCleanup {
		w.pendingCleanup = true
	}
	w.mu.Unlock()
	c.done = true
	defer w.compactMu.Unlock()
	hitLocalWALCrashBoundary("after-manifest-switch-before-old-cleanup")
	w.syncMu.Lock()
	for _, seg := range old {
		seg.mu.Lock()
		_ = seg.file.Close()
		seg.mu.Unlock()
	}
	w.syncMu.Unlock()
	if publishErr != nil {
		return publishErr
	}
	if w.deferCleanup {
		// Startup may compact while it is resuming an exact Local base. Keep
		// the old generation until Node has replayed the WAL suffix and invokes
		// FinalizeDeferredCleanup against the then-current manifest.
		return nil
	}
	var cleanupErr error
	for _, seg := range old {
		if err := w.remove(w.segmentPath(seg.index)); err != nil && !os.IsNotExist(err) {
			cleanupErr = errors.Join(cleanupErr, err)
		}
	}
	cleanupErr = errors.Join(cleanupErr, w.syncDir(w.dir))
	if cleanupErr != nil {
		cleanupErr = fmt.Errorf("committed WAL compaction cleanup requires reopen: %w", cleanupErr)
		w.mu.Lock()
		w.fatal = errors.Join(w.fatal, cleanupErr)
		w.mu.Unlock()
	}
	return cleanupErr
}

// Abort discards an uncommitted compacted prefix. The fenced tail remains the
// active WAL generation and contains every concurrent append.
func (c *Compaction) Abort() {
	if c == nil || c.done {
		return
	}
	c.done = true
	if c.reservedBytes == 0 {
		_ = os.Remove(c.targetPath)
	} else {
		_ = c.removeReservedFile(c.targetPath)
	}
	c.wal.mu.Lock()
	if !c.cleanupFailed {
		c.wal.compactionReserved = 0
		c.wal.compactionPrefixBytes = 0
	}
	c.wal.mu.Unlock()
	c.wal.compactMu.Unlock()
}

func (c *Compaction) removeReservedFile(path string) error {
	err := c.wal.remove(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err == nil {
		err = c.wal.syncDir(c.wal.dir)
	}
	if err == nil {
		return nil
	}
	c.cleanupFailed = true
	wrapped := fmt.Errorf("reserved WAL compaction cleanup requires reopen: %w", err)
	c.wal.mu.Lock()
	c.wal.fatal = errors.Join(c.wal.fatal, wrapped)
	c.wal.mu.Unlock()
	return wrapped
}

// Compact preserves the simple API for restore paths.
func (w *WAL) Compact(base Entry, retainedValues map[[32]byte][]byte) error {
	compaction, err := w.BeginCompaction(base, retainedValues)
	if err != nil {
		return err
	}
	defer compaction.Abort()
	if err := compaction.Build(); err != nil {
		return err
	}
	return compaction.Commit()
}

func syncDir(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer file.Close()
	return file.Sync()
}

// Close closes all segment files.
func (w *WAL) Close() error {
	w.syncMu.Lock()
	defer w.syncMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()

	var err error
	for _, seg := range w.segments {
		seg.mu.Lock()
		if !w.readOnly {
			err = errors.Join(err, seg.file.Sync())
		}
		err = errors.Join(err, seg.file.Close())
		seg.mu.Unlock()
	}
	return err
}

// repairTail is only called for a physically incomplete current-format suffix.
func (s *Segment) repairTail(offset int64, truncate func(int64) error, syncFile func() error) error {
	if err := truncate(offset); err != nil {
		return err
	}
	if err := syncFile(); err != nil {
		return err
	}
	s.offset = offset
	return nil
}
