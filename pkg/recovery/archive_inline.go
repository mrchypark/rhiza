package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/thanos-io/objstore"
)

// Only returned before any write. A typed conflict or ambiguous write must
// follow the ordinary publication path, never this preparation fallback.
var errInlineNeedsLoad = errors.New("inline publication needs a live head")

// A detached reader can retain the external prefix, but must not hold a
// slice covering the inline slot that a later append can replace under mu.
func (m *Manager) splitRefsLocked() ([]Extent, Extent) {
	refs := m.extents
	if n := len(refs); n != 0 && len(refs[n-1].inline) != 0 {
		return refs[: n-1 : n-1], refs[n-1]
	}
	return slices.Clip(refs), Extent{}
}

func checkInlineAdmission(ctx context.Context, head archiveHead) error {
	if !head.InlineFormat {
		return nil
	}
	lock := head.Maintenance
	live := lock != nil && lock.LeaseUntilMS > time.Now().UnixMilli()
	lease, held := ctx.Value(publicationLeaseContextKey{}).(archiveGCLock)
	if held {
		if !live || lease.OwnerID != lock.OwnerID || lease.Generation != lock.Generation {
			return ErrArchiveBusy
		}
	} else if live {
		return ErrArchiveBusy
	}
	return nil
}

// An absent lease on an existing HEAD is generation zero. Retain expired
// records so a later acquisition by the same owner cannot reuse a generation.
func (m *Manager) readInlineLock(ctx context.Context) (*archiveGCLock, error) {
	if err := m.Load(ctx); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.head.Sealed {
		return nil, ErrArchiveSealed
	}
	if m.headCAS == nil || m.headCAS.Value == "" {
		return nil, ErrArchiveHeadMissing
	}
	if !m.head.InlineFormat {
		return nil, fmt.Errorf("maintenance requires inline archive head")
	}
	var lock archiveGCLock
	if m.head.Maintenance != nil {
		lock = *m.head.Maintenance
	}
	lock.version = m.headCAS
	return &lock, nil
}

// The lease and chain share one CAS. Never transplant a lease onto a newer
// head, even when the local manager has already observed that newer version.
func (m *Manager) writeInlineLock(ctx context.Context, lock archiveGCLock) error {
	m.mu.Lock()
	head, version := m.head, m.headCAS
	m.mu.Unlock()
	if !head.InlineFormat || head.Sealed || !sameObjectVersion(lock.version, version) {
		return ErrArchiveBusy
	}
	lock.version = nil
	head.Maintenance = &lock
	data, err := encodeHead(head)
	if err != nil {
		return err
	}
	return m.bucket.Upload(ctx, m.key("archive/head.bin"), bytes.NewReader(data), objstore.WithIfMatch(version))
}

func (m *Manager) readExtentRef(ctx context.Context, ref Extent) (Extent, error) {
	if len(ref.inline) != 0 {
		return m.decodeStoredExtent(ref.inline, ref.hash, ref.object)
	}
	return m.readExtent(ctx, ref.hash, ref.object)
}

// Limit repeated HEAD transfers without reducing the wire limit for a fresh tail.
const inlineMergeTarget = 1024

// trimInlineTail replaces only the inline suffix crossing the certified base.
// Decode from the pinned HEAD, never from storage. Neither the old reference
// nor its bytes may be changed: a failed CAS must leave both reusable.
func (m *Manager) trimInlineTail(head *archiveHead, ref Extent) (Extent, error) {
	if !head.InlineFormat || head.Tip != ref.End || head.TailHash != ref.hash ||
		head.TailObject != ref.object || !bytes.Equal(head.Inline, ref.inline) {
		return Extent{}, fmt.Errorf("invalid inline trim reference")
	}
	tail, err := m.decodeStoredExtent(head.Inline, head.TailHash, head.TailObject)
	if err != nil {
		return Extent{}, err
	}
	if tail.Start > head.Base || head.Base >= tail.End || tail.End != head.Tip || tail.EndPrefix != ref.EndPrefix ||
		tail.PreviousHash != ref.PreviousHash || tail.PreviousObject != ref.PreviousObject ||
		tail.prefixes[head.Base-tail.Start+1] != head.BasePrefix {
		return Extent{}, fmt.Errorf("invalid inline trim boundary")
	}
	tail.Decisions = tail.Decisions[head.Base-tail.Start+1:]
	tail.Start, tail.StartPrefix = head.Base+1, head.BasePrefix
	raw, err := encodeExtentWithValueValidator(tail, m.validateValue)
	if err != nil {
		return Extent{}, err
	}
	stored, err := compressArchiveExtent(raw)
	if err != nil {
		return Extent{}, err
	}
	if len(stored) >= len(head.Inline) {
		return ref, nil
	}
	head.Inline, head.TailHash, head.TailObject = stored, sha256.Sum256(stored), head.Generation
	ref.inline, ref.hash, ref.object = stored, head.TailHash, head.TailObject
	return ref, nil
}

// A nil encoding means spill the old tail unchanged. Never append into a
// cached decision slice: snapshots may still use the previous publication.
func (m *Manager) mergeInlineExtent(ctx context.Context, last, next Extent, data []byte, nextSize int) (Extent, []byte, error) {
	if last.hash != next.PreviousHash || last.End+1 != next.Start || last.EndPrefix != next.StartPrefix ||
		!bytes.Equal(last.inline, data) || sha256.Sum256(data) != last.hash {
		return Extent{}, nil, fmt.Errorf("invalid inline archive join")
	}
	old, err := m.extentForRef(ctx, last)
	if err != nil {
		return Extent{}, nil, err
	}
	if len(old.Decisions)+len(next.Decisions) > maxExtentItems {
		return Extent{}, nil, nil
	}
	merged := next
	merged.Start, merged.StartPrefix = old.Start, old.StartPrefix
	merged.PreviousHash, merged.PreviousObject = old.PreviousHash, old.PreviousObject
	merged.Decisions = slices.Concat(old.Decisions, next.Decisions)
	size := extentHeaderSize + archiveCRCSize
	for _, decision := range merged.Decisions {
		size += archiveDecisionSize(decision)
		if size > maxExtentSize {
			return Extent{}, nil, nil
		}
	}
	raw, err := encodeExtentWithValueValidator(merged, m.validateValue)
	if err != nil {
		return Extent{}, nil, err
	}
	encoded, err := compressArchiveExtent(raw)
	if err != nil {
		return Extent{}, nil, err
	}
	// Above the HEAD target, spill both small tails as one immutable block
	// only when that saves bytes over spilling the old and inlining the new.
	if len(encoded) > inlineMergeTarget && (len(data) > inlineMergeTarget ||
		nextSize > inlineMergeTarget || len(encoded) >= len(data)+nextSize) {
		return Extent{}, nil, nil
	}
	merged.hash = sha256.Sum256(encoded)
	return merged, encoded, nil
}
