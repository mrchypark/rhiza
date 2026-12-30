package recovery

import (
	"context"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thanos-io/objstore"
)

type countingPubLockBucket struct {
	objstore.Bucket
	pubLockUploads atomic.Int64
	headUploads    atomic.Int64
	injectConflicts atomic.Int64
	onHeadConflict func()
}

func (b *countingPubLockBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	if strings.HasSuffix(name, "/archive/PUBLISH_LOCK") || name == "archive/PUBLISH_LOCK" {
		b.pubLockUploads.Add(1)
	}
	if strings.HasSuffix(name, "/archive/head.bin") || name == "archive/head.bin" {
		b.headUploads.Add(1)
		if b.injectConflicts.Add(-1) >= 0 {
			if b.onHeadConflict != nil {
				b.onHeadConflict()
			}
			// Simulate a concurrent peer winning the HEAD CAS race.
			return &inmemConditionErr{}
		}
	}
	return b.Bucket.Upload(ctx, name, r, opts...)
}

func (b *countingPubLockBucket) IsConditionNotMetErr(err error) bool {
	if _, ok := err.(*inmemConditionErr); ok {
		return true
	}
	return b.Bucket.IsConditionNotMetErr(err)
}

type inmemConditionErr struct{}

func (*inmemConditionErr) Error() string { return "precondition failed" }

func TestOptimisticCASRetriesBeforePublicationLock(t *testing.T) {
	ctx := t.Context()
	base := objstore.NewInMemBucket()
	src, err := newArchiveMemorySource(4, 128)
	if err != nil {
		t.Fatal(err)
	}
	// Seed slot 1 so headCAS and chainChecked are populated.
	m, err := NewAppendOnlyManager(base, "opt-retry", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.syncNow(ctx, src, 1); err != nil {
		t.Fatalf("seed syncNow(1): %v", err)
	}

	// Inject 2 transient CAS conflicts (<= maxOptimisticCASRetries): must succeed
	// via optimistic retry WITHOUT ever acquiring PUBLISH_LOCK.
	wrapped := &countingPubLockBucket{Bucket: base}
	wrapped.injectConflicts.Store(2)
	m.bucket = wrapped
	if err := m.syncNow(ctx, src, 2); err != nil {
		t.Fatalf("syncNow(2) with 2 optimistic conflicts: %v", err)
	}
	if got := wrapped.pubLockUploads.Load(); got != 0 {
		t.Fatalf("expected 0 PUBLISH_LOCK uploads when optimistic retry succeeds, got %d", got)
	}
	if m.Tip() != 2 {
		t.Fatalf("expected archive tip 2, got %d", m.Tip())
	}

	// Inject more conflicts than maxOptimisticCASRetries+1: must fall back to
	// PUBLISH_LOCK and still succeed.
	wrapped.pubLockUploads.Store(0)
	wrapped.injectConflicts.Store(int64(maxOptimisticCASRetries + 1))
	if err := m.syncNow(ctx, src, 3); err != nil {
		t.Fatalf("syncNow(3) with fallback to PUBLISH_LOCK: %v", err)
	}
	if got := wrapped.pubLockUploads.Load(); got == 0 {
		t.Fatal("expected PUBLISH_LOCK fallback after exhausting optimistic CAS retries")
	}
	if m.Tip() != 3 {
		t.Fatalf("expected archive tip 3, got %d", m.Tip())
	}
}

func TestPublicationLockUsesShortLease(t *testing.T) {
	ctx := t.Context()
	bucket := objstore.NewInMemBucket()
	m, err := NewAppendOnlyManager(bucket, "short-lease", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	var pubLeaseDur time.Duration
	if err := m.withPublicationLock(ctx, "lease-check", func(workCtx context.Context) error {
		lock, err := m.readArchiveLock(workCtx, m.publicationLockKey())
		if err != nil {
			return err
		}
		pubLeaseDur = time.Until(time.UnixMilli(lock.LeaseUntilMS))
		return nil
	}); err != nil {
		t.Fatalf("withPublicationLock: %v", err)
	}
	if pubLeaseDur <= 0 || pubLeaseDur > publicationLockLease+time.Second {
		t.Fatalf("expected PUBLISH_LOCK lease <= %s, got %s", publicationLockLease, pubLeaseDur)
	}
	if publicationLockLease >= archivePinLease {
		t.Fatalf("publicationLockLease (%s) must be shorter than archivePinLease (%s)", publicationLockLease, archivePinLease)
	}

	var gcLeaseDur time.Duration
	if err := m.withGCLock(ctx, "gc-lease-check", func(workCtx context.Context) error {
		lock, err := m.readArchiveLock(workCtx, m.gcLockKey())
		if err != nil {
			return err
		}
		gcLeaseDur = time.Until(time.UnixMilli(lock.LeaseUntilMS))
		return nil
	}); err != nil {
		t.Fatalf("withGCLock: %v", err)
	}
	if gcLeaseDur < archivePinLease-5*time.Second {
		t.Fatalf("expected GC_LOCK lease near %s, got %s", archivePinLease, gcLeaseDur)
	}
}
