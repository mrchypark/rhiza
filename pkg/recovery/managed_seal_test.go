package recovery

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/thanos-io/objstore"
)

func TestManagedRecoverySealRequiresAuthoritativeHead(t *testing.T) {
	b := &appendOnlyRecordingBucket{Bucket: objstore.NewInMemBucket()}
	m, err := NewAppendOnlyManager(b, "empty", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.CheckUnsealed(t.Context()); !errors.Is(err, ErrArchiveHeadMissing) {
		t.Fatalf("pre-publication genesis: %v", err)
	}
	legacy := NewManager(b, "empty", 1)
	defer legacy.Close()
	for _, manager := range []*Manager{m, legacy} {
		for _, op := range []string{"", " ", "op"} {
			if manager.SealForRecovery(t.Context(), op) == nil || manager.VerifyRecoverySeal(t.Context(), op) == nil {
				t.Fatal("accepted missing HEAD or invalid seal request")
			}
		}
	}
	if _, writes := b.counts(); writes != 0 {
		t.Fatalf("missing HEAD bootstrapped: %d writes", writes)
	}
}

func TestManagedCheckUnsealedRejectsDisappearedHead(t *testing.T) {
	f := newLargeProofFixture(t, 64, "missing-head", false)
	m, err := NewAppendOnlyManager(f.bucket, f.prefix, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.CheckUnsealed(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.bucket.Delete(t.Context(), f.prefix+"/archive/head.bin"); err != nil {
		t.Fatal(err)
	}
	if err := m.CheckUnsealed(t.Context()); err == nil || errors.Is(err, ErrArchiveHeadMissing) {
		t.Fatalf("previously observed head disappearance treated as genesis: %v", err)
	}
}

// Pause one participant immediately before its real conditional HEAD upload.
type managedSealGate struct {
	objstore.Bucket
	key             string
	once            sync.Once
	arrived, resume chan struct{}
}

func (b *managedSealGate) Upload(ctx context.Context, key string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	if key == b.key {
		b.once.Do(func() {
			close(b.arrived)
			select {
			case <-ctx.Done():
			case <-b.resume:
			}
		})
	}
	return b.Bucket.Upload(ctx, key, r, opts...)
}

func TestManagedRecoverySealPublicationRace(t *testing.T) {
	for _, first := range []string{"seal", "writer", "other-seal"} {
		t.Run(first, func(t *testing.T) {
			f := newLargeProofFixture(t, 64, "seal-race", false)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			open := func(b objstore.Bucket) *Manager {
				m, err := NewAppendOnlyManager(b, f.prefix, 1)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(m.Close)
				return m
			}
			gate := &managedSealGate{Bucket: f.bucket, key: f.prefix + "/archive/head.bin", arrived: make(chan struct{}), resume: make(chan struct{})}
			paused, live := open(gate), open(f.bucket)
			observer := open(f.bucket)
			if err := observer.CheckUnsealed(ctx); err != nil {
				t.Fatal(err)
			}
			if err := live.VerifyRecoverySeal(ctx, "op"); err == nil || live.Sealed() {
				t.Fatal("verification sealed an open archive")
			}
			want := f.core.Tip()
			if _, _, err := f.core.Propose(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{1})); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				if first == "seal" {
					done <- paused.SyncThrough(ctx, f.core, f.core.Tip())
				} else {
					done <- paused.SealForRecovery(ctx, "op")
				}
			}()
			release := sync.OnceFunc(func() { close(gate.resume) })
			defer release()
			select {
			case <-gate.arrived:
			case err := <-done:
				t.Fatalf("missed HEAD upload: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			owner := "op"
			if first == "writer" {
				want = f.core.Tip()
				if err := live.SyncThrough(ctx, f.core, want); err != nil {
					t.Fatal(err)
				}
			} else {
				if first == "other-seal" {
					owner = "other"
				}
				if err := live.SealForRecovery(ctx, owner); err != nil {
					t.Fatal(err)
				}
			}
			release()
			err := <-done
			if err := observer.CheckUnsealed(ctx); !errors.Is(err, ErrArchiveSealed) {
				t.Fatalf("stale observer did not reject remote seal: %v", err)
			}
			if first == "writer" && err != nil || first != "writer" && !errors.Is(err, ErrArchiveSealed) {
				t.Fatalf("paused participant: %v", err)
			}
			recording := &appendOnlyRecordingBucket{Bucket: f.bucket}
			reader := open(recording)
			if err := reader.VerifyRecoverySeal(ctx, owner); err != nil || reader.Tip() != want {
				t.Fatalf("final HEAD tip=%d want=%d: %v", reader.Tip(), want, err)
			}
			if err := reader.SealForRecovery(ctx, owner); err != nil {
				t.Fatal(err)
			}
			if err := reader.SealForRecovery(ctx, "foreign"); !errors.Is(err, ErrArchiveSealed) {
				t.Fatalf("foreign seal: %v", err)
			}
			if err := reader.VerifyRecoverySeal(ctx, "foreign"); !errors.Is(err, ErrArchiveSealed) {
				t.Fatalf("foreign verification: %v", err)
			}
			if _, writes := recording.counts(); writes != 0 {
				t.Fatalf("verification or re-entry rewrote HEAD: %d writes", writes)
			}
			if err := live.SyncThrough(ctx, f.core, want+1); !errors.Is(err, ErrArchiveSealed) {
				t.Fatalf("stale publication: %v", err)
			}
			view, err := OpenReadOnlyView(ctx, f.bucket, f.prefix, 1, f.bootstrap)
			if err != nil || view.Tip() != want {
				t.Fatalf("sealed restore view: %v", err)
			}
		})
	}
}
