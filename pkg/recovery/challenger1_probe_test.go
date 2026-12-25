package recovery

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

func TestChallenger1MissingExternalAnchorNeverBootstraps(t *testing.T) {
	ctx := context.Background()
	bucket := objstore.NewInMemBucket()
	defer bucket.Close()

	membership := NewMembershipRecord("missing-anchor-target", []quepaxa.Member{{ID: "n1", PublicKey: testPublicKey("n1")}}, "async")
	anchorHash := [32]byte{0xde, 0xad, 0xbe, 0xef}

	// Missing anchor.json must fail in ReadGenerationAnchor, PinGenerationAnchor,
	// and VerifyGenerationAnchor* (never treated as a bootstrap signal).
	if _, _, err := ReadGenerationAnchor(ctx, bucket, "missing-anchor-target"); err == nil {
		t.Fatal("expected ReadGenerationAnchor to fail when anchor.json is missing")
	}
	if _, err := PinGenerationAnchor(ctx, bucket, "missing-anchor-target", "owner-1", time.Minute); err == nil {
		t.Fatal("expected PinGenerationAnchor to fail when anchor.json is missing")
	}
	if _, err := VerifyGenerationAnchorForPolicy(ctx, bucket, "missing-anchor-target", membership, anchorHash, sqlpolicy.LegacyMaterializationPolicy); err == nil {
		t.Fatal("expected VerifyGenerationAnchorForPolicy to fail when anchor.json is missing")
	}
}

func TestChallenger1TrimThroughAndOptimisticCASConflictFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	srv := newS3TestServer(t)
	b := srv.bucket(t, "ha-cas")

	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	core, err := quepaxa.New(quepaxa.Config{
		NodeID:  "n1",
		Cluster: quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{{ID: "n1"}}},
		WAL:     wal,
	})
	if err != nil {
		t.Fatal(err)
	}
	core.SetCheckpointValidator(func(context.Context, quepaxa.CheckpointSeal) error { return nil })

	// Slot 1: ordinary entry, Slot 2: checkpoint seal.
	if _, _, err := core.Propose(ctx, []byte("slot-1")); err != nil {
		t.Fatal(err)
	}
	p1, ok := core.PrefixHash(1)
	if !ok {
		t.Fatal("missing prefix 1")
	}
	seal := quepaxa.CheckpointSeal{
		ConfigID: 1, Index: 1, RootHash: [32]byte{1}, StateHash: [32]byte{2}, PrefixHash: p1,
		NextLeaderOrder: []quepaxa.NodeID{"n1"},
	}
	if err := core.PrepareCheckpoint(ctx, seal); err != nil {
		t.Fatal(err)
	}
	sealBytes, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}
	sealSlot, _, err := core.Propose(ctx, sealBytes)
	if err != nil {
		t.Fatal(err)
	}
	sealDec, ok := core.CertifiedValue(sealSlot)
	if !ok {
		t.Fatal("missing seal decision")
	}

	m1, err := NewAppendOnlyManager(b, "ha-cas", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m1.Close()

	// Sync initial slots 1-2, then trim through slot 1.
	if err := m1.SyncThrough(ctx, core, 2); err != nil {
		t.Fatal(err)
	}
	if err := m1.TrimThrough(ctx, quepaxa.SealedCheckpoint{CheckpointSeal: seal, DecisionSlot: sealSlot}, sealDec); err != nil {
		t.Fatal(err)
	}

	// Propose slot 3 and prime m1's chainChecked + headCAS (which takes Load + lock once after TrimThrough).
	if _, _, err := core.Propose(ctx, []byte("slot-3")); err != nil {
		t.Fatal(err)
	}
	if err := m1.SyncThrough(ctx, core, 3); err != nil {
		t.Fatal(err)
	}

	// Prepare peer m2 at the same generation (tip=3) and propose slot 4 on core.
	m2, err := NewAppendOnlyManager(b, "ha-cas", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()
	if err := m2.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := core.Propose(ctx, []byte("slot-4")); err != nil {
		t.Fatal(err)
	}

	// Inject a race on head.bin PUT: when m1 attempts its optimistic head.bin WithIfMatch PUT,
	// m2 concurrently publishes slot 4 first so m1 hits an actual HTTP 412 CAS conflict!
	var raced atomic.Bool
	srv.mu.Lock()
	srv.beforePut = func(key string) {
		if strings.HasSuffix(key, "/archive/head.bin") && raced.CompareAndSwap(false, true) {
			srv.mu.Lock()
			srv.beforePut = nil
			srv.mu.Unlock()
			if err := m2.SyncThrough(ctx, core, 4); err != nil {
				t.Errorf("concurrent peer m2 SyncThrough failed: %v", err)
			}
		}
	}
	srv.mu.Unlock()

	srv.resetCounts()
	if err := m1.SyncThrough(ctx, core, 4); err != nil {
		t.Fatalf("m1 SyncThrough after CAS conflict failed: %v", err)
	}
	if !raced.Load() {
		t.Fatal("expected optimistic head.bin PUT hook to trigger")
	}
	if m1.Tip() != 4 {
		t.Fatalf("m1.Tip() = %d, want 4 after CAS conflict recheck", m1.Tip())
	}

	// Next slot (5) on m1 must resume optimistic 2-PUT steady state (0 GETs, 0 HEADs).
	if _, _, err := core.Propose(ctx, []byte("slot-5")); err != nil {
		t.Fatal(err)
	}
	srv.resetCounts()
	if err := m1.SyncThrough(ctx, core, 5); err != nil {
		t.Fatalf("m1 post-conflict SyncThrough failed: %v", err)
	}
	if srv.puts.Load() != 2 || srv.gets.Load() != 0 || srv.heads.Load() != 0 {
		t.Fatalf("expected 2 PUTs, 0 GETs, 0 HEADs after CAS recovery, got PUT=%d GET=%d HEAD=%d",
			srv.puts.Load(), srv.gets.Load(), srv.heads.Load())
	}

	// Also test CAS conflict where peer published a *lower* slot (slot 6) while m1 wants slot 7:
	// m1's optimistic CAS fails on 6 vs 7, falls back to lock+Load, and publishes slot 7 cleanly.
	if _, _, err := core.Propose(ctx, []byte("slot-6")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := core.Propose(ctx, []byte("slot-7")); err != nil {
		t.Fatal(err)
	}
	if err := m2.Load(ctx); err != nil {
		t.Fatal(err)
	}
	var racedPartial atomic.Bool
	srv.mu.Lock()
	srv.beforePut = func(key string) {
		if strings.HasSuffix(key, "/archive/head.bin") && racedPartial.CompareAndSwap(false, true) {
			srv.mu.Lock()
			srv.beforePut = nil
			srv.mu.Unlock()
			if err := m2.SyncThrough(ctx, core, 6); err != nil {
				t.Errorf("concurrent peer m2 SyncThrough(6) failed: %v", err)
			}
		}
	}
	srv.mu.Unlock()
	if err := m1.SyncThrough(ctx, core, 7); err != nil {
		t.Fatalf("m1 SyncThrough(7) after partial peer CAS conflict failed: %v", err)
	}
	if m1.Tip() != 7 {
		t.Fatalf("m1.Tip() = %d, want 7", m1.Tip())
	}
	m3, err := NewAppendOnlyManager(b, "ha-cas", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m3.Close()
	if err := m3.Load(ctx); err != nil {
		t.Fatal(err)
	}
	decisions, tip, err := m3.DecisionsFrom(ctx, 2, 16)
	if err != nil || tip != 7 || len(decisions) != 6 {
		t.Fatalf("DecisionsFrom(2,16): len=%d tip=%d err=%v", len(decisions), tip, err)
	}
}

func TestChallenger1NonAppendOnlyTrimThroughBlocksConcurrentSyncViaPublishLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	srv := newS3TestServer(t)
	b := srv.bucket(t, "non-append")
	m := NewManager(b, "non-append", 1)
	defer m.Close()

	rawSrc, err := newArchiveMemorySource(4, 128)
	if err != nil {
		t.Fatal(err)
	}
	src := &testWindowSource{source: rawSrc, tip: 2}
	if err := m.SyncThrough(ctx, src, 2); err != nil {
		t.Fatal(err)
	}

	holder := NewManager(b, "non-append", 1)
	defer holder.Close()
	lease, err := holder.acquireArchiveLock(ctx, holder.publicationLockKey(), "trim-holder", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.releaseArchiveLock(context.Background(), holder.publicationLockKey(), lease) }()

	// Even with headCAS and chainChecked, non-append-only non-inline MUST respect PUBLISH_LOCK.
	src.setTip(3)
	waitCtx, waitCancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer waitCancel()
	if err := m.SyncThrough(waitCtx, src, 3); !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrArchiveBusy) {
		t.Fatalf("expected PUBLISH_LOCK exclusion on non-append-only non-inline, got err=%v", err)
	}
}
