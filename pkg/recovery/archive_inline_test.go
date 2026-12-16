package recovery

import (
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

func TestInlineArchivePublication(t *testing.T) {
	ctx := t.Context()
	b := &countingBucket{Bucket: objstore.NewInMemBucket()}
	defer b.Close()
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	cluster := quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{{ID: "n1"}}}
	core, err := quepaxa.New(quepaxa.Config{NodeID: "n1", Cluster: cluster, WAL: wal})
	if err != nil {
		t.Fatal(err)
	}
	reg := NewMembershipRecord("ha", cluster.Members, "before-ack")
	reg.ArchiveCodec = ArchiveCodecInlineS2
	if err := b.Upload(ctx, "ha/voters/membership.json", bytes.NewReader(mustJSON(reg))); err != nil {
		t.Fatal(err)
	}
	writer, err := NewAppendOnlyManager(b, "ha", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if err := writer.EnableArchiveInline(ctx); err != nil {
		t.Fatal(err)
	}
	rng := rand.NewChaCha8([32]byte{1})
	values := [][]byte{bytes.Repeat([]byte("a"), 500), make([]byte, 2300), make([]byte, 2300), make([]byte, 8192), []byte("tail"), []byte("replacement")}
	for _, value := range values[1:4] {
		if _, err := rng.Read(value); err != nil {
			t.Fatal(err)
		}
	}
	var snap *RecoverySnapshot
	var prefix *Extent
	var reader *Manager
	for i, value := range values {
		otherHeads := b.heads.Load() - b.archiveHeads.Load()
		slot, _, err := core.Propose(ctx, value)
		if err != nil {
			t.Fatal(err)
		}
		if err := writer.SyncThrough(ctx, core, slot); err != nil {
			t.Fatal(err)
		}
		if b.heads.Load()-b.archiveHeads.Load() != otherHeads || b.publicationLockPuts.Load() != 0 {
			t.Fatalf("unexpected out-of-band lock at %d", slot)
		}
		if got, want := b.blockPuts.Load(), []uint64{0, 1, 2, 4, 4, 4}[i]; got != want {
			t.Fatalf("slot %d: block PUTs=%d want %d", slot, got, want)
		}
		if i == 0 {
			snap, err = writer.BeginRecoverySnapshot(ctx, "reader", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Close(ctx)
		}
		cold := NewManager(b, "ha", 1)
		defer cold.Close()
		if err := cold.Load(ctx); err != nil {
			t.Fatal(err)
		}
		if !writer.chainChecked {
			t.Fatal("lost verified prefix after inline append")
		}
		if i == 4 {
			prefix, reader = &writer.extents[0], cold
		}
		if i == 5 {
			first := &reader.extents[0]
			errs := make(chan error, 8)
			for range cap(errs) {
				go func() { errs <- reader.Load(ctx) }()
			}
			for range cap(errs) {
				if err := <-errs; err != nil {
					t.Error(err)
				}
			}
			if prefix != &writer.extents[0] || first != &reader.extents[0] || reader.Tip() != slot {
				t.Fatal("inline replacement copied or lost the verified prefix")
			}
		}
		if !cold.head.InlineFormat || (len(cold.head.Inline) != 0) != (i != 3) {
			t.Fatalf("unexpected inline state at %d", slot)
		}
		if i == 1 || i == 2 {
			tail := cold.extents[len(cold.extents)-1]
			if size := len(cold.head.Inline); size <= 1024 || size > 4096 || tail.Start != slot {
				t.Fatalf("fresh tail at %d: start=%d size=%d", slot, tail.Start, size)
			}
		}
		if i == 5 && (len(cold.head.Inline) > 1024 || cold.extents[len(cold.extents)-1].Start != 5) {
			t.Fatal("small tail did not merge within the transfer target")
		}
		got, tip, err := cold.DecisionsFrom(ctx, 1, 10)
		if err != nil || tip != slot || len(got) != i+1 {
			t.Fatalf("cold tip=%d count=%d err=%v", tip, len(got), err)
		}
		for j, decision := range got {
			if !bytes.Equal(decision.Value, values[j]) {
				t.Fatalf("decision %d changed", j+1)
			}
		}
	}
	writer.cacheMu.Lock()
	clear(writer.cache)
	writer.cacheLRU = nil
	writer.cacheMu.Unlock()
	page, tip, err := snap.DecisionsFrom(ctx, 1, 5)
	if err != nil || tip != 1 || len(page) != 1 || !bytes.Equal(page[0].Value, values[0]) {
		t.Fatalf("old snapshot tip=%d count=%d err=%v", tip, len(page), err)
	}
	slot, _, err := core.Propose(ctx, []byte("forbidden"))
	if err != nil {
		t.Fatal(err)
	}
	legacy := NewManager(b, "ha", 1)
	defer legacy.Close()
	before := b.puts.Load()
	if err := legacy.SyncThrough(ctx, core, slot); err == nil || b.puts.Load() != before {
		t.Fatalf("legacy publication: err=%v puts=%d", err, b.puts.Load()-before)
	}
	if err := writer.SealForRecovery(ctx, "drill"); !errors.Is(err, errInlineGeneration) || b.puts.Load() != before {
		t.Fatalf("unsupported seal: %v", err)
	}
}

func TestInlineArchiveRejectsLegacyHead(t *testing.T) {
	b := objstore.NewInMemBucket()
	defer b.Close()
	legacy := NewManager(b, "ha", 1)
	defer legacy.Close()
	src, err := newArchiveMemorySource(1, 32)
	if err != nil {
		t.Fatal(err)
	}
	if err := legacy.SyncThrough(t.Context(), src, 1); err != nil {
		t.Fatal(err)
	}
	m := inlineTestManager(t, b)
	if err := m.Load(t.Context()); err == nil || m.Tip() != 0 {
		t.Fatalf("loaded legacy HEAD: tip=%d err=%v", m.Tip(), err)
	}
}

func inlineTestManager(t *testing.T, b objstore.Bucket) *Manager {
	t.Helper()
	m, err := NewAppendOnlyManager(b, "ha", 1)
	if err != nil {
		t.Fatal(err)
	}
	m.compression.Store(true)
	m.inline.Store(true)
	t.Cleanup(func() { m.Close() })
	return m
}

func TestInlineArchiveMaintenance(t *testing.T) {
	ctx := context.Background()
	b := &countingBucket{Bucket: objstore.NewInMemBucket()}
	defer b.Close()
	a, peer := inlineTestManager(t, b), inlineTestManager(t, b)
	src, err := newArchiveMemorySource(3, 32)
	if err != nil {
		t.Fatal(err)
	}
	key := a.publicationLockKey()
	if _, err := a.acquireArchiveLock(ctx, key, "owner", time.Minute); !errors.Is(err, ErrArchiveHeadMissing) {
		t.Fatalf("created placeholder HEAD: %v", err)
	}
	if err := a.InitializeFencedGeneration(ctx, 1, src.prefixes[1], [32]byte{1}); !errors.Is(err, errInlineGeneration) || b.puts.Load() != 0 {
		t.Fatalf("unsupported fenced initialization: %v", err)
	}
	if err := a.syncNow(ctx, src, 1); err != nil {
		t.Fatal(err)
	}
	if err := peer.Load(ctx); err != nil {
		t.Fatal(err)
	}
	stale, version := peer.head, peer.headCAS
	lock, err := a.acquireArchiveLock(ctx, key, "owner", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	optimistic := context.WithValue(ctx, optimisticSyncContextKey{}, true)
	if err := peer.publishHead(optimistic, stale, version); !b.IsConditionNotMetErr(err) {
		t.Fatalf("stale CAS: %v", err)
	}
	if err := peer.syncNow(ctx, src, 2); !errors.Is(err, ErrArchiveBusy) {
		t.Fatalf("busy append: %v", err)
	}
	if _, err := peer.acquireArchiveLock(ctx, key, "other", time.Minute); !errors.Is(err, ErrArchiveBusy) {
		t.Fatalf("second owner: %v", err)
	}
	wrong := *lock
	wrong.OwnerID = "other"
	if err := peer.releaseArchiveLock(ctx, key, &wrong); !errors.Is(err, ErrArchiveBusy) {
		t.Fatalf("foreign release: %v", err)
	}
	renewed, err := a.renewArchiveLock(ctx, key, lock, 2*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	failing := inlineTestManager(t, &failArchiveHeadBucket{Bucket: b})
	if err := failing.releaseArchiveLock(ctx, key, renewed); err == nil {
		t.Fatal("failed release reported success")
	}
	if err := peer.syncNow(ctx, src, 2); !errors.Is(err, ErrArchiveBusy) {
		t.Fatalf("lost lease after failed release: %v", err)
	}
	if err := a.releaseArchiveLock(ctx, key, renewed); err != nil {
		t.Fatal(err)
	}
	if err := peer.withPublicationLock(ctx, "owner", func(ctx context.Context) error {
		if err := a.releaseArchiveLock(ctx, key, lock); !errors.Is(err, ErrArchiveBusy) {
			t.Fatalf("stale generation release: %v", err)
		}
		if err := peer.Load(ctx); err != nil {
			return err
		}
		return peer.syncNowLocked(ctx, src, 2)
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.SyncThrough(ctx, src, 3); err != nil || b.publicationLockPuts.Load() != 0 {
		t.Fatalf("post-release append: %v lock puts=%d", err, b.publicationLockPuts.Load())
	}
}

func TestInlineArchiveTrimAndSnapshot(t *testing.T) {
	ctx, _, core, initial := newSealableArchive(t)
	defer initial.Close()
	b := objstore.NewInMemBucket()
	defer b.Close()
	m := inlineTestManager(t, b)
	prefix, ok := core.PrefixHash(1)
	if !ok {
		t.Fatal("missing prefix")
	}
	seal := quepaxa.CheckpointSeal{ConfigID: 1, Index: 1, RootHash: [32]byte{1}, StateHash: [32]byte{2}, PrefixHash: prefix, NextLeaderOrder: []quepaxa.NodeID{"n1"}}
	core.SetCheckpointValidator(func(context.Context, quepaxa.CheckpointSeal) error { return nil })
	if err := core.PrepareCheckpoint(ctx, seal); err != nil {
		t.Fatal(err)
	}
	value, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}
	slot, _, err := core.Propose(ctx, value)
	if err != nil {
		t.Fatal(err)
	}
	decision, ok := core.CertifiedValue(slot)
	if !ok {
		t.Fatal("missing checkpoint decision")
	}
	if err := m.SyncThrough(ctx, core, slot); err != nil {
		t.Fatal(err)
	}
	snapshot, err := m.BeginRecoverySnapshot(ctx, "reader", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint := quepaxa.SealedCheckpoint{CheckpointSeal: seal, DecisionSlot: slot}
	if err := m.TrimThrough(ctx, checkpoint, decision); !errors.Is(err, ErrActiveRecoveryPin) {
		t.Fatalf("pinned trim: %v", err)
	}
	if err := snapshot.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.TrimThrough(ctx, checkpoint, decision); err != nil {
		t.Fatal(err)
	}
	cold := inlineTestManager(t, b)
	if err := cold.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := core.Propose(ctx, []byte("after trim")); err != nil {
		t.Fatal(err)
	}
	if err := cold.SyncThrough(ctx, core, core.Tip()); err != nil {
		t.Fatal(err)
	}
	final := inlineTestManager(t, b)
	if err := final.Load(ctx); err != nil {
		t.Fatal(err)
	}
	got, tip, err := final.DecisionsFrom(ctx, 2, 10)
	if err != nil || tip != 3 || len(got) != 2 || !bytes.Equal(got[0].Value, value) {
		t.Fatalf("trimmed suffix: tip=%d count=%d err=%v", tip, len(got), err)
	}
}
