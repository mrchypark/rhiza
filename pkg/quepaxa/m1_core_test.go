package quepaxa

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/qlog"
)

func TestEnsureLoggedThroughLogsWithoutSyncOrDurable(t *testing.T) {
	config := &Cluster{ConfigID: 1, Members: []Member{{ID: "a"}}}
	srcWAL, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srcWAL.Close() })
	src := newCore("a", config, srcWAL, nil)
	for i := 1; i <= 3; i++ {
		if _, _, err := src.Propose(context.Background(), []byte(fmt.Sprintf("val-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	values, _, err := src.DecisionsFrom(1, 3)
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	wal, err := qlog.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wal.Close() })
	core := newCore("a", config, wal, nil)
	var syncs atomic.Int32
	core.commits = newGroupCommit(func() error {
		syncs.Add(1)
		return wal.Sync()
	})
	if err := core.AcceptCertifiedHints(values); err != nil {
		t.Fatal(err)
	}

	if err := core.EnsureLoggedThrough(context.Background(), 3); err != nil {
		t.Fatalf("EnsureLoggedThrough: %v", err)
	}
	if syncs.Load() != 0 || wal.SyncCount() != 0 {
		t.Fatalf("EnsureLoggedThrough triggered fsync: commits=%d wal=%d", syncs.Load(), wal.SyncCount())
	}
	core.mu.RLock()
	for slot := Slot(1); slot <= 3; slot++ {
		if !core.logged[slot] {
			core.mu.RUnlock()
			t.Fatalf("slot %d not marked logged", slot)
		}
		if core.durable[slot] {
			core.mu.RUnlock()
			t.Fatalf("slot %d unexpectedly marked durable", slot)
		}
	}
	if core.durableThrough != 0 {
		core.mu.RUnlock()
		t.Fatalf("durableThrough=%d, want 0", core.durableThrough)
	}
	core.mu.RUnlock()

	entriesBefore, err := wal.Read()
	if err != nil {
		t.Fatal(err)
	}
	if len(entriesBefore) != 3 {
		t.Fatalf("WAL entries=%d, want 3", len(entriesBefore))
	}

	// Idempotent second call writes nothing new and performs no fsync.
	if err := core.EnsureLoggedThrough(context.Background(), 3); err != nil {
		t.Fatalf("EnsureLoggedThrough repeat: %v", err)
	}
	entriesAfter, err := wal.Read()
	if err != nil {
		t.Fatal(err)
	}
	if len(entriesAfter) != 3 || syncs.Load() != 0 {
		t.Fatalf("repeat changed entries=%d syncs=%d", len(entriesAfter), syncs.Load())
	}

	// Subsequent EnsureDurableThrough must sync once and advance durableThrough.
	if err := core.EnsureDurableThrough(context.Background(), 3); err != nil {
		t.Fatalf("EnsureDurableThrough: %v", err)
	}
	if syncs.Load() != 1 || core.durableThrough != 3 {
		t.Fatalf("syncs=%d durableThrough=%d, want 1 and 3", syncs.Load(), core.durableThrough)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := core.EnsureLoggedThrough(canceled, 3); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled EnsureLoggedThrough err=%v", err)
	}
}

func TestConfigRejectsNegativeWALGroupCommitDelay(t *testing.T) {
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	_, err = New(Config{
		NodeID:              "n1",
		Cluster:             Cluster{ConfigID: 1, Members: []Member{{ID: "n1"}}},
		WAL:                 wal,
		WALGroupCommitDelay: -time.Millisecond,
	})
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("got err=%v, want ErrInvalidConfig", err)
	}
}

func TestWALGroupCommitDelayCoalescesOrdinaryRecords(t *testing.T) {
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()

	core, err := New(Config{
		NodeID:              "n1",
		Cluster:             Cluster{ConfigID: 1, Members: []Member{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}}},
		WAL:                 wal,
		Transport:           testTransportM1{},
		WALGroupCommitDelay: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if core.commits.delay != 25*time.Millisecond {
		t.Fatalf("commits.delay=%s, want 25ms", core.commits.delay)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := 1; i <= 4; i++ {
		wg.Add(1)
		go func(slot Slot) {
			defer wg.Done()
			val := []byte(fmt.Sprintf("group-commit-%d", slot))
			p := Proposal{Priority: highestPriority, ProposerID: "n1", Hash: sha256.Sum256(val), Value: val}
			_, err := core.Record(context.Background(), RecordRequest{Slot: slot, Step: 4, ConfigID: 1, Proposal: p})
			errs <- err
		}(Slot(i))
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("Record failed: %v", err)
		}
	}
	if got := wal.SyncCount(); got >= 4 {
		t.Fatalf("expected group commit coalescing (< 4 syncs), got SyncCount=%d", got)
	}

	// Control-slot Record (CheckpointSeal) must bypass the delay and flush immediately.
	// Prepare slot 1 decision so seal at slot 1 is eligible.
	val1 := []byte("group-commit-1")
	d1 := Decision{
		Slot: 1, Step: 4, ConfigID: 1,
		Proposal: Proposal{Priority: highestPriority, ProposerID: "n1", Hash: sha256.Sum256(val1), Value: val1},
		Summaries: []Summary{
			{RecorderID: "n1", Step: 4, FirstCurrent: &Proposal{Priority: highestPriority, ProposerID: "n1", Hash: sha256.Sum256(val1)}},
			{RecorderID: "n2", Step: 4, FirstCurrent: &Proposal{Priority: highestPriority, ProposerID: "n1", Hash: sha256.Sum256(val1)}},
		},
	}
	if err := core.AcceptDecisionHint(d1); err != nil {
		t.Fatal(err)
	}
	prefix1, ok := core.PrefixHash(1)
	if !ok {
		t.Fatal("missing prefix 1")
	}
	order, err := core.LeaderOrder(2)
	if err != nil {
		t.Fatal(err)
	}
	seal := CheckpointSeal{
		ConfigID: 1, Index: 1, RootHash: [32]byte{1}, StateHash: [32]byte{2},
		PrefixHash: prefix1, NextLeaderOrder: order,
	}
	core.SetCheckpointValidator(func(context.Context, CheckpointSeal) error { return nil })
	if err := core.PrepareCheckpoint(context.Background(), seal); err != nil {
		t.Fatalf("PrepareCheckpoint: %v", err)
	}
	sealBytes, err := EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}
	beforeSyncs := wal.SyncCount()
	core.commits.delay = time.Hour // prove control Record uses immediate=true and does not wait 1h
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = core.Record(ctx, RecordRequest{
		Slot:     5,
		Step:     4,
		ConfigID: 1,
		Proposal: Proposal{Priority: highestPriority, ProposerID: "n2", Hash: sha256.Sum256(sealBytes), Value: sealBytes},
	})
	if err != nil {
		t.Fatalf("control Record failed: %v", err)
	}
	if wal.SyncCount() <= beforeSyncs {
		t.Fatalf("control Record did not flush immediately: before=%d after=%d", beforeSyncs, wal.SyncCount())
	}
}

func TestWALAsyncPeriodicSyncSkipsOrdinaryRecordAndPromotesOnSync(t *testing.T) {
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()

	core, err := New(Config{
		NodeID:               "n1",
		Cluster:              Cluster{ConfigID: 1, Members: []Member{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}}},
		WAL:                  wal,
		Transport:            testTransportM1{},
		WALAsyncPeriodicSync: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	val1 := []byte("async-periodic-1")
	hash1 := ValueHash(sha256.Sum256(val1))
	p1 := Proposal{Priority: highestPriority, ProposerID: "n1", Hash: hash1, Value: val1}
	if _, err := core.Record(context.Background(), RecordRequest{Slot: 1, Step: 4, ConfigID: 1, Proposal: p1}); err != nil {
		t.Fatalf("Record 1: %v", err)
	}
	if wal.SyncCount() != 0 {
		t.Fatalf("ordinary Record performed fsync: SyncCount=%d", wal.SyncCount())
	}
	if _, durable := core.Value(hash1); durable {
		t.Fatal("Value reported durable before WAL.Sync")
	}
	if got, ok := core.HydrateLocalValue(hash1); !ok || !bytes.Equal(got, val1) {
		t.Fatalf("HydrateLocalValue before Sync = (%q, %t), want (%q, true)", got, ok, val1)
	}

	// Install decision hint for slot 1 and replay Record on already-decided slot 1:
	// must also skip immediate fsync and keep core.durable[1] == false until Sync.
	d1 := Decision{
		Slot: 1, Step: 4, ConfigID: 1,
		Proposal: p1,
		Summaries: []Summary{
			{RecorderID: "n1", Step: 4, FirstCurrent: &Proposal{Priority: highestPriority, ProposerID: "n1", Hash: hash1}},
			{RecorderID: "n2", Step: 4, FirstCurrent: &Proposal{Priority: highestPriority, ProposerID: "n1", Hash: hash1}},
		},
	}
	if err := core.AcceptDecisionHint(d1); err != nil {
		t.Fatal(err)
	}
	if _, err := core.Record(context.Background(), RecordRequest{Slot: 1, Step: 4, ConfigID: 1, Proposal: p1}); err != nil {
		t.Fatalf("decided Record 1: %v", err)
	}
	if wal.SyncCount() != 0 {
		t.Fatalf("decided ordinary Record performed fsync: SyncCount=%d", wal.SyncCount())
	}
	core.mu.RLock()
	if core.durable[1] || core.isDurableLocked(1) || core.valueDurable[hash1] {
		core.mu.RUnlock()
		t.Fatal("slot/value marked durable before WAL.Sync completed")
	}
	core.mu.RUnlock()

	// Now run WAL.Sync() and verify durability is promoted via appendSeq tracking.
	if err := wal.Sync(); err != nil {
		t.Fatal(err)
	}
	if wal.SyncCount() != 1 {
		t.Fatalf("SyncCount=%d, want 1", wal.SyncCount())
	}
	if got, durable := core.Value(hash1); !durable || !bytes.Equal(got, val1) {
		t.Fatalf("Value after WAL.Sync = (%q, %t), want (%q, true)", got, durable, val1)
	}
	core.mu.RLock()
	if !core.isDurableLocked(1) {
		core.mu.RUnlock()
		t.Fatal("slot 1 not durable after WAL.Sync through appendSeq")
	}
	core.mu.RUnlock()

	// Verify EnsureDurable, EnsureDurableThrough, and AcceptDecision NEVER skip fsync.
	val2 := []byte("async-periodic-2")
	hash2 := ValueHash(sha256.Sum256(val2))
	d2 := Decision{
		Slot: 2, Step: 4, ConfigID: 1,
		Proposal: Proposal{Priority: highestPriority, ProposerID: "n1", Hash: hash2, Value: val2},
		Summaries: []Summary{
			{RecorderID: "n1", Step: 4, FirstCurrent: &Proposal{Priority: highestPriority, ProposerID: "n1", Hash: hash2}},
			{RecorderID: "n2", Step: 4, FirstCurrent: &Proposal{Priority: highestPriority, ProposerID: "n1", Hash: hash2}},
		},
	}
	if err := core.AcceptDecisionHint(d2); err != nil {
		t.Fatal(err)
	}
	before := wal.SyncCount()
	if err := core.EnsureDurable(2); err != nil {
		t.Fatal(err)
	}
	if wal.SyncCount() != before+1 {
		t.Fatalf("EnsureDurable skipped fsync: before=%d after=%d", before, wal.SyncCount())
	}

	val3 := []byte("async-periodic-3")
	hash3 := ValueHash(sha256.Sum256(val3))
	d3 := Decision{
		Slot: 3, Step: 4, ConfigID: 1,
		Proposal: Proposal{Priority: highestPriority, ProposerID: "n1", Hash: hash3, Value: val3},
		Summaries: []Summary{
			{RecorderID: "n1", Step: 4, FirstCurrent: &Proposal{Priority: highestPriority, ProposerID: "n1", Hash: hash3}},
			{RecorderID: "n2", Step: 4, FirstCurrent: &Proposal{Priority: highestPriority, ProposerID: "n1", Hash: hash3}},
		},
	}
	if err := core.AcceptDecisionHint(d3); err != nil {
		t.Fatal(err)
	}
	before = wal.SyncCount()
	if err := core.EnsureDurableThrough(context.Background(), 3); err != nil {
		t.Fatal(err)
	}
	if wal.SyncCount() != before+1 {
		t.Fatalf("EnsureDurableThrough skipped fsync: before=%d after=%d", before, wal.SyncCount())
	}

	val4 := []byte("async-periodic-4")
	hash4 := ValueHash(sha256.Sum256(val4))
	d4 := Decision{
		Slot: 4, Step: 4, ConfigID: 1,
		Proposal: Proposal{Priority: highestPriority, ProposerID: "n1", Hash: hash4, Value: val4},
		Summaries: []Summary{
			{RecorderID: "n1", Step: 4, FirstCurrent: &Proposal{Priority: highestPriority, ProposerID: "n1", Hash: hash4}},
			{RecorderID: "n2", Step: 4, FirstCurrent: &Proposal{Priority: highestPriority, ProposerID: "n1", Hash: hash4}},
		},
	}
	before = wal.SyncCount()
	if err := core.AcceptDecision(d4); err != nil {
		t.Fatal(err)
	}
	if wal.SyncCount() != before+1 {
		t.Fatalf("AcceptDecision skipped fsync: before=%d after=%d", before, wal.SyncCount())
	}
}

func TestHydrateLocalValueAndEviction(t *testing.T) {
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	core, err := New(Config{
		NodeID:                   "a",
		Cluster:                  Cluster{ConfigID: 1, Members: []Member{{ID: "a"}}},
		WAL:                      wal,
		MaxRetainedDecisionSlots: 4,
	})
	if err != nil {
		t.Fatal(err)
	}

	if got, ok := core.HydrateLocalValue(ValueHash{9, 9, 9}); ok || got != nil {
		t.Fatalf("missing hash returned (%v, %t)", got, ok)
	}

	val := []byte("hydrate-me")
	hash := ValueHash(sha256.Sum256(val))
	if err := core.StageValue(hash, val); err != nil {
		t.Fatal(err)
	}
	got, ok := core.HydrateLocalValue(hash)
	if !ok || !bytes.Equal(got, val) {
		t.Fatalf("HydrateLocalValue=(%q, %t), want (%q, true)", got, ok, val)
	}
	// Returned slice must be isolated from internal cache.
	got[0] ^= 0xff
	got2, ok2 := core.HydrateLocalValue(hash)
	if !ok2 || !bytes.Equal(got2, val) {
		t.Fatalf("HydrateLocalValue aliased internal slice: %q", got2)
	}

	// Stage and decide > 256 values so recentStaged evicts old values and verify
	// evicted value gracefully returns (_, false).
	for i := 1; i <= 300; i++ {
		v := []byte(fmt.Sprintf("evict-slot-%d", i))
		if _, _, err := core.Propose(context.Background(), v); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := core.HydrateLocalValue(hash); ok {
		t.Fatal("expected staged value beyond retention window to be evicted")
	}
}

func TestTipAdvanceHookInvokedOutsideLock(t *testing.T) {
	config := &Cluster{ConfigID: 1, Members: []Member{{ID: "a"}}}
	srcWAL, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srcWAL.Close() })
	src := newCore("a", config, srcWAL, nil)
	for i := 1; i <= 3; i++ {
		if _, _, err := src.Propose(context.Background(), []byte(fmt.Sprintf("tip-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	vals, _, err := src.DecisionsFrom(1, 3)
	if err != nil {
		t.Fatal(err)
	}

	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wal.Close() })
	core := newCore("a", config, wal, nil)

	var observed []Slot
	var hookUnarchived int64
	core.SetTipAdvanceHook(func(tip Slot) {
		// Calling Core methods that take Core.mu inside the hook must not deadlock.
		if gotTip := core.Tip(); gotTip != tip {
			t.Errorf("hook Tip()=%d != arg=%d", gotTip, tip)
		}
		hookUnarchived = core.UnarchivedBytes(0)
		observed = append(observed, tip)
	})

	// Out-of-order slot 2 leaves Tip at 0; hook must not fire.
	if err := core.AcceptCertifiedHints([]DecidedValue{vals[1]}); err != nil {
		t.Fatal(err)
	}
	if len(observed) != 0 {
		t.Fatalf("hook fired without tip advance: %v", observed)
	}

	// Installing slot 1 advances Tip to 2 in one jump.
	if err := core.AcceptCertifiedHints([]DecidedValue{vals[0]}); err != nil {
		t.Fatal(err)
	}
	if len(observed) != 1 || observed[0] != 2 || hookUnarchived < 0 {
		t.Fatalf("observed=%v hookUnarchived=%d", observed, hookUnarchived)
	}

	// Duplicate slot 1 does not advance tip; hook must not fire again.
	if err := core.AcceptCertifiedHints([]DecidedValue{vals[0]}); err != nil {
		t.Fatal(err)
	}
	if len(observed) != 1 {
		t.Fatalf("duplicate decision fired hook: %v", observed)
	}

	core.SetTipAdvanceHook(nil)
	if err := core.AcceptCertifiedHints([]DecidedValue{vals[2]}); err != nil {
		t.Fatal(err)
	}
	if len(observed) != 1 {
		t.Fatalf("cleared hook still fired: %v", observed)
	}
}

func TestUnarchivedBytesRecoverAndCompactionFloor(t *testing.T) {
	dir := t.TempDir()
	wal, err := qlog.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	config := Config{
		NodeID:  "a",
		Cluster: Cluster{ConfigID: 1, Members: []Member{{ID: "a"}}},
		WAL:     wal,
	}
	core, err := New(config)
	if err != nil {
		wal.Close()
		t.Fatal(err)
	}

	if got := core.UnarchivedBytes(0); got != 0 {
		t.Fatalf("empty core UnarchivedBytes(0)=%d, want 0", got)
	}

	for i := 1; i <= 5; i++ {
		if _, _, err := core.Propose(context.Background(), bytes.Repeat([]byte{byte(i)}, 256)); err != nil {
			wal.Close()
			t.Fatal(err)
		}
	}

	if got := core.UnarchivedBytes(5); got != 0 {
		t.Fatalf("archivedTip==tip UnarchivedBytes(5)=%d, want 0", got)
	}
	if got := core.UnarchivedBytes(10); got != 0 {
		t.Fatalf("archivedTip>tip UnarchivedBytes(10)=%d, want 0", got)
	}
	u0 := core.UnarchivedBytes(0)
	u3 := core.UnarchivedBytes(3)
	if u0 <= 0 || u0 > wal.Bytes() {
		t.Fatalf("UnarchivedBytes(0)=%d out of (0, %d]", u0, wal.Bytes())
	}
	if u3 <= 0 || u3 >= u0 {
		t.Fatalf("UnarchivedBytes(3)=%d not in (0, %d)", u3, u0)
	}

	// Reopen and verify recover() reconstructs unarchived suffix bytes accurately.
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := qlog.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	recovered, err := New(Config{
		NodeID:  "a",
		Cluster: Cluster{ConfigID: 1, Members: []Member{{ID: "a"}}},
		WAL:     reopened,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := recovered.UnarchivedBytes(5); got != 0 {
		t.Fatalf("recovered UnarchivedBytes(5)=%d, want 0", got)
	}
	if got := recovered.UnarchivedBytes(0); got != reopened.Bytes() {
		t.Fatalf("recovered UnarchivedBytes(0)=%d, want wal.Bytes()=%d", got, reopened.Bytes())
	}
	ru3 := recovered.UnarchivedBytes(3)
	if ru3 <= 0 || ru3 >= reopened.Bytes() {
		t.Fatalf("recovered UnarchivedBytes(3)=%d out of (0, %d)", ru3, reopened.Bytes())
	}

	// Compact through slot 3 and verify floorAppendBytes clamps compacted slots.
	recovered.SetCheckpointValidator(func(context.Context, CheckpointSeal) error { return nil })
	prefix3, ok := recovered.PrefixHash(3)
	if !ok {
		t.Fatal("missing prefix 3")
	}
	order4, err := recovered.LeaderOrder(4)
	if err != nil {
		t.Fatal(err)
	}
	seal := CheckpointSeal{
		ConfigID: 1, Index: 3, RootHash: [32]byte{3, 3}, StateHash: [32]byte{4, 4},
		PrefixHash: prefix3, NextLeaderOrder: order4,
	}
	if err := recovered.PrepareCheckpoint(context.Background(), seal); err != nil {
		t.Fatalf("PrepareCheckpoint: %v", err)
	}
	sealBytes, err := EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := recovered.Propose(context.Background(), sealBytes); err != nil {
		t.Fatalf("Propose seal: %v", err)
	}
	if err := recovered.CompactThrough(3, seal.RootHash); err != nil {
		t.Fatalf("CompactThrough: %v", err)
	}
	uAfterCompact2 := recovered.UnarchivedBytes(2)
	uAfterCompact3 := recovered.UnarchivedBytes(3)
	if uAfterCompact2 != uAfterCompact3 {
		t.Fatalf("compacted floor mismatch: archived=2 -> %d, archived=3 -> %d", uAfterCompact2, uAfterCompact3)
	}
	if uAfterCompact3 <= 0 || uAfterCompact3 > reopened.Bytes() {
		t.Fatalf("UnarchivedBytes(3) after compact = %d, wal.Bytes=%d", uAfterCompact3, reopened.Bytes())
	}
	if got := recovered.UnarchivedBytes(recovered.Tip()); got != 0 {
		t.Fatalf("UnarchivedBytes(tip)=%d, want 0", got)
	}
}

func TestStageValueAndRecordConcurrentRace(t *testing.T) {
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	core, err := New(Config{
		NodeID:               "n1",
		Cluster:              Cluster{ConfigID: 1, Members: []Member{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}}},
		WAL:                  wal,
		Transport:            testTransportM1{},
		WALGroupCommitDelay:  2 * time.Millisecond,
		WALAsyncPeriodicSync: false,
	})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 1; i <= 16; i++ {
		wg.Add(1)
		go func(slot Slot) {
			defer wg.Done()
			val := bytes.Repeat([]byte{byte(slot)}, 512)
			hash := ValueHash(sha256.Sum256(val))
			if err := core.StageValue(hash, val); err != nil {
				t.Errorf("StageValue(%d): %v", slot, err)
				return
			}
			if got, ok := core.HydrateLocalValue(hash); !ok || !bytes.Equal(got, val) {
				t.Errorf("HydrateLocalValue(%d): ok=%t", slot, ok)
			}
			_, err := core.Record(context.Background(), RecordRequest{
				Slot:     slot,
				Step:     4,
				ConfigID: 1,
				Proposal: Proposal{Priority: highestPriority, ProposerID: "n1", Hash: hash},
			})
			if err != nil {
				t.Errorf("Record(%d): %v", slot, err)
			}
		}(Slot(i))
	}
	wg.Wait()
}

type testTransportM1 struct{}

func (testTransportM1) SendRecord(context.Context, NodeID, RecordRequest) (Summary, error) {
	return Summary{}, nil
}
func (testTransportM1) SendDecision(context.Context, Decision) error { return nil }
func (testTransportM1) ReadTip(context.Context, NodeID) (Slot, error) { return 0, nil }
func (testTransportM1) StageValue(context.Context, NodeID, ValueHash, []byte) error {
	return nil
}
func (testTransportM1) FetchValue(context.Context, NodeID, ValueHash) ([]byte, error) {
	return nil, errors.New("missing")
}
