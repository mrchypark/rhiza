package node

import (
	"context"
	"crypto/sha256"
	"strings"
	"sync"
	"testing"
	"time"

	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func TestTerminalDrainRefusesConcurrentMembershipWork(t *testing.T) {
	n := New(&types.ExecutionConfig{ClusterID: "drain-cluster", NodeID: "n1"})
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := wal.BindIdentity([]byte("01234567890123456789012345678901")); err != nil {
		t.Fatal(err)
	}
	core, err := quepaxa.New(quepaxa.Config{
		NodeID:  "n1",
		Cluster: quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{{ID: "n1"}}},
		WAL:     wal,
	})
	if err != nil {
		t.Fatal(err)
	}
	bucket, err := objectstore.NewBucket(objectstore.Config{
		Provider:      objectstore.ProviderFilesystem,
		FilesystemDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	n.wal, n.core, n.bucket = wal, core, bucket
	n.opened.Store(true)
	defer n.Shutdown()

	expected := network.TerminalDrainRequest{
		ClusterID:   "drain-cluster",
		NodeID:      "n1",
		WALIdentity: n.core.WALIdentity(),
	}

	// Simulate an in-flight managed membership operation holding membershipWorkMu.RLock().
	n.membershipWorkMu.RLock()
	result, err := n.TerminalDrain(context.Background(), expected)
	if err == nil || !strings.Contains(err.Error(), "membership work") || result.StorageKnown {
		n.membershipWorkMu.RUnlock()
		t.Fatalf("expected TerminalDrain to refuse while membershipWorkMu is read-locked, got result=%+v err=%v", result, err)
	}
	if !n.opened.Load() || n.bucket == nil || n.core == nil {
		n.membershipWorkMu.RUnlock()
		t.Fatal("refused TerminalDrain mutated live node state")
	}
	n.membershipWorkMu.RUnlock()

	// Once membership work finishes, TerminalDrain must succeed cleanly.
	result, err = n.TerminalDrain(context.Background(), expected)
	if err != nil || !result.StorageKnown {
		t.Fatalf("TerminalDrain after membership release failed: result=%+v err=%v", result, err)
	}
}

func TestCoreAndStorageTuningConcurrentRaceFree(t *testing.T) {
	t.Cleanup(func() {
		_ = recovery.ConfigureTuning(recovery.Tuning{
			ArchiveSyncTimeout: 5 * time.Minute,
			ForkLeaseDuration:  10 * time.Minute,
		})
		_ = quepaxa.ConfigureTuning(quepaxa.Tuning{
			MaxRetainedDecisionSlots: quepaxa.DefaultMaxRetainedDecisionSlots,
			FrozenRecoveryTimeout:    500 * time.Millisecond,
		})
		_ = qlog.ConfigureDefaultSegmentMaxBytes(64 * 1024 * 1024)
	})

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := range 25 {
				_ = recovery.ConfigureTuning(recovery.Tuning{
					ArchiveSyncTimeout: time.Duration(30+j%5) * time.Second,
					ForkLeaseDuration:  time.Duration(60+j%5) * time.Second,
				})
				_ = quepaxa.ConfigureTuning(quepaxa.Tuning{
					MaxRetainedDecisionSlots: 1024 + (i+j)%128,
					FrozenRecoveryTimeout:    time.Duration(100+j%50) * time.Millisecond,
				})
				_ = qlog.ConfigureDefaultSegmentMaxBytes(int64(1<<20) + int64((i+j)%4)*65536)
			}
		}(i)
	}
	wg.Wait()
}

func TestVerifiedCompactedAppendOnlySealAndAdoptedWALBase(t *testing.T) {
	walDir := t.TempDir()
	wal, err := qlog.Open(walDir)
	if err != nil {
		t.Fatal(err)
	}
	var walID [32]byte
	copy(walID[:], []byte("01234567890123456789012345678901"))
	if err := wal.BindIdentity(walID[:]); err != nil {
		_ = wal.Close()
		t.Fatal(err)
	}
	cluster := quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{{ID: "n1"}}}
	core, err := quepaxa.New(quepaxa.Config{
		NodeID:  "n1",
		Cluster: cluster,
		WAL:     wal,
		ManagedAppendOnly: &quepaxa.ManagedAppendOnlyConfig{
			Binding: quepaxa.ManagedAppendOnlyBinding{
				ApplicationProtocol: "rhiza-managed-request-append-only/v1",
				Generation:          0,
				WALIdentity:         walID,
				BootstrapPlanDigest: strings.Repeat("a", 64),
				MemberConfigDigest:  strings.Repeat("b", 64),
			},
			Verify: func(context.Context, quepaxa.ManagedCheckpointCandidate) error { return nil },
		},
	})
	if err != nil {
		_ = wal.Close()
		t.Fatal(err)
	}
	ctx := context.Background()
	for i := 1; i <= 4; i++ {
		if _, _, err := core.Propose(ctx, []byte("CREATE TABLE IF NOT EXISTS t(id INT)")); err != nil {
			_ = wal.Close()
			t.Fatal(err)
		}
	}
	// Record initial preparedAdoption at tip=2 (BaseSeal == nil).
	adoptPrefix, ok := core.PrefixHash(2)
	if !ok {
		_ = wal.Close()
		t.Fatal("missing prefix hash at slot 2")
	}
	membership, err := core.MembershipHistory()
	if err != nil {
		_ = wal.Close()
		t.Fatal(err)
	}
	adoption := preparedAdoption{
		WALIdentity: core.WALIdentity(),
		Tip:         2,
		PrefixHash:  adoptPrefix,
		Membership:  &membership,
	}

	// Certify a QCKP at slot 4 (beyond adoption.Tip=2) and locally compact through slot 4.
	prefix4, ok := core.PrefixHash(4)
	if !ok {
		_ = wal.Close()
		t.Fatal("missing prefix hash at slot 4")
	}
	next, following, err := core.CheckpointLeaderOrders(4)
	if err != nil {
		_ = wal.Close()
		t.Fatal(err)
	}
	rootHash := sha256.Sum256([]byte("qckp-root-4"))
	stateHash := sha256.Sum256([]byte("qckp-state-4"))
	seal := quepaxa.CheckpointSeal{
		ConfigID:             1,
		Index:                4,
		RootHash:             rootHash,
		StateHash:            stateHash,
		PrefixHash:           prefix4,
		NextLeaderOrder:      next,
		FollowingLeaderOrder: following,
	}
	encodedSeal, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		_ = wal.Close()
		t.Fatal(err)
	}
	if _, _, err := core.Propose(ctx, encodedSeal); err != nil {
		_ = wal.Close()
		t.Fatal(err)
	}
	if err := core.CompactManagedThrough(4, rootHash); err != nil {
		_ = wal.Close()
		t.Fatalf("CompactManagedThrough: %v", err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen read-only as startup verification does after pod restart.
	roWAL, err := qlog.OpenReadOnly(walDir)
	if err != nil {
		t.Fatal(err)
	}
	defer roWAL.Close()
	roCore, err := quepaxa.NewObserver(quepaxa.Config{
		NodeID:  "managed-adoption-verifier",
		Cluster: cluster,
		WAL:     roWAL,
	})
	if err != nil {
		t.Fatal(err)
	}
	if roCore.CompactionFloor() != 4 {
		t.Fatalf("reopened compaction floor = %d, want 4", roCore.CompactionFloor())
	}
	gotSeal, gotDecision, sealedOK := verifiedCompactedAppendOnlySeal(roCore)
	if !sealedOK || gotSeal.Index != 4 || gotSeal.RootHash != rootHash || gotDecision.Slot <= 4 {
		t.Fatalf("verifiedCompactedAppendOnlySeal failed: ok=%v seal=%+v decisionSlot=%d", sealedOK, gotSeal, gotDecision.Slot)
	}
	// Non-append-only mode must still reject an unrecorded compacted floor.
	if err := verifyAdoptedWALBase(roCore, adoption, false); err == nil {
		t.Fatal("expected verifyAdoptedWALBase(allowManagedCompaction=false) to reject compacted floor")
	}
	// Managed append-only mode must accept the certified compacted floor even past adoption.Tip=2.
	if err := verifyAdoptedWALBase(roCore, adoption, true); err != nil {
		t.Fatalf("expected verifyAdoptedWALBase(allowManagedCompaction=true) to accept compacted floor, got: %v", err)
	}
}
