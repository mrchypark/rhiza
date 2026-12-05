package node

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

func TestManagedAppendOnlyArchiveMembershipAfterTransitions(t *testing.T) {
	for _, count := range []int{0, 1, 2} {
		t.Run(fmt.Sprint(count), func(t *testing.T) { testManagedAppendOnlyArchiveMembership(t, count) })
	}
}

func managedAppendOnlyMembershipCores(t *testing.T) graphReviewTransport {
	t.Helper()
	peers := graphReviewTransport{}
	bootstrapMembers := []quepaxa.Member{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}}
	for _, member := range bootstrapMembers {
		wal, err := qlog.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wal.Close() })
		peer, err := quepaxa.New(quepaxa.Config{NodeID: member.ID, Cluster: quepaxa.Cluster{ConfigID: 1, Members: bootstrapMembers}, WAL: wal, Transport: peers, EnableReconfiguration: true, ValidateValue: types.ValidateManagedGraphExecutionPolicy, ReconfigurationAdmission: func(context.Context, quepaxa.Cluster, quepaxa.Slot, [32]byte) error { return nil }})
		if err != nil {
			t.Fatal(err)
		}
		peers[member.ID] = peer
	}
	return peers
}

func testManagedAppendOnlyArchiveMembership(t *testing.T, count int) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bucket := objstore.NewInMemBucket()
	t.Cleanup(func() { _ = bucket.Close() })
	cp, err := checkpoint.NewAppendOnlyManagerForPolicy(bucket, "membership", t.TempDir(), sqlpolicy.ManagedGraphRequestMaterializationPolicy, 1)
	if err != nil {
		t.Fatal(err)
	}
	peers := managedAppendOnlyMembershipCores(t)
	core := peers["n1"]
	bootstrap := core.CurrentCluster()
	for _, target := range ([]quepaxa.Cluster{
		{ConfigID: 2, Members: bootstrap.Members[:2]},
		{ConfigID: 3, Members: bootstrap.Members[:1]},
	})[:count] {
		if _, err := core.BeginReconfiguration(ctx, target); err != nil {
			t.Fatal(err)
		}
		if err := core.FinishReconfiguration(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := core.Propose(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{1})); err != nil {
		t.Fatal(err)
	}
	cut := core.Tip()
	history, err := core.CheckpointMembership(cut)
	if err != nil {
		t.Fatal(err)
	}
	prefix, _ := core.PrefixHash(cut)
	next, following, err := core.CheckpointLeaderOrders(cut)
	if err != nil {
		t.Fatal(err)
	}
	mat, err := materializer.OpenManagedSQLKVGraphWithAppendOnlyOriginals(filepath.Join(t.TempDir(), "sqlite.db"), 1, types.DefaultIdempotencyWindowSlots)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mat.Close() })
	decisions, _, err := core.DecisionsFrom(1, 128)
	if err != nil {
		t.Fatal(err)
	}
	if err := mat.ApplyBatch(ctx, decisions); err != nil {
		t.Fatal(err)
	}
	files, _, release, err := mat.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	var sources []checkpoint.Source
	for _, f := range files {
		sources = append(sources, checkpoint.Source{Role: string(f.Role), Path: f.Path})
	}
	root, err := cp.CreateManagedAppendOnlyCandidate(ctx, sources, uint64(cut))
	if err != nil {
		t.Fatal(err)
	}
	seal := quepaxa.CheckpointSeal{ConfigID: uint(count + 1), Index: cut, RootHash: root.RootHash, StateHash: root.Hash, PrefixHash: prefix, NextLeaderOrder: next, FollowingLeaderOrder: following, Membership: &history}
	encoded, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}
	seal, _, err = quepaxa.DecodeCheckpointSeal(encoded)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, "membership", 1, types.ValidateManagedGraphExecutionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(archive.Close)
	archive.SetGroupDelay(0)
	if err := archive.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if err := archive.SyncThrough(ctx, core, cut); err != nil {
		t.Fatal(err)
	}
	n := New(&types.ExecutionConfig{NodeID: "learner", DataDir: t.TempDir(), Members: bootstrap.Members, EnableReconfiguration: true})
	n.managedStartup = &ManagedStartupConfig{expectedPolicy: sqlpolicy.ManagedGraphRequestMaterializationPolicy, Identity: ManagedStartupIdentity{ApplicationProtocol: sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol}}
	n.archive = archive
	n.checkpoints = cp
	n.core = core
	if err := n.verifyManagedAppendOnlyCandidate(ctx, quepaxa.ManagedCheckpointCandidate{Seal: seal, DecisionSlot: seal.Index + 1}); err != nil {
		t.Fatal("current voter candidate:", err)
	}
	if err := n.verifyManagedAppendOnlyArchiveHistory(ctx, seal, seal.Index+1); err != nil {
		t.Fatal(err)
	}
	for _, peer := range peers {
		if !peer.IsVoter() {
			continue
		}
		peer.SetCheckpointValidator(func(ctx context.Context, seal quepaxa.CheckpointSeal) error {
			return cp.Verify(ctx, uint64(seal.Index), seal.RootHash, seal.StateHash)
		})
		if err := peer.PrepareCheckpoint(ctx, seal); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := core.Propose(ctx, encoded); err != nil {
		t.Fatal(err)
	}
	decision, ok := core.CertifiedValue(core.Tip())
	if !ok {
		t.Fatal("checkpoint decision absent")
	}
	if err := archive.SyncThrough(ctx, core, core.Tip()); err != nil {
		t.Fatal(err)
	}
	if count == 0 {
		members := append([]quepaxa.Member(nil), bootstrap.Members...)
		for _, id := range []quepaxa.NodeID{"n4", "n5"} {
			wal, err := qlog.Open(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = wal.Close() })
			added, err := quepaxa.NewLearner(quepaxa.Config{NodeID: id, Cluster: bootstrap, WAL: wal, Transport: peers, EnableReconfiguration: true, ValidateValue: types.ValidateManagedGraphExecutionPolicy})
			if err != nil {
				t.Fatal(err)
			}
			prefix, _, err := core.DecisionsFrom(1, 128)
			if err != nil {
				t.Fatal(err)
			}
			added.SetCheckpointValidator(func(ctx context.Context, seal quepaxa.CheckpointSeal) error {
				return cp.Verify(ctx, uint64(seal.Index), seal.RootHash, seal.StateHash)
			})
			if err := added.AcceptCertifiedValues(prefix); err != nil {
				t.Fatal(err)
			}
			peers[id] = added
			members = append(members, quepaxa.Member{ID: id, WALIdentity: added.WALIdentity()})
			if _, err := core.BeginReconfiguration(ctx, quepaxa.Cluster{ConfigID: core.CurrentCluster().ConfigID + 1, Members: members}); err != nil {
				t.Fatal(err)
			}
			if err := core.FinishReconfiguration(ctx); err != nil {
				t.Fatal(err)
			}
		}
		for i := 0; i < 2; i++ {
			members = members[:len(members)-1]
			if _, err := core.BeginReconfiguration(ctx, quepaxa.Cluster{ConfigID: core.CurrentCluster().ConfigID + 1, Members: members}); err != nil {
				t.Fatal(err)
			}
			if err := core.FinishReconfiguration(ctx); err != nil {
				t.Fatal(err)
			}
		}
		wal, err := qlog.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wal.Close() })
		learner, err := quepaxa.NewLearner(quepaxa.Config{NodeID: "learner", Cluster: bootstrap, WAL: wal, Transport: peers, EnableReconfiguration: true, ValidateValue: types.ValidateManagedGraphExecutionPolicy})
		if err != nil {
			t.Fatal(err)
		}
		learner.SetCheckpointValidator(func(ctx context.Context, seal quepaxa.CheckpointSeal) error {
			return cp.Verify(ctx, uint64(seal.Index), seal.RootHash, seal.StateHash)
		})
		prefix, _, err := core.DecisionsFrom(1, 128)
		if err != nil {
			t.Fatal(err)
		}
		if err := learner.AcceptCertifiedValues(prefix); err != nil {
			t.Fatal(err)
		}
		if learner.IsVoter() || learner.CurrentCluster().ConfigID != 5 {
			t.Fatalf("learner role/config: voter=%t config=%d", learner.IsVoter(), learner.CurrentCluster().ConfigID)
		}
		n.core = learner
		if err := n.verifyManagedAppendOnlyLocalHistory(seal); err == nil {
			t.Fatal("fixture did not require archive fallback for the old cut")
		}
		if err := archive.SyncThrough(ctx, core, core.Tip()); err != nil {
			t.Fatal(err)
		}
		if err := n.verifyManagedAppendOnlyCandidate(ctx, quepaxa.ManagedCheckpointCandidate{Seal: seal, DecisionSlot: decision.Slot}); err != nil {
			t.Fatal("old cut with config 5 learner:", err)
		}
	}
	if err := archive.TrimThrough(ctx, quepaxa.SealedCheckpoint{CheckpointSeal: seal, DecisionSlot: decision.Slot}, decision); err != nil {
		t.Fatal(err)
	}
	if err := n.verifyManagedAppendOnlyArchiveHistory(ctx, seal, decision.Slot); err != nil {
		t.Fatal("trimmed archive:", err)
	}
}
