package node

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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

// Execute the publisher's snapshot/history/proposal APIs in a fixed order;
// this does not invoke the admitted Host publisher or install a new hook.
func TestManagedAppendOnlyPublisherMembershipInterleavings(t *testing.T) {
	for _, add := range []bool{false, true} {
		for _, beforeMembership := range []bool{false, true} {
			t.Run(fmt.Sprintf("add=%t/before-membership=%t", add, beforeMembership), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				n, peers, makePeer := newManagedPublisherInterleavingFixture(t, ctx)
				core := n.core
				initial := core.CurrentCluster()
				value := types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{1})
				if _, _, err := core.Propose(ctx, value); err != nil {
					t.Fatal(err)
				}
				if err := n.material.Apply(ctx, 1, value); err != nil {
					t.Fatal(err)
				}
				files, cut, release, err := n.material.CheckpointFilesAt(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer release()
				if cut != 1 {
					t.Fatalf("snapshot cut=%d", cut)
				}
				var sources []checkpoint.Source
				for _, file := range files {
					sources = append(sources, checkpoint.Source{Role: string(file.Role), Path: file.Path})
				}
				root, err := n.checkpoints.CreateManagedAppendOnlyCandidate(ctx, sources, cut)
				if err != nil {
					t.Fatal(err)
				}
				if err := n.archive.SyncThrough(ctx, core, quepaxa.Slot(cut)); err != nil {
					t.Fatal(err)
				}
				prefix, ok := core.PrefixHash(quepaxa.Slot(cut))
				if !ok {
					t.Fatal("snapshot prefix absent")
				}
				next, following, err := core.CheckpointLeaderOrders(quepaxa.Slot(cut))
				if err != nil {
					t.Fatal(err)
				}
				seal := quepaxa.CheckpointSeal{ConfigID: core.ConfigIDForSlot(quepaxa.Slot(cut)), Index: quepaxa.Slot(cut), RootHash: root.RootHash, StateHash: root.Hash, PrefixHash: prefix, NextLeaderOrder: next, FollowingLeaderOrder: following}
				if !beforeMembership {
					history, err := core.CheckpointMembership(seal.Index)
					if err != nil {
						t.Fatal(err)
					}
					seal.Membership = &history
				}
				target := quepaxa.Cluster{ConfigID: 2, Members: initial.Members[:2]}
				if add {
					learner := makePeer("n4", true)
					page, _, err := core.DecisionsFrom(1, 128)
					if err != nil {
						t.Fatal(err)
					}
					if err := learner.AcceptCertifiedValues(page); err != nil {
						t.Fatal(err)
					}
					peers["n4"] = learner
					target.Members = append(append([]quepaxa.Member(nil), initial.Members...), quepaxa.Member{ID: "n4", WALIdentity: learner.WALIdentity()})
				}
				freeze, err := core.BeginReconfiguration(ctx, target)
				if err != nil {
					t.Fatal(err)
				}
				if err := core.FinishReconfiguration(ctx); err != nil {
					t.Fatal(err)
				}
				terminal := core.Tip()
				if core.CurrentCluster().ConfigID != 2 || seal.ConfigID != 1 || core.ConfigIDForSlot(seal.Index+1) != 1 {
					t.Fatal("fixture did not preserve the old cut epoch")
				}
				if beforeMembership {
					_, err := core.CheckpointMembership(seal.Index)
					if err == nil {
						t.Fatal("publisher accepted history after a transition beyond its fixed cut")
					}
					if _, found, err := core.LatestManagedCheckpointSeal(); err != nil || found {
						t.Fatalf("refusal certified a QCKP: found=%t err=%v", found, err)
					}
					t.Logf("cut=%d freeze=%d terminal=%d cut_config=%d current_config=2 membership_read_refused=%v", cut, freeze, terminal, seal.ConfigID, err)
					return
				}
				encoded, err := quepaxa.EncodeCheckpointSeal(seal)
				if err != nil {
					t.Fatal(err)
				}
				decisionSlot, _, err := core.Propose(ctx, encoded)
				if err != nil {
					t.Fatalf("old-cut proposal after transition: cut=%d freeze=%d terminal=%d config=%d err=%v", cut, freeze, terminal, seal.ConfigID, err)
				}
				if err := n.archive.SyncThrough(ctx, core, decisionSlot); err != nil {
					t.Fatal(err)
				}
				selected, found, err := core.LatestManagedCheckpointSeal()
				if err != nil || !found || selected.Index != seal.Index || selected.DecisionSlot != decisionSlot {
					t.Fatalf("selected=%+v found=%t err=%v", selected, found, err)
				}
				decision, ok := core.CertifiedValue(decisionSlot)
				if !ok {
					t.Fatal("QCKP certificate absent")
				}
				if err := core.ValidateManagedCheckpointRoot(ctx, quepaxa.ManagedCheckpointCandidate{Seal: selected.CheckpointSeal, Value: decision.Value, Hash: decision.Hash, DecisionSlot: decisionSlot, ConfigID: core.ConfigIDForSlot(decisionSlot)}); err != nil {
					t.Fatal("certified old-cut root rejected:", err)
				}
				if _, _, err := n.selectManagedAppendOnlyRoot(ctx); err != nil {
					t.Fatal("old-cut selector rejected:", err)
				}
				t.Logf("cut=%d freeze=%d terminal=%d decision=%d cut_config=%d certificate_config=%d membership_transitions=%d root_verified=true archive_verified=true", cut, freeze, terminal, decisionSlot, seal.ConfigID, core.ConfigIDForSlot(decisionSlot), len(seal.Membership.Transitions))
			})
		}
	}
}

func newManagedPublisherInterleavingFixture(t *testing.T, ctx context.Context) (*Node, graphReviewTransport, func(quepaxa.NodeID, bool) *quepaxa.Core) {
	t.Helper()
	bucket := objstore.NewInMemBucket()
	t.Cleanup(func() { _ = bucket.Close() })
	manager, err := checkpoint.NewAppendOnlyManagerForPolicy(bucket, "publisher-interleaving", t.TempDir(), sqlpolicy.ManagedGraphRequestMaterializationPolicy, 1)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, "publisher-interleaving", 1, types.ValidateManagedGraphExecutionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(archive.Close)
	archive.SetGroupDelay(0)
	if err := archive.Load(ctx); err != nil {
		t.Fatal(err)
	}
	cluster := quepaxa.Cluster{ConfigID: 1}
	for _, id := range []quepaxa.NodeID{"n1", "n2", "n3"} {
		nonce := sha256.Sum256([]byte(id))
		cluster.Members = append(cluster.Members, quepaxa.Member{ID: id, WALIdentity: hex.EncodeToString(nonce[:])})
	}
	n := New(&types.ExecutionConfig{NodeID: "n1", DataDir: t.TempDir(), Members: cluster.Members, EnableReconfiguration: true})
	n.managedStartup = &ManagedStartupConfig{expectedPolicy: sqlpolicy.ManagedGraphRequestMaterializationPolicy, Identity: ManagedStartupIdentity{ApplicationProtocol: sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol}}
	n.checkpoints, n.archive = manager, archive
	peers := graphReviewTransport{}
	makePeer := func(id quepaxa.NodeID, learner bool) *quepaxa.Core {
		wal, err := qlog.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wal.Close() })
		nonce := sha256.Sum256([]byte(id))
		if err := wal.BindIdentity(nonce[:]); err != nil {
			t.Fatal(err)
		}
		config := quepaxa.Config{NodeID: id, Cluster: cluster, WAL: wal, Transport: peers, EnableReconfiguration: true, ValidateValue: types.ValidateManagedGraphExecutionPolicy, ReconfigurationAdmission: func(context.Context, quepaxa.Cluster, quepaxa.Slot, [32]byte) error { return nil }, ManagedAppendOnly: &quepaxa.ManagedAppendOnlyConfig{Binding: quepaxa.ManagedAppendOnlyBinding{ApplicationProtocol: sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol, BootstrapPlanDigest: fmt.Sprintf("%064x", 1), MemberConfigDigest: fmt.Sprintf("%064x", 2), WALIdentity: nonce}, Verify: n.verifyManagedAppendOnlyCandidate}}
		constructor := quepaxa.New
		if learner {
			constructor = quepaxa.NewLearner
		}
		peer, err := constructor(config)
		if err != nil {
			t.Fatal(err)
		}
		peer.SetCheckpointValidator(func(ctx context.Context, seal quepaxa.CheckpointSeal) error {
			return manager.Verify(ctx, uint64(seal.Index), seal.RootHash, seal.StateHash)
		})
		return peer
	}
	for _, member := range cluster.Members {
		peers[member.ID] = makePeer(member.ID, false)
	}
	n.core = peers["n1"]
	n.material, err = materializer.OpenManagedSQLKVGraphWithAppendOnlyOriginals(filepath.Join(t.TempDir(), "sqlite.db"), 1, types.DefaultIdempotencyWindowSlots)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.material.Close() })
	return n, peers, makePeer
}
