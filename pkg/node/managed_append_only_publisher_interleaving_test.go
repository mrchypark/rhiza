package node

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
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
				n, peers, makePeer, bucket := newManagedPublisherInterleavingFixture(t, ctx)
				core := n.core
				initial := core.CurrentCluster()
				value, err := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: "before-transition", Statements: []types.SQLStatement{{SQL: "CREATE TABLE checkpoint_rows(id INTEGER PRIMARY KEY)"}, {SQL: "INSERT INTO checkpoint_rows VALUES(1)"}}}})
				if err != nil {
					t.Fatal(err)
				}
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
				var publishedBefore quepaxa.SealedCheckpoint
				if !beforeMembership {
					history, err := core.CheckpointMembership(seal.Index)
					if err != nil {
						t.Fatal(err)
					}
					seal.Membership = &history
					encoded, err := quepaxa.EncodeCheckpointSeal(seal)
					if err != nil {
						t.Fatal(err)
					}
					slot, _, err := core.Propose(ctx, encoded)
					if err != nil {
						t.Fatal("same seal publication before transition:", err)
					}
					if err := n.archive.SyncThrough(ctx, core, slot); err != nil {
						t.Fatal(err)
					}
					publishedBefore, ok, err = core.LatestManagedCheckpointSeal()
					if err != nil || !ok || publishedBefore.DecisionSlot != slot || publishedBefore.ConfigID != 1 {
						t.Fatal("before-transition checkpoint certificate missing", err)
					}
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
				} else {
					encoded, err := quepaxa.EncodeCheckpointSeal(seal)
					if err != nil {
						t.Fatal(err)
					}
					if _, _, err := core.Propose(ctx, encoded); err == nil || !strings.Contains(err.Error(), "managed checkpoint cut and decision configurations differ") {
						t.Fatalf("old-cut proposal was not safely rejected: cut=%d freeze=%d terminal=%d err=%v", cut, freeze, terminal, err)
					}
					latest, found, err := core.LatestManagedCheckpointSeal()
					if err != nil || !found || latest.DecisionSlot != publishedBefore.DecisionSlot || latest.RootHash != publishedBefore.RootHash {
						t.Fatalf("old-cut refusal changed prior certificate: found=%t err=%v", found, err)
					}
					decision, ok := core.CertifiedValue(publishedBefore.DecisionSlot)
					if !ok {
						t.Fatal("before-transition certificate disappeared")
					}
					if err := core.ValidateManagedCheckpointRoot(ctx, quepaxa.ManagedCheckpointCandidate{Seal: publishedBefore.CheckpointSeal, Value: decision.Value, Hash: decision.Hash, DecisionSlot: publishedBefore.DecisionSlot, ConfigID: 1}); err != nil {
						t.Fatal("same seal's pre-transition certificate became invalid:", err)
					}
					provePublisherInterleavingColdRestore(t, ctx, n, bucket, initial, publishedBefore, "before-transition")
				}
				// Keep both original race positions, then prove refusal did not
				// wedge publication or lose the previously committed application data.
				page, _, err := core.DecisionsFrom(2, 128)
				if err != nil {
					t.Fatal(err)
				}
				for _, decision := range page {
					if err := n.material.Apply(ctx, uint64(decision.Slot), decision.Value); err != nil {
						t.Fatal(err)
					}
				}
				freshValue, err := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: "after-transition", SQL: "INSERT INTO checkpoint_rows VALUES(2)"}})
				if err != nil {
					t.Fatal(err)
				}
				freshCut, _, err := core.Propose(ctx, freshValue)
				if err != nil {
					t.Fatal("fresh application proposal after refusal:", err)
				}
				if err := n.material.Apply(ctx, uint64(freshCut), freshValue); err != nil {
					t.Fatal(err)
				}
				seal = publisherInterleavingFreshSeal(t, ctx, n)
				encoded, err := quepaxa.EncodeCheckpointSeal(seal)
				if err != nil {
					t.Fatal(err)
				}
				decisionSlot, _, err := core.Propose(ctx, encoded)
				if err != nil {
					t.Fatal("fresh checkpoint proposal after refusal:", err)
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
					t.Fatal("certified fresh root rejected:", err)
				}
				if _, _, err := n.selectManagedAppendOnlyRoot(ctx); err != nil {
					t.Fatal("fresh selector rejected:", err)
				}
				provePublisherInterleavingColdRestore(t, ctx, n, bucket, initial, selected, "before-transition", "after-transition")
			})
		}
	}
}

func publisherInterleavingFreshSeal(t *testing.T, ctx context.Context, n *Node) quepaxa.CheckpointSeal {
	t.Helper()
	files, cut, release, err := n.material.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	var sources []checkpoint.Source
	for _, file := range files {
		sources = append(sources, checkpoint.Source{Role: string(file.Role), Path: file.Path})
	}
	root, err := n.checkpoints.CreateManagedAppendOnlyCandidate(ctx, sources, cut)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.archive.SyncThrough(ctx, n.core, quepaxa.Slot(cut)); err != nil {
		t.Fatal(err)
	}
	prefix, ok := n.core.PrefixHash(quepaxa.Slot(cut))
	if !ok {
		t.Fatal("fresh prefix missing")
	}
	next, following, err := n.core.CheckpointLeaderOrders(quepaxa.Slot(cut))
	if err != nil {
		t.Fatal(err)
	}
	history, err := n.core.CheckpointMembership(quepaxa.Slot(cut))
	if err != nil {
		t.Fatal(err)
	}
	return quepaxa.CheckpointSeal{ConfigID: n.core.ConfigIDForSlot(quepaxa.Slot(cut) + 1), Index: quepaxa.Slot(cut), RootHash: root.RootHash, StateHash: root.Hash, PrefixHash: prefix, NextLeaderOrder: next, FollowingLeaderOrder: following, Membership: &history}
}

func provePublisherInterleavingColdRestore(t *testing.T, ctx context.Context, n *Node, bucket objstore.Bucket, initial quepaxa.Cluster, selected quepaxa.SealedCheckpoint, ids ...string) {
	t.Helper()
	// Independent managers/observer have no source Core or warm archive state.
	archive, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, "publisher-interleaving", 1, types.ValidateManagedGraphExecutionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if err := archive.Load(ctx); err != nil {
		t.Fatal(err)
	}
	page, _, err := archive.DecisionsFrom(ctx, selected.DecisionSlot, 1)
	if err != nil || len(page) != 1 || page[0].Slot != selected.DecisionSlot {
		t.Fatalf("cold archive lacks exact checkpoint decision: len=%d err=%v", len(page), err)
	}
	manager, err := checkpoint.NewAppendOnlyManagerForPolicy(bucket, "publisher-interleaving", t.TempDir(), sqlpolicy.ManagedGraphRequestMaterializationPolicy, 1)
	if err != nil {
		t.Fatal(err)
	}
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	observer, err := quepaxa.NewObserver(quepaxa.Config{NodeID: "cold-observer", Cluster: initial, WAL: wal, EnableReconfiguration: true, ValidateValue: types.ValidateManagedGraphExecutionPolicy})
	if err != nil {
		t.Fatal(err)
	}
	observer.SetCheckpointValidator(func(ctx context.Context, seal quepaxa.CheckpointSeal) error {
		return manager.Verify(ctx, uint64(seal.Index), seal.RootHash, seal.StateHash)
	})
	if err := observer.RestoreCheckpointBase(ctx, selected.CheckpointSeal, page[0]); err != nil {
		t.Fatal("independent cold observer rejected checkpoint:", err)
	}
	if observer.ConfigID() != selected.ConfigID || observer.Tip() != selected.Index {
		t.Fatal("cold observer did not restore exact cut membership")
	}
	files, err := manager.DownloadRootFiles(ctx, uint64(selected.Index), selected.RootHash, t.TempDir())
	if err != nil {
		t.Fatal("download cold checkpoint files:", err)
	}
	cold, err := materializer.OpenManagedSQLKVGraphWithAppendOnlyOriginals(filepath.Join(t.TempDir(), "sqlite.db"), 1, types.DefaultIdempotencyWindowSlots)
	if err != nil {
		t.Fatal(err)
	}
	defer cold.Close()
	if err := cold.RestoreCheckpoint(ctx, checkpointMaterializerFiles(files)); err != nil {
		t.Fatal("cold application checkpoint restore:", err)
	}
	if cold.Tip() != uint64(selected.Index) {
		t.Fatal("cold application restored wrong tip")
	}
	wantRows := make([][]any, len(ids))
	for i, id := range ids {
		wantRows[i] = []any{int64(i + 1)}
		want, found, err := n.material.MutationReceipt(ctx, types.MutationSQL, id)
		if err != nil || !found || want.Status != types.MutationCommitted || want.ErrorCode != "" || want.RowsAffected != 1 || want.Slot == 0 || want.Slot > uint64(selected.Index) {
			t.Fatalf("missing committed source receipt: id=%s receipt=%+v err=%v", id, want, err)
		}
		got, found, err := cold.MutationReceipt(ctx, types.MutationSQL, id)
		if err != nil || !found || got != want {
			t.Fatalf("cold receipt changed: id=%s receipt=%+v err=%v", id, got, err)
		}
	}
	for _, application := range []*materializer.Materializer{n.material, cold} {
		result, err := application.QueryResult(ctx, "SELECT id FROM checkpoint_rows ORDER BY id", nil)
		if err != nil || !reflect.DeepEqual(result.Rows, wantRows) {
			t.Fatalf("committed rows changed across cold restore: %+v %v", result, err)
		}
	}
}

func newManagedPublisherInterleavingFixture(t *testing.T, ctx context.Context) (*Node, graphReviewTransport, func(quepaxa.NodeID, bool) *quepaxa.Core, objstore.Bucket) {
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
	return n, peers, makePeer, bucket
}
