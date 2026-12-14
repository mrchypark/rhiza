package node

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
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

func managedAppendOnlyMembershipCores(t testing.TB) graphReviewTransport {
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

func TestManagedGraphAnchoredHistoryBeforeFirstTargetCheckpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	peers := managedAppendOnlyMembershipCores(t)
	core := peers["n1"]
	bootstrap := core.CurrentCluster()
	b := quepaxa.FencedGenerationBase{ConfigID: 1, Index: 4, RootHash: [32]byte{1}, PrefixHash: [32]byte{2}, AnchorHash: [32]byte{3}}
	for _, peer := range peers {
		if err := peer.InstallFencedGenerationBase(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	bucket := objstore.NewInMemBucket()
	t.Cleanup(func() { _ = bucket.Close() })
	archive, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, "anchored", 1, types.ValidateManagedGraphExecutionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(archive.Close)
	if err := archive.InitializeFencedGeneration(ctx, b.Index, b.PrefixHash, b.AnchorHash); err != nil {
		t.Fatal(err)
	}
	if _, err := core.BeginReconfiguration(ctx, quepaxa.Cluster{ConfigID: 2, Members: bootstrap.Members[:2]}); err != nil {
		t.Fatal(err)
	}
	if err := core.FinishReconfiguration(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := core.Propose(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{1})); err != nil {
		t.Fatal(err)
	}
	tip := core.Tip()
	prefix, ok := core.PrefixHash(tip)
	if !ok || core.ConfigID() != 2 || core.ConfigIDForSlot(b.Index+1) != 1 {
		t.Fatal("missing certified transition")
	}
	if err := archive.SyncThrough(ctx, core, tip); err != nil {
		t.Fatal(err)
	}
	n := New(&types.ExecutionConfig{NodeID: "n1", DataDir: t.TempDir(), Members: bootstrap.Members, EnableReconfiguration: true})
	n.archive, n.core = archive, core
	n.managedStartup = &ManagedStartupConfig{ExperimentalGenerationGuard: true, RecoveryAnchorHash: b.AnchorHash, recoveryBase: b,
		expectedPolicy: sqlpolicy.ManagedGraphRequestMaterializationPolicy, Identity: ManagedStartupIdentity{ApplicationProtocol: sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol}}
	if err := n.checkGraphGenerationCut(core, tip, prefix); err != nil {
		t.Fatal(err)
	}
	history, err := core.CheckpointMembership(tip)
	if err != nil {
		t.Fatal(err)
	}
	next, following, err := core.CheckpointLeaderOrders(tip)
	if err != nil {
		t.Fatal(err)
	}
	seal := quepaxa.CheckpointSeal{ConfigID: 2, Index: tip, RootHash: [32]byte{4}, StateHash: [32]byte{5}, PrefixHash: prefix,
		GenerationAnchorHash: b.AnchorHash, Membership: &history, NextLeaderOrder: next, FollowingLeaderOrder: following}
	if err := n.verifyManagedAppendOnlyArchiveHistory(ctx, seal, tip+1); err != nil {
		t.Fatal(err)
	}
	n.managedStartup.recoveryBase.ConfigID = 2
	if err := n.checkGraphGenerationCut(core, tip, prefix); err == nil {
		t.Fatal("accepted current config as bootstrap")
	}
	n.managedStartup.recoveryBase = b
	seal.GenerationAnchorHash[0] ^= 1
	if err := n.verifyManagedAppendOnlyArchiveHistory(ctx, seal, tip+1); err == nil {
		t.Fatal("accepted unrelated generation")
	}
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
	t.Run("alternate-terminal-proof", func(t *testing.T) {
		if len(history.Transitions) == 0 {
			t.Skip("requires a real certified transition")
		}
		terminal := history.Transitions[len(history.Transitions)-1].Terminal
		alternate := terminal
		var certificate map[string]json.RawMessage
		if err := json.Unmarshal(terminal.Certificate, &certificate); err != nil {
			t.Fatal(err)
		}
		var summaries []json.RawMessage
		if err := json.Unmarshal(certificate["summaries"], &summaries); err != nil || len(summaries) < 2 {
			t.Fatalf("actual quorum summaries unavailable: count=%d err=%v", len(summaries), err)
		}
		for i, j := 0, len(summaries)-1; i < j; i, j = i+1, j-1 {
			summaries[i], summaries[j] = summaries[j], summaries[i]
		}
		var err error
		reordered, err := json.Marshal(summaries)
		if err != nil {
			t.Fatal(err)
		}
		alternate.Certificate = bytes.Replace(terminal.Certificate, certificate["summaries"], reordered, 1)
		if bytes.Equal(terminal.Certificate, alternate.Certificate) || terminal.Slot != alternate.Slot || terminal.Hash != alternate.Hash || !bytes.Equal(terminal.Value, alternate.Value) {
			t.Fatal("certificate permutation changed the decision or did not change proof bytes")
		}
		if err := core.ValidateCertifiedValue(ctx, terminal); err != nil {
			t.Fatal("original Terminal proof:", err)
		}
		if err := core.ValidateCertifiedValue(ctx, alternate); err != nil {
			t.Fatal("alternate Terminal proof:", err)
		}
		if err := core.ValidateCheckpointBase(ctx, seal, decision); err != nil {
			t.Fatal("original seal proof:", err)
		}
		publisher, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, "membership-alternate", 1, types.ValidateManagedGraphExecutionPolicy)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(publisher.Close)
		publisher.SetGroupDelay(0)
		if err := publisher.Load(ctx); err != nil {
			t.Fatal(err)
		}
		if err := publisher.SyncThrough(ctx, managedAppendOnlyCertificateSource{Core: core, decision: alternate}, decision.Slot); err != nil {
			t.Fatal(err)
		}
		reader, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, "membership-alternate", 1, types.ValidateManagedGraphExecutionPolicy)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(reader.Close)
		if err := reader.Load(ctx); err != nil {
			t.Fatal(err)
		}
		page, tip, err := reader.DecisionsFrom(ctx, 1, int(seal.Index))
		if err != nil || tip < decision.Slot || len(page) != int(seal.Index) {
			t.Fatalf("cold prefix: items=%d tip=%d err=%v", len(page), tip, err)
		}
		wal, err := qlog.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wal.Close() })
		observer, err := quepaxa.NewObserver(quepaxa.Config{NodeID: "alternate-proof-observer", Cluster: bootstrap, WAL: wal, EnableReconfiguration: true, ValidateValue: types.ValidateManagedGraphExecutionPolicy})
		if err != nil {
			t.Fatal(err)
		}
		if err := observer.AcceptCertifiedValues(page); err != nil {
			t.Fatal("alternate archive proof:", err)
		}
		actual, err := observer.CheckpointMembership(seal.Index)
		if err != nil {
			t.Fatal(err)
		}
		actualPrefix, ok := observer.PrefixHash(seal.Index)
		if !ok || actualPrefix != seal.PrefixHash || observer.ConfigIDForSlot(seal.Index+1) != seal.ConfigID {
			t.Fatal("alternate proof changed prefix or cut config")
		}
		actualNext, actualFollowing, err := observer.CheckpointLeaderOrders(seal.Index)
		if err != nil || !reflect.DeepEqual(actualNext, seal.NextLeaderOrder) || !reflect.DeepEqual(actualFollowing, seal.FollowingLeaderOrder) {
			t.Fatal("alternate proof changed leader orders:", err)
		}
		last := len(actual.Transitions) - 1
		if last < 0 || !bytes.Equal(actual.Transitions[last].Terminal.Certificate, alternate.Certificate) {
			t.Fatal("alternate archive did not retain reordered proof")
		}
		actual.Transitions[last].Terminal.Certificate = terminal.Certificate
		if !reflect.DeepEqual(actual, *seal.Membership) {
			t.Fatal("membership differs in more than the Terminal certificate")
		}
		n.core = observer
		defer func() { n.core = core }()
		if err := n.verifyManagedAppendOnlyLocalHistory(ctx, seal); err != nil {
			t.Fatal("valid alternate local history:", err)
		}
		n.archive = reader
		defer func() { n.archive = archive }()
		err = n.verifyManagedAppendOnlyArchiveHistory(ctx, seal, decision.Slot)
		if err != nil {
			t.Fatalf("valid alternate archive history rejected: %v", err)
		}
		t.Logf("both_terminal_proofs_valid=true seal_base_valid=true cold_archive_prefix_valid=true slot=%d cut=%d seal_decision=%d config=%d same_slot_hash_value=true same_quorum_set=true only_terminal_certificate_order_diff=true final_error=%v", terminal.Slot, seal.Index, decision.Slot, seal.ConfigID, err)
	})
	if count == 0 {
		// Each consensus round owns its setup budget; it must not consume the
		// later archive verification's cancellation lifetime.
		reconfigure := func(target quepaxa.Cluster) {
			t.Helper()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if _, err := core.BeginReconfiguration(ctx, target); err != nil {
				t.Fatal(err)
			}
			if err := core.FinishReconfiguration(ctx); err != nil {
				t.Fatal(err)
			}
		}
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
			reconfigure(quepaxa.Cluster{ConfigID: core.CurrentCluster().ConfigID + 1, Members: members})
		}
		for i := 0; i < 2; i++ {
			members = members[:len(members)-1]
			reconfigure(quepaxa.Cluster{ConfigID: core.CurrentCluster().ConfigID + 1, Members: members})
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
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		n.core = learner
		if err := n.verifyManagedAppendOnlyLocalHistory(ctx, seal); err == nil {
			t.Fatal("fixture did not require archive fallback for the old cut")
		}
		if err := archive.SyncThrough(ctx, core, core.Tip()); err != nil {
			t.Fatal(err)
		}
		if err := n.verifyManagedAppendOnlyCandidate(ctx, quepaxa.ManagedCheckpointCandidate{Seal: seal, DecisionSlot: decision.Slot}); err != nil {
			t.Fatal("old cut with config 5 learner:", err)
		}
	}
	t.Run("cold", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		cold, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, "membership", 1, types.ValidateManagedGraphExecutionPolicy)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cold.Close)
		if err := cold.Load(ctx); err != nil {
			t.Fatal("load archive through a fresh manager:", err)
		}
		n.archive = cold
		defer func() { n.archive = archive }()
		if err := n.verifyManagedAppendOnlyArchiveHistory(ctx, seal, decision.Slot); err != nil {
			t.Fatal("cold archive membership:", err)
		}
	})
	ctx, cancel = context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := archive.TrimThrough(ctx, quepaxa.SealedCheckpoint{CheckpointSeal: seal, DecisionSlot: decision.Slot}, decision); err != nil {
		t.Fatal(err)
	}
	if err := n.verifyManagedAppendOnlyArchiveHistory(ctx, seal, decision.Slot); err != nil {
		t.Fatal("trimmed archive:", err)
	}
}
