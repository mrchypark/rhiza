//go:build rhiza_local_testhooks

package managedsql

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func TestGuardedHostUsesCommonReplicaStepProposal(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux loopback aliases for authenticated common-port Pod endpoints")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	port := "0"
	configs, fixture := sqlClusterWithPeerReservation(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, 3, true, func(f *sqlStatusFixture, id types.NodeID, i int) string {
		addr := f.reservePeerAt(t, id, net.JoinHostPort(fmt.Sprintf("127.0.0.%d", i+1), port))
		_, port, _ = net.SplitHostPort(addr)
		return addr
	})
	for i := range configs {
		configs[i].ExperimentalGenerationGuard = true
		configs[i].GuardServiceName = "guard-service"
	}
	hosts := openManagedLeaveHosts(t, configs, fixture)
	setManagedReplicas(t, fixture, 4)
	pods := replicaObservedPods(configs, configs[0].Runtime.Members)
	installReplicaObservation(t, configs[0].Store, configs[0].Ref, pods, 3)
	inactive := false
	installGuardServiceTransport(t, configs[0].Store, configs[0].Ref, &inactive)
	snapshot, err := hosts[0].node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
	if err != nil {
		t.Fatal(err)
	}
	if err := hosts[0].proveFullReplicaRoster(ctx, snapshot); err != nil {
		observed, _ := hosts[0].observePods(ctx)
		t.Fatalf("guarded voter roster preflight: %v; current=%+v observed=%+v pods=%+v", err, snapshot.Current.Members, observed, pods)
	}
	if observation, err := hosts[0].observeReplicaDeployment(ctx); err != nil || observation.DesiredReplicas != 3 || !replicaDeploymentStable(observation, 3) {
		t.Fatalf("guarded deployment preflight: %+v %v", observation, err)
	}
	stage, err := hosts[0].ReconcileExternalReplicas(ctx)
	if stage != "proposed" || err != nil {
		t.Fatalf("guarded external scale proposal: stage=%s err=%v", stage, err)
	}
	a, err := operator.LoadV1Alpha2Admission(ctx, configs[0].Store, configs[0].Ref)
	if err != nil {
		t.Fatal(err)
	}
	step, present, err := a.ReplicaStep()
	if err != nil || !present || step.From != 3 || step.To != 4 {
		t.Fatalf("missing common scale step: present=%t step=%+v err=%v", present, step, err)
	}
	if err := hosts[0].LeaveVoter(ctx, LeaveVoterRequest{NodeID: configs[0].Runtime.NodeID}); !errors.Is(err, errGuardMembership) {
		t.Fatalf("guarded public leave was not blocked: %v", err)
	}
	if err := hosts[0].ReplaceVoter(ctx, operator.V1Alpha2RepairPlan{}); err == nil {
		t.Fatal("empty guarded replacement plan was not rejected")
	}
	if plan, err := hosts[0].PlanVoterReplacement(ctx, operator.V1Alpha2RepairPodRequest{}, nil); err != nil || plan != nil {
		t.Fatalf("healthy guarded cluster should not plan replacement: plan=%v err=%v", plan, err)
	}
}

// A guarded cluster uses the same approved ReplicaStep and ADD-only repair
// coordinator as ordinary NoPVC clusters. This runtime-native test does not
// require loopback aliases or a Kubernetes cluster; operator status CAS and
// real consensus reconfiguration still run end to end.
func TestGuardedHostReplicaScaleEnrollRestartAndLeave(t *testing.T) {
	for _, durability := range []types.ObjectStoreDurability{types.ObjectStoreDurabilityBeforeAck, types.ObjectStoreDurabilityAsync} {
		t.Run(string(durability), func(t *testing.T) {
			for _, codec := range []string{"", recovery.ArchiveCodecS2, recovery.ArchiveCodecInlineS2} {
				t.Run("codec="+codec, func(t *testing.T) {
					runGuardedHostReplicaScaleEnrollRestartAndLeave(t, durability, codec)
				})
			}
		})
	}
}

func runGuardedHostReplicaScaleEnrollRestartAndLeave(t *testing.T, durability types.ObjectStoreDurability, codec string) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	const protocol = sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
	configs, fixture := sqlClusterWithArchiveCodec(t, protocol, 3, durability, true, func(f *sqlStatusFixture, id types.NodeID, _ int) string {
		return f.reservePeer(t, id)
	}, "", "", codec)
	for i := range configs {
		configs[i].ExperimentalGenerationGuard = true
		configs[i].GuardServiceName = "guard-service"
	}
	hosts := openManagedLeaveHosts(t, configs, fixture)
	writer := hosts[0]
	if _, err := writer.Execute(ctx, ExecuteRequest{RequestID: "guarded-scale-base", SQL: "CREATE TABLE guarded_scale (id INTEGER)"}); err != nil {
		t.Fatalf("prepare guarded scale source: %v", err)
	}
	store := configs[0].Store
	ref := configs[0].Ref

	ordinaryBlocked := func() {
		t.Helper()
		if err := writer.LeaveVoter(ctx, LeaveVoterRequest{NodeID: configs[0].Runtime.NodeID}); !errors.Is(err, errGuardMembership) {
			t.Fatalf("guarded public leave was not rejected: %v", err)
		}
		if err := writer.ReplaceVoter(ctx, operator.V1Alpha2RepairPlan{}); !errors.Is(err, errGuardMembership) {
			t.Fatalf("guarded public replacement was not rejected: %v", err)
		}
		if plan, err := writer.PlanVoterReplacement(ctx, operator.V1Alpha2RepairPodRequest{}, nil); !errors.Is(err, errGuardMembership) || plan != nil {
			t.Fatalf("guarded public replacement planning was not rejected: plan=%v err=%v", plan, err)
		}
	}
	ordinaryBlocked()

	setManagedReplicas(t, fixture, 4)
	a, err := operator.LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	current, err := writer.node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
	if err != nil {
		t.Fatal(err)
	}
	if len(current.Current.Members) != 3 {
		t.Fatalf("source roster=%d", len(current.Current.Members))
	}
	up := &operator.V1Alpha2ReplicaStep{Generation: a.Authority().Generation, DeploymentUID: a.Authority().Binding.DeploymentUID, DeploymentResourceVersion: "guard-up-1", ConfigID: uint64(current.Current.ConfigID), From: 3, To: 4, ExpiresAt: time.Now().Add(time.Minute)}
	if _, outcome, err := operator.CommitV1Alpha2ReplicaStep(ctx, store, a, a.Authority(), up); err != nil || outcome != operator.V1Alpha2CASApplied {
		t.Fatalf("approve guarded up step: %s %v", outcome, err)
	}

	podUID := "pod-3"
	nodeID, err := types.ManagedNodeID(podUID)
	if err != nil {
		t.Fatal(err)
	}
	token := "peer-3"
	peerAddr := fixture.reservePeer(t, nodeID)
	key := quepaxa.PublicKey(network.PeerPublicKey(configs[0].Runtime.ClusterID, nodeID, token))
	replacement := operator.V1Alpha2RepairPodRequest{PodName: podUID, PodUID: podUID, NodeID: nodeID, PublicKey: key, PeerURL: "quic://" + peerAddr}
	members4 := append(slices.Clone(configs[0].Runtime.Members), quepaxa.Member{ID: nodeID, PeerURL: replacement.PeerURL, PublicKey: key})
	configs4 := append(slices.Clone(configs), Config{})
	pods4 := replicaObservedPods(configs4, members4)
	asAny := pods4[3]["status"].(map[string]any)
	asAny["containerStatuses"] = []any{map[string]any{"restartCount": 0, "state": map[string]any{"waiting": map[string]any{"reason": "ContainerCreating"}}}}
	installReplicaObservation(t, store, ref, pods4, 4)
	inactive := false
	installGuardServiceTransport(t, store, ref, &inactive)

	a, err = operator.LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	current, err = writer.node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := writer.planVoterEnrollment(ctx, a, current, 4, replacement)
	if err != nil {
		t.Fatalf("plan guarded enrollment: %v", err)
	}
	if plan == nil || plan.Sequence != operator.V1Alpha2RepairAdd || len(plan.FinalVoterIDs) != 4 || !slices.Contains(plan.FinalVoterIDs, nodeID) {
		t.Fatalf("invalid guarded enrollment plan: %+v", plan)
	}

	enrollDone := make(chan error, 1)
	go func() { enrollDone <- writer.replaceVoterLocked(ctx, *plan) }()

	var handoff operator.V1Alpha2RepairHandoff
	var binding operator.V1Alpha2RepairPodBinding
	for {
		live, loadErr := operator.LoadV1Alpha2Admission(ctx, store, ref)
		if loadErr == nil {
			if record, ok := live.Repair(); ok && record.State == "Closed" && record.PreparedHandoff != nil {
				handoff = *record.PreparedHandoff
				binding, loadErr = operator.ValidateV1Alpha2RepairPodBinding(ctx, store, ref, record.Plan)
				if loadErr != nil {
					t.Fatalf("validate guarded enrollment Pod binding: %v", loadErr)
				}
				break
			}
		}
		select {
		case err := <-enrollDone:
			t.Fatalf("guarded enrollment exited before handoff: %v", err)
		case <-ctx.Done():
			t.Fatalf("guarded enrollment handoff pending: %v", loadErr)
		case <-time.After(10 * time.Millisecond):
		}
	}

	learnerCfg := configs[0]
	learnerCfg.PodUID = podUID
	learnerCfg.Runtime = nodeCloneForTest(learnerCfg.Runtime, nodeID, peerAddr, token)
	learnerCfg.Runtime.Learner = &quepaxa.Member{ID: nodeID, PublicKey: key, PeerURL: replacement.PeerURL}
	learnerCfg.Runtime.DataDir = filepath.Join(t.TempDir(), "enrolled")
	prepareManagedEnrollment(t, ctx, &learnerCfg, handoff, binding)
	learnerCfg.GuardedScalePrepared = learnerCfg.Prepared
	learnerCfg.Prepared = nil
	preparedUnderGuard := learnerCfg
	preparedUnderGuard.GuardedScalePrepared = nil
	preparedUnderGuard.Prepared = learnerCfg.GuardedScalePrepared
	if host, err := Open(ctx, preparedUnderGuard); err == nil || host != nil || !errors.Is(err, errGuardMembership) {
		t.Fatalf("guarded Host.Open accepted general Prepared state: host=%v err=%v", host, err)
	}
	noReconfig := learnerCfg
	noReconfig.Runtime.EnableReconfiguration = false
	if host, err := Open(ctx, noReconfig); err == nil || host != nil || !errors.Is(err, errGuardMembership) {
		t.Fatalf("guarded learner without runtime reconfiguration accepted: host=%v err=%v", host, err)
	}

	learner, err := fixture.open(ctx, learnerCfg)
	if err != nil {
		t.Fatalf("open guarded scale member: %v", err)
	}
	learnerClosed := false
	t.Cleanup(func() {
		if !learnerClosed {
			_ = fixture.closeHost(learner)
		}
	})
	select {
	case err := <-enrollDone:
		if err != nil {
			t.Fatalf("guarded enrollment coordinator: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("guarded enrollment coordinator timed out")
	}
	a, err = operator.LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	record, ok := a.Repair()
	if !ok || record.State != "Completed" || record.Completion == nil || len(record.Completion.FinalVoterIDs) != 4 {
		t.Fatalf("guarded up repair not completed: %+v", record)
	}
	current, err = writer.node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
	if err != nil || current.Current.ConfigID != 2 || len(current.Current.Members) != 4 {
		t.Fatalf("guarded up membership: config=%d members=%d err=%v", current.Current.ConfigID, len(current.Current.Members), err)
	}
	cleared, outcome, err := operator.CommitV1Alpha2ReplicaStep(ctx, store, a, a.Authority(), nil)
	if err != nil || outcome != operator.V1Alpha2CASApplied {
		t.Fatalf("clear guarded up step: %s %v", outcome, err)
	}
	ids, err := cleared.AppliedVoterIDs()
	if err != nil || len(ids) != 4 || !slices.Contains(ids, nodeID) {
		t.Fatalf("guarded up applied roster: ids=%v err=%v", ids, err)
	}

	if err := fixture.closeHost(learner); err != nil {
		t.Fatal(err)
	}
	learnerClosed = true
	restartCfg := learnerCfg
	restartCfg.Prepared = nil
	restartCfg.GuardedScalePrepared = nil
	restarted, err := fixture.open(ctx, restartCfg)
	if err != nil {
		t.Fatalf("guarded current-member restart rejected: %v", err)
	}
	t.Cleanup(func() { _ = fixture.closeHost(restarted) })

	forged := restartCfg
	forged.PodUID = "other-pod"
	forged.Runtime = nodeCloneForTest(forged.Runtime, mustManagedIDForTest(t, "other-pod"), "127.0.0.1:1", "other-token")
	forged.Runtime.Learner = &quepaxa.Member{ID: mustManagedIDForTest(t, "other-pod"), PublicKey: quepaxa.PublicKey(network.PeerPublicKey(configs[0].Runtime.ClusterID, mustManagedIDForTest(t, "other-pod"), "other-token")), PeerURL: "quic://127.0.0.1:1"}
	forged.Runtime.DataDir = t.TempDir()
	if host, err := Open(ctx, forged); err == nil || host != nil || !errors.Is(err, errGuardMembership) {
		t.Fatalf("unrelated guarded scale identity accepted: host=%v err=%v", host, err)
	}

	setManagedReplicas(t, fixture, 3)
	a, err = operator.LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	current, err = writer.node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
	if err != nil {
		t.Fatal(err)
	}
	down := &operator.V1Alpha2ReplicaStep{Generation: a.Authority().Generation, DeploymentUID: a.Authority().Binding.DeploymentUID, DeploymentResourceVersion: "guard-down-1", ConfigID: uint64(current.Current.ConfigID), From: 4, To: 3, ExpiresAt: time.Now().Add(time.Minute)}
	if _, outcome, err := operator.CommitV1Alpha2ReplicaStep(ctx, store, a, a.Authority(), down); err != nil || outcome != operator.V1Alpha2CASApplied {
		t.Fatalf("approve guarded down step: %s %v", outcome, err)
	}
	a, err = operator.LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	// Deployment observation ordering is covered by the ordinary common-port
	// tests. Drive the exact closed leave plan and resume path here so the
	// guarded membership/configID transition is exercised without loopback
	// aliases.
	downRecord, err := writer.beginLeave(ctx, a, LeaveVoterRequest{NodeID: nodeID}, 3)
	if err != nil {
		t.Fatalf("begin guarded down leave: %v", err)
	}
	if err := writer.resumeLeave(ctx, downRecord); err != nil {
		t.Fatalf("resume guarded down leave: %v", err)
	}
	a, err = operator.LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	cleared, outcome, err = operator.CommitV1Alpha2ReplicaStep(ctx, store, a, a.Authority(), nil)
	if err != nil || outcome != operator.V1Alpha2CASApplied {
		t.Fatalf("clear guarded down step: %s %v", outcome, err)
	}
	ids, err = cleared.AppliedVoterIDs()
	if err != nil || len(ids) != 3 || slices.Contains(ids, nodeID) {
		t.Fatalf("guarded down applied roster: ids=%v err=%v", ids, err)
	}
	current, err = writer.node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
	if err != nil || current.Current.ConfigID != 3 || len(current.Current.Members) != 3 {
		t.Fatalf("guarded down membership: config=%d members=%d err=%v", current.Current.ConfigID, len(current.Current.Members), err)
	}
	ordinaryBlocked()
}

func TestGuardedHostRecoveryPrecedesNewScale(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const protocol = sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
	configs, fixture := sqlClusterWithPeerReservation(t, protocol, 3, true, func(f *sqlStatusFixture, id types.NodeID, _ int) string {
		return f.reservePeer(t, id)
	})
	for i := range configs {
		configs[i].ExperimentalGenerationGuard = true
		configs[i].GuardServiceName = "guard-service"
	}
	hosts := openManagedLeaveHosts(t, configs, fixture)
	store, ref := configs[0].Store, configs[0].Ref
	setManagedReplicas(t, fixture, 4)

	active := true
	installGuardServiceTransport(t, store, ref, &active)

	stage, err := hosts[0].ReconcileExternalReplicas(ctx)
	if err == nil || stage != "frozen" || !strings.Contains(err.Error(), "guard recovery is active") {
		t.Fatalf("active recovery did not precede new scale: stage=%s err=%v", stage, err)
	}
	a, err := operator.LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, present, err := a.ReplicaStep(); err != nil || present {
		t.Fatalf("recovery-active host proposed a scale step: present=%t err=%v", present, err)
	}
	if record, ok := a.Repair(); ok {
		t.Fatalf("recovery-active host closed a repair: %+v", record)
	}

	active = false
	if stage, err := hosts[0].ReconcileExternalReplicas(ctx); err != nil && strings.Contains(err.Error(), "guard recovery is active") {
		t.Fatalf("cleared recovery intent still blocked scale: stage=%s err=%v", stage, err)
	}
}

func TestGuardedHostRequiresGuardServiceForScale(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	configs, fixture := sqlClusterWithPeerReservation(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, 3, true, func(f *sqlStatusFixture, id types.NodeID, _ int) string {
		return f.reservePeer(t, id)
	})
	for i := range configs {
		configs[i].ExperimentalGenerationGuard = true
	}
	hosts := openManagedLeaveHosts(t, configs, fixture)
	setManagedReplicas(t, fixture, 4)
	stage, err := hosts[0].ReconcileExternalReplicas(ctx)
	if stage != "frozen" || err == nil || !strings.Contains(err.Error(), "guard recovery Service is required") {
		t.Fatalf("missing guard Service did not fail closed: stage=%s err=%v", stage, err)
	}
	a, err := operator.LoadV1Alpha2Admission(ctx, configs[0].Store, configs[0].Ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, present, err := a.ReplicaStep(); err != nil || present {
		t.Fatalf("missing guard Service allowed a scale step: present=%t err=%v", present, err)
	}
}

func installGuardServiceTransport(t *testing.T, store *operator.V1Alpha2StatusStore, ref operator.V1Alpha2ClusterRef, active *bool) {
	t.Helper()
	if store == nil || store.Kube == nil || store.Kube.Client == nil {
		t.Fatal("guard Service test requires a Kubernetes client")
	}
	kube := *store.Kube
	client := *kube.Client
	base := client.Transport
	client.Transport = repairGateTransport(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodGet && req.URL.Path == "/api/v1/namespaces/"+ref.Namespace+"/services/guard-service" {
			annotations := map[string]any{}
			if active != nil && *active {
				annotations["rhiza.mrchypark.dev/quorum-lost-since"] = "2026-01-01T00:00:00Z"
			}
			return repairGateJSON(map[string]any{
				"apiVersion": "v1", "kind": "Service",
				"metadata": map[string]any{"name": "guard-service", "namespace": ref.Namespace, "uid": "guard-service-uid", "annotations": annotations},
				"spec": map[string]any{"selector": map[string]string{
					"rhiza.mrchypark.dev/cluster-uid": ref.UID, "rhiza.mrchypark.dev/generation": "0",
				}},
			}), nil
		}
		return base.RoundTrip(req)
	})
	kube.Client = &client
	store.Kube = &kube
}

func nodeCloneForTest(cfg RuntimeConfig, id types.NodeID, addr, token string) RuntimeConfig {
	clone := cfg
	clone.Members = slices.Clone(cfg.Members)
	clone.NodeID = id
	clone.PeerAddr = addr
	clone.PeerToken = token
	return clone
}

func mustManagedIDForTest(t *testing.T, podUID string) types.NodeID {
	t.Helper()
	id, err := types.ManagedNodeID(podUID)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
