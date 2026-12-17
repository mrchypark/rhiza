package operator

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestGuardSourceStageLegacyAndScaledRoster(t *testing.T) {
	f, old := repairTestSetup(t)
	if old.status.ScaledVoterRoster() {
		t.Fatal("genesis fixture reported scaled roster history")
	}
	stage, err := guardSourceStage(old.status, V1Alpha2ClusterSpec{}, phase9RuntimeProfile())
	if err != nil {
		t.Fatal(err)
	}
	if stage.Target.VoterIDs != nil {
		t.Fatalf("unscaled legacy cluster forced membership probes: %v", stage.Target.VoterIDs)
	}
	f, _ = operatorRepairStateFixture(t, "Completed")
	bootstrap, err := old.status.BootstrapPlan()
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]types.NodeID, 0, 4)
	for _, member := range bootstrap.Members {
		ids = append(ids, types.NodeID(member.Member.ID))
	}
	extra, err := types.ManagedNodeID("guard-scaled-pod")
	if err != nil {
		t.Fatal(err)
	}
	ids = append(ids, extra)
	slices.Sort(ids)
	patchOperatorReplicaStatus(t, f, 4, 4, ids, nil)
	admission, err := LoadV1Alpha2Admission(t.Context(), f.store, phase2Ref)
	if err != nil {
		t.Fatal(err)
	}
	if !admission.ScaledVoterRoster() {
		t.Fatal("scaled status did not report roster history")
	}
	stage, err = guardSourceStage(admission.status, V1Alpha2ClusterSpec{}, phase9RuntimeProfile())
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(stage.Target.VoterIDs, ids) {
		t.Fatalf("scaled guard stage roster=%v want=%v", stage.Target.VoterIDs, ids)
	}
}

func TestGuardRecoveryAnnotationsSurviveScalePause(t *testing.T) {
	annotations := object{guardArmed: "stamp", guardManual: "uid", guardSuspect: "since", guardSource: "uid"}
	if !pauseGuardAutoRecovery(annotations) {
		t.Fatal("armed auto recovery was not paused")
	}
	if annotations[guardArmed] != nil || annotations[guardManual] != "uid" || annotations[guardSuspect] != "since" || annotations[guardSource] != "uid" {
		t.Fatalf("pause altered recovery evidence: %#v", annotations)
	}
	withoutArmed := object{guardManual: "uid", guardSuspect: "since", guardSource: "uid"}
	if pauseGuardAutoRecovery(withoutArmed) || withoutArmed[guardSuspect] != "since" || withoutArmed[guardSource] != "uid" {
		t.Fatal("second pause changed recovery evidence")
	}
}

func TestGuardServiceRecoveryActiveAnnotations(t *testing.T) {
	for _, tc := range []struct {
		name        string
		annotations object
		want        bool
	}{
		{"none", object{}, false},
		{"manual", object{guardManual: "uid"}, true},
		{"suspect", object{guardSuspect: "since"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ref := V1Alpha2ClusterRef{Namespace: "ns", UID: "uid"}
			k := incidentClient(t, func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(incidentService(ref.UID, tc.annotations))
			})
			got, err := GuardServiceRecoveryActive(t.Context(), k, ref, "sql")
			if err != nil || got != tc.want {
				t.Fatalf("active=%t want=%t err=%v", got, tc.want, err)
			}
		})
	}
}

func TestV1Alpha2ProbeHealthRejectsMixedRoster(t *testing.T) {
	ids := []types.NodeID{"a", "b", "c", "d"}
	members := make([]network.VoterRecoveryMember, 0, len(ids))
	for _, id := range ids {
		members = append(members, network.VoterRecoveryMember{NodeID: string(id), PeerURL: "quic://127.0.0.1:9090"})
	}
	valid := func(config uint64, want []network.VoterRecoveryMember) v1alpha2ProbeResult {
		return v1alpha2ProbeResult{ok: true, status: network.VoterRecoveryStatus{Ready: true, Quorum: true, ConfigID: config, Members: slices.Clone(want)}}
	}
	reachable, quorum, readOnly := v1alpha2ProbeHealth([]v1alpha2ProbeResult{
		valid(7, members), valid(8, members), valid(7, members), valid(7, members[:3]),
	}, ids)
	if reachable != 2 || !quorum || !readOnly {
		t.Fatalf("mixed config/roster counted as healthy: reachable=%d quorum=%t readOnly=%t", reachable, quorum, readOnly)
	}
	reachable, _, _ = v1alpha2ProbeHealth([]v1alpha2ProbeResult{
		valid(7, members), valid(8, members), valid(9, members),
	}, ids)
	if reachable != 1 {
		t.Fatalf("inconsistent config responses counted together: reachable=%d", reachable)
	}
	// Legacy unscaled probes have no ConfigID/member fields and retain the old
	// count behavior when no roster is required.
	reachable, quorum, _ = v1alpha2ProbeHealth([]v1alpha2ProbeResult{
		{ok: true, status: network.VoterRecoveryStatus{Ready: true, Quorum: true}},
		{ok: true, status: network.VoterRecoveryStatus{Ready: true, Quorum: true}},
	}, nil)
	if reachable != 2 || !quorum {
		t.Fatalf("legacy unscaled probe aggregation changed: reachable=%d quorum=%t", reachable, quorum)
	}
}

func TestGuardedRecoveryOperationIDCompatibility(t *testing.T) {
	ctx := t.Context()
	f, _ := operatorRepairStateFixture(t, "Completed")
	base, err := LoadV1Alpha2Admission(ctx, f.store, phase2Ref)
	if err != nil {
		t.Fatal(err)
	}
	if base.ScaledVoterRoster() {
		t.Fatal("fixture unexpectedly scaled")
	}
	bootstrap, _ := base.status.BootstrapPlan()
	init, err := LoadV1Alpha2ApplicationInit(ctx, f.store, phase2Ref)
	if err != nil {
		t.Fatal(err)
	}
	_, prefix, err := mustManagedPrefixesForTest(base, init, bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	target := guardedRecoveryTarget(t, bootstrap, phase2Ref, 3)
	request, err := bindGuardedTarget(base, "legacy-request", prefix, "", target, guardVersionFor(bootstrap.Durability))
	if err != nil {
		t.Fatal(err)
	}
	if request.SourceVoterIDs != nil {
		t.Fatalf("unscaled recovery retained optional roster field: %v", request.SourceVoterIDs)
	}
	legacy := struct {
		RequestID        string
		Source           V1Alpha2AuthorityView
		SourcePrefix     string
		SourceBootstrap  V1Alpha2BootstrapPlan
		Target           V1Alpha2ClusterRef
		TargetPrefix     string
		TargetAssignment V1Alpha2ApplicationInitPlan
		TargetBootstrap  V1Alpha2BootstrapPlan
	}{request.RequestID, request.Source, request.SourcePrefix, request.SourceBootstrap, request.Target, request.TargetPrefix, request.TargetAssignment, request.TargetBootstrap}
	want := "managed-before-ack/v1/" + hashJSON(legacy)
	if request.SourceBootstrap.Durability == types.ObjectStoreDurabilityAsync {
		want = "managed-async/v1/" + hashJSON([]any{request.guardVersion, legacy})
	}
	if got, err := request.operationID(); err != nil || got != want {
		t.Fatalf("legacy operation identity changed: got=%s want=%s err=%v", got, want, err)
	}
}

func mustManagedPrefixesForTest(snapshot V1Alpha2AdmissionSnapshot, init V1Alpha2ApplicationInitSnapshot, bootstrap V1Alpha2BootstrapPlan) (string, string, error) {
	return objectstore.ManagedNamespacePrefixes("", phase2Ref.UID, snapshot.Authority().Generation, init.Assignment().Plan.AssignmentID, string(bootstrap.ClusterID))
}

func TestPrepareWholeGenerationRecoveryUsesCurrentRosterCount(t *testing.T) {
	ctx := t.Context()
	store, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityAsync)
	admission, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := store.Load(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	bootstrap, err := snap.BootstrapPlan()
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]types.NodeID, 0, 4)
	for _, member := range bootstrap.Members {
		ids = append(ids, types.NodeID(member.Member.ID))
	}
	extra, err := types.ManagedNodeID("whole-recovery-scaled-pod")
	if err != nil {
		t.Fatal(err)
	}
	ids = append(ids, extra)
	slices.Sort(ids)
	if _, observation, err := updateV1Alpha2AdmissionStatus(ctx, store, admission, func(status, _ map[string]json.RawMessage) {
		status["appliedVoterCount"] = mustManagedJSON(4)
		status["appliedVoterIDs"] = mustManagedJSON(ids)
	}); err != nil || observation != V1Alpha2CASApplied {
		t.Fatalf("record scaled roster: %s %v", observation, err)
	}
	clusterID, _ := types.ManagedClusterID(ref.UID, 0)
	policy := AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 3, AllowDataLoss: true}
	fencer := &stubV1Alpha2Fencer{matchHash: true, proof: &FenceProof{OperationID: "op-four", SourceClusterID: string(clusterID), ProofID: "proof-four", ProcessesTerminated: true, RecreationBlocked: true, StorageQuiesced: true}}
	plan, err := PrepareV1Alpha2WholeGenerationRecovery(ctx, store, ref, "op-four", policy, bucket, prefix, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, fencer)
	if err != nil {
		t.Fatalf("prepare whole-generation recovery: %v", err)
	}
	if plan.TargetVoterCount != 4 {
		t.Fatalf("target voter count=%d want 4", plan.TargetVoterCount)
	}
	var transition struct {
		TargetVoterCount int `json:"targetVoterCount"`
	}
	if json.Unmarshal(plan.Admission.Transition(), &transition) != nil || transition.TargetVoterCount != 4 {
		t.Fatalf("transition target voter count=%d raw=%s", transition.TargetVoterCount, string(plan.Admission.Transition()))
	}
}

func TestGuardedRecoveryBindingRejectsClosedRepair(t *testing.T) {
	f, _ := operatorRepairStateFixture(t, "Closed")
	base, err := LoadV1Alpha2Admission(t.Context(), f.store, phase2Ref)
	if err != nil {
		t.Fatal(err)
	}
	bootstrap, err := base.status.BootstrapPlan()
	if err != nil {
		t.Fatal(err)
	}
	init, err := LoadV1Alpha2ApplicationInit(t.Context(), f.store, phase2Ref)
	if err != nil {
		t.Fatal(err)
	}
	_, prefix, err := mustManagedPrefixesForTest(base, init, bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bindGuardedTarget(base, "closed-repair", prefix, "", guardedRecoveryTarget(t, bootstrap, phase2Ref, 3), guardVersionFor(bootstrap.Durability)); err == nil || !strings.Contains(err.Error(), "closed repair blocks guarded recovery") {
		t.Fatalf("closed repair did not block guarded recovery binding: %v", err)
	}
}

func TestGuardWriterCountUsesDeploymentNotPendingProposal(t *testing.T) {
	spec3, spec4 := int32(3), int32(4)
	if !guardWriterDeploymentMatches(&spec4, 3, 3) {
		t.Fatal("pending scale proposal rejected certified Deployment count")
	}
	if guardWriterDeploymentMatches(&spec4, 3, 4) {
		t.Fatal("unapproved applied Deployment count was accepted")
	}
	if !guardWriterDeploymentMatches(&spec4, 4, 4) || !guardWriterDeploymentMatches(&spec3, 4, 4) {
		t.Fatal("certified Deployment count rejected")
	}
	if guardWriterSpecReplicasValid(nil) || guardWriterSpecReplicasValid(new(int32)) {
		t.Fatal("invalid CR replicas field accepted")
	}
}
