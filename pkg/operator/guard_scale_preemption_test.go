package operator

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestGuardScalePreemptionReservesClosedAdd(t *testing.T) {
	ctx := t.Context()
	profile := phase9RuntimeProfile()
	profile.Storage.EnableReconfiguration = true
	f, a := repairTestSetupWithProfile(t, profile)
	boot, err := a.status.BootstrapPlan()
	if err != nil {
		t.Fatal(err)
	}
	ids := guardBootstrapVoterIDs(boot)
	step := V1Alpha2ReplicaStep{Generation: a.Authority().Generation, DeploymentUID: a.Authority().Binding.DeploymentUID, DeploymentResourceVersion: "91", ConfigID: f.plan.ExpectedConfigID, From: 3, To: 4, ExpiresAt: time.Now().Add(-time.Minute)}
	patchOperatorReplicaStatus(t, f, 6, 3, ids, &step)
	a, err = LoadV1Alpha2Admission(ctx, f.store, phase2Ref)
	if err != nil {
		t.Fatal(err)
	}
	f.plan.Sequence = V1Alpha2RepairAdd
	f.plan.FinalVoterIDs = append(slices.Clone(ids), f.plan.Replacement.NodeID)
	slices.Sort(f.plan.FinalVoterIDs)
	closed, _, err := BeginV1Alpha2Repair(ctx, f.store, a, a.Authority(), f.plan)
	if err != nil {
		t.Fatal(err)
	}
	init, err := LoadV1Alpha2ApplicationInit(ctx, f.store, phase2Ref)
	if err != nil {
		t.Fatal(err)
	}
	_, prefix, err := mustManagedPrefixesForTest(closed, init, boot)
	if err != nil {
		t.Fatal(err)
	}
	g := &guardIntent{version: guardVersionFor(boot.Durability), manual: true, originalUID: "service"}
	req := V1Alpha2BeforeAckRequest{Guards: g, Source: phase2Ref, RequestID: g.requestID(phase2Ref), SourcePrefix: prefix, Target: guardedRecoveryTarget(t, boot, phase2Ref, 3)}
	r, err := req.bindTarget(closed)
	if err != nil {
		t.Fatal(err)
	}
	if r.scale == nil || !slices.Equal(r.scale.next, f.plan.FinalVoterIDs) {
		t.Fatal("lost closed ADD")
	}
	owner, err := r.operationID()
	if err != nil {
		t.Fatal(err)
	}
	tr, err := r.transition(owner, g)
	if err != nil {
		t.Fatal(err)
	}
	updated, obs, err := updateV1Alpha2Admission(ctx, f.store, closed, func(auth map[string]json.RawMessage) { auth["transition"] = tr })
	if err != nil || obs != V1Alpha2CASApplied {
		t.Fatalf("reserve: %s %v", obs, err)
	}
	reloaded, err := LoadV1Alpha2Admission(ctx, f.store, phase2Ref)
	if err != nil || !sameJSON(reloaded.Transition(), updated.Transition()) || !reflect.DeepEqual(reloaded.status.repair, closed.status.repair) {
		t.Fatalf("restart lost evidence: %v", err)
	}
	if _, _, err := CommitV1Alpha2ReplicaStep(ctx, f.store, reloaded, a.Authority(), &step); err == nil {
		t.Fatal("reserved step renewed")
	}
	if err := applyV1Alpha2ReplicaScale(ctx, f.store, reloaded, step); err == nil {
		t.Fatal("reserved workload mutated")
	}
	if ok, err := GuardScaleRepairAuthorized(reloaded, f.plan, f.plan.Replacement.NodeID); err != nil || ok {
		t.Fatal("reserved learner restarted")
	}
	if _, _, err := FinishV1Alpha2Repair(ctx, f.store, reloaded, a.Authority(), repairCompletion(f.plan, "Abort")); err == nil {
		t.Fatal("closed plan aborted during recovery")
	}
}

func TestGuardScalePreemptionSealedMembership(t *testing.T) {
	cluster := func(config uint, ids []types.NodeID) quepaxa.Cluster {
		c := quepaxa.Cluster{ConfigID: config}
		for _, id := range ids {
			c.Members = append(c.Members, quepaxa.Member{ID: quepaxa.NodeID(id)})
		}
		return c
	}
	ids := []types.NodeID{"a", "b", "c", "d"}
	for _, from := range []int{3, 4} {
		to := 7 - from
		scale := &guardScale{step: V1Alpha2ReplicaStep{From: int32(from), To: int32(to), ConfigID: 5}, next: ids[:to]}
		r := beforeAckSealRequest{SourceVoterIDs: ids[:from], scale: scale}
		old, next := cluster(5, ids[:from]), cluster(6, ids[:to])
		empty := quepaxa.Cluster{}
		for _, tc := range []struct {
			current, frozen quepaxa.Cluster
			valid           bool
		}{
			{old, empty, true}, {old, next, true}, {next, empty, true}, {next, old, false},
			{cluster(4, ids[:from]), empty, false}, {cluster(6, ids[:from]), empty, false},
			{old, cluster(6, []types.NodeID{"a", "b", "x"}), false},
		} {
			if err := r.verifyMembership(tc.current, tc.frozen); (err == nil) != tc.valid {
				t.Fatalf("%d -> %d, cut %+v: %v", from, to, tc, err)
			}
		}
		scale.next = nil
		if r.verifyMembership(next, empty) == nil {
			t.Fatal("unplanned change admitted")
		}
	}
}

func TestGuardScaleProbeRejectsLearnerAndMixedQuorum(t *testing.T) {
	old := []types.NodeID{"a", "b", "c"}
	next := []types.NodeID{"a", "b", "c", "d"}
	s := guardScale{step: V1Alpha2ReplicaStep{ConfigID: 1}, next: next}
	reply := func(id string, cfg uint64, members []types.NodeID) v1alpha2ProbeResult {
		st := network.VoterRecoveryStatus{NodeID: id, ConfigID: cfg, Quorum: true, Ready: true}
		for _, m := range members {
			st.Members = append(st.Members, network.VoterRecoveryMember{NodeID: string(m), PeerURL: "peer"})
		}
		return v1alpha2ProbeResult{ok: true, status: st}
	}
	res := []v1alpha2ProbeResult{reply("a", 1, old), reply("d", 1, old), reply("b", 2, next)}
	if _, _, q, _ := s.probeHealth(res, old); q {
		t.Fatal("learner or mixed quorum counted")
	}
	res = append(res, reply("c", 1, old))
	if n, _, q, _ := s.probeHealth(res, old); n != 3 || !q {
		t.Fatal("healthy old quorum treated as lost")
	}
	res = []v1alpha2ProbeResult{reply("a", 2, next), reply("b", 2, next), reply("d", 2, next)}
	if n, _, q, _ := s.probeHealth(res, old); n != 4 || !q {
		t.Fatal("committed quorum treated as lost before status persistence")
	}
}

func TestGuardScaleDeploymentFence(t *testing.T) {
	_, _, a := replicaCASSetup(t, replicaStatusObject(t, 4, nil, nil))
	name, err := V1Alpha2GenesisDeploymentName(a.status.ref.UID)
	if err != nil {
		t.Fatal(err)
	}
	for _, advance := range []bool{false, true} {
		k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
			dep := object{"metadata": object{"uid": "deployment", "name": name, "namespace": "ns", "resourceVersion": "91", "ownerReferences": []any{object{"controller": true, "kind": "RhizaCluster", "uid": a.status.ref.UID}}}, "spec": object{"replicas": 3}}
			if r.Method == http.MethodPut {
				var body object
				if json.NewDecoder(r.Body).Decode(&body) != nil || nested(body, "metadata", "resourceVersion") != "91" || nested(body, "spec", "replicas") != float64(3) {
					t.Error("missing workload CAS or changed replica count")
				}
				dep = body
				if advance {
					asObject(dep["metadata"])["resourceVersion"] = "92"
				}
			}
			_ = json.NewEncoder(w).Encode(dep)
		})
		if err := fenceGuardScale(t.Context(), k, a.status); (err == nil) != advance {
			t.Fatalf("advance=%t: %v", advance, err)
		}
	}
}

func TestGuardScaleManualAndAutomaticRecovery(t *testing.T) {
	for _, automatic := range []bool{true, false} {
		ctx := t.Context()
		store, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
		a, err := LoadV1Alpha2Admission(ctx, store, ref)
		if err != nil {
			t.Fatal(err)
		}
		step := V1Alpha2ReplicaStep{DeploymentUID: a.Authority().Binding.DeploymentUID, DeploymentResourceVersion: "91", ConfigID: 1, From: 3, To: 4, ExpiresAt: time.Now().Add(-time.Minute)}
		a, _, err = updateV1Alpha2AdmissionStatus(ctx, store, a, func(status, auth map[string]json.RawMessage) {
			delete(auth, "pendingRequest")
			auth["pendingWrite"] = mustManagedJSON(false)
			status["replicaStep"] = mustManagedJSON(step)
		})
		if err != nil {
			t.Fatal(err)
		}
		ann := object{guardManual: ref.UID}
		since := time.Now().Add(-time.Minute)
		if automatic {
			ann = object{guardSource: ref.UID, guardSuspect: since.Format(time.RFC3339Nano)}
		}
		svc := incidentService(ref.UID, ann)
		k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) { _ = json.NewEncoder(w).Encode(svc) })
		g := &guardIntent{version: GuardOnlyVersion, kube: k, path: incidentPath, sourceSpec: a.status.object["spec"], sourceAuthority: a.Authority(), guardChecks: incidentChecks{func(context.Context, V1Alpha2GuardScope) error { return nil }}}
		if err := g.bind(svc, ref, nil); err != nil {
			t.Fatal(err)
		}
		req := V1Alpha2BeforeAckRequest{Source: ref, SourcePrefix: prefix, RequestID: g.requestID(ref), Target: stagedBeforeAckTarget(t, a.status), Guards: g}
		if automatic {
			req.Automatic = &V1Alpha2AutomaticAttempt{Authority: a.Authority(), AdminToken: "test", Policy: AutoPolicy{FailureGraceSeconds: 1, CooldownSeconds: 1, MaxRecoveriesPerDay: 1}, SuspectedSince: since}
		}
		down := func(context.Context, object, types.ClusterID, quepaxa.NodeID, string) (network.VoterRecoveryStatus, bool) {
			return network.VoterRecoveryStatus{}, false
		}
		result, err := executeBeforeAckRecovery(ctx, store, bucket, req, down)
		if err != nil {
			t.Fatalf("automatic=%t: %v", automatic, err)
		}
		if err := VerifyV1Alpha2BeforeAckTarget(ctx, store, bucket, req, result); err != nil {
			t.Fatal(err)
		}
		restart, err := LoadV1Alpha2Admission(ctx, store, ref)
		if err != nil || !matchesScaleReservation(restart.status, restart.Transition()) {
			t.Fatalf("reservation lost: %v", err)
		}
		req.Automatic = nil
		resume, err := executeBeforeAckRecovery(ctx, store, bucket, req, down)
		if err != nil || !reflect.DeepEqual(result, resume) {
			t.Fatalf("non-idempotent seal: %v", err)
		}
	}
}

func TestGuardScaleEnrolledLearner(t *testing.T) {
	applied := []types.NodeID{"n1", "n2", "n3"}
	scale := &guardScale{step: V1Alpha2ReplicaStep{From: 3, To: 4}, next: []types.NodeID{"n1", "n2", "n3", "n4"}}
	id, ok := scale.enrolledLearner(applied)
	if !ok || id != "n4" {
		t.Fatalf("enrolledLearner = (%q, %t), want (n4, true)", id, ok)
	}
	scaleDown := &guardScale{step: V1Alpha2ReplicaStep{From: 4, To: 3}, next: []types.NodeID{"n1", "n2", "n3"}}
	if _, ok := scaleDown.enrolledLearner([]types.NodeID{"n1", "n2", "n3", "n4"}); ok {
		t.Fatal("scale down unexpectedly reported enrolled learner")
	}
	if _, ok := (&guardScale{step: V1Alpha2ReplicaStep{From: 3, To: 4}}).enrolledLearner(applied); ok {
		t.Fatal("scale without closed repair unexpectedly reported enrolled learner")
	}
}
