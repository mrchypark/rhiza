package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestGuardRepairPreemptionReservesClosedAddThenRemove(t *testing.T) {
	ctx := t.Context()
	profile := phase9RuntimeProfile()
	profile.Storage.EnableReconfiguration = true
	f, a := repairTestSetupWithProfile(t, profile)
	boot, err := a.status.BootstrapPlan()
	if err != nil {
		t.Fatal(err)
	}
	ids := guardBootstrapVoterIDs(boot)
	f.plan.Sequence = V1Alpha2RepairAddThenRemove
	f.plan.OldNodeID = ids[0]
	f.plan.FinalVoterIDs = append(slices.Clone(ids[1:]), f.plan.Replacement.NodeID)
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
	g := &guardIntent{version: guardVersionFor(boot.Durability), originalUID: "service"}
	target := guardedRecoveryTarget(t, boot, phase2Ref, 3)
	req := V1Alpha2BeforeAckRequest{Guards: g, Source: phase2Ref, RequestID: g.requestID(phase2Ref), SourcePrefix: prefix, Target: target}
	if req.canPreempt(closed) {
		t.Fatal("non-automatic request without reserved transition must not preempt closed repair")
	}
	req.Automatic = &V1Alpha2AutomaticAttempt{Authority: closed.Authority()}
	if !req.canPreempt(closed) {
		t.Fatal("automatic guard request must be able to preempt closed 1-Pod repair")
	}

	// Target reusing the in-flight replacement member must be rejected.
	reused := target
	reused.Bootstrap.Members = slices.Clone(target.Bootstrap.Members)
	reused.Bootstrap.Members[0].PodUID = f.plan.Replacement.PodUID
	reused.Bootstrap.Members[0].Member.ID = f.plan.Replacement.NodeID
	badReq := req
	badReq.Target = reused
	if _, err := badReq.bindTarget(closed); err == nil {
		t.Fatal("target reusing closed repair replacement member was accepted")
	}

	r, err := req.bindTarget(closed)
	if err != nil {
		t.Fatal(err)
	}
	if r.repairPreemption == nil || !slices.Equal(r.repairPreemption.final, f.plan.FinalVoterIDs) {
		t.Fatal("lost closed 1-Pod replacement preemption state")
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
		t.Fatalf("restart lost repair preemption evidence: %v", err)
	}
	if !matchesRepairPreemptionReservation(reloaded.status, reloaded.Transition()) {
		t.Fatal("matchesRepairPreemptionReservation rejected valid reservation")
	}
	if _, _, err := FinishV1Alpha2Repair(ctx, f.store, reloaded, a.Authority(), repairCompletion(f.plan, "Abort")); err == nil {
		t.Fatal("closed repair aborted during reserved DR preemption")
	}
}

func TestGuardRepairPreemptionSealedMembership(t *testing.T) {
	cluster := func(config uint, ids []types.NodeID) quepaxa.Cluster {
		c := quepaxa.Cluster{ConfigID: config}
		for _, id := range ids {
			c.Members = append(c.Members, quepaxa.Member{ID: quepaxa.NodeID(id)})
		}
		return c
	}
	applied := []types.NodeID{"a", "b", "c"}
	final := []types.NodeID{"b", "c", "d"}
	empty := quepaxa.Cluster{}
	for _, tc := range []struct {
		name string
		seq  V1Alpha2RepairSequence
		mid  []types.NodeID
	}{
		{name: "addThenRemove", seq: V1Alpha2RepairAddThenRemove, mid: []types.NodeID{"a", "b", "c", "d"}},
		{name: "removeThenAdd", seq: V1Alpha2RepairRemoveThenAdd, mid: []types.NodeID{"b", "c"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rp := &guardRepairPreemption{configID: 5, sequence: tc.seq, replacementUID: "pod-d", replacementNode: "d", mid: tc.mid, final: final}
			r := beforeAckSealRequest{SourceVoterIDs: applied, repairPreemption: rp}
			c0 := cluster(5, applied)
			c1 := cluster(6, tc.mid)
			c2 := cluster(7, final)
			for _, step := range []struct {
				current, frozen quepaxa.Cluster
				valid           bool
			}{
				{c0, empty, true},
				{c0, c1, true},
				{c1, empty, true},
				{c1, c2, true},
				{c2, empty, true},
				{c0, c2, false},
				{c1, c0, false},
				{c2, c1, false},
				{cluster(4, applied), empty, false},
				{cluster(8, final), empty, false},
				{c0, cluster(6, []types.NodeID{"a", "b", "x"}), false},
			} {
				if err := r.verifyMembership(step.current, step.frozen); (err == nil) != step.valid {
					t.Fatalf("cut %+v: got err=%v, want valid=%t", step, err, step.valid)
				}
			}
		})
	}
}

func TestGuardRepairPreemptionProbeHealth(t *testing.T) {
	applied := []types.NodeID{"a", "b", "c"}
	mid := []types.NodeID{"a", "b", "c", "d"}
	final := []types.NodeID{"b", "c", "d"}
	rp := &guardRepairPreemption{configID: 1, sequence: V1Alpha2RepairAddThenRemove, mid: mid, final: final}
	reply := func(id string, cfg uint64, members []types.NodeID, quorum bool) v1alpha2ProbeResult {
		st := network.VoterRecoveryStatus{NodeID: id, ConfigID: cfg, Quorum: quorum, Ready: quorum}
		for _, m := range members {
			st.Members = append(st.Members, network.VoterRecoveryMember{NodeID: string(m), PeerURL: "peer"})
		}
		return v1alpha2ProbeResult{ok: true, status: st}
	}

	// Normal 1-Pod replacement: 2/3 original voters alive -> healthy, no DR.
	if n, r, q, _ := rp.probeHealth([]v1alpha2ProbeResult{reply("b", 1, applied, true), reply("c", 1, applied, true)}, applied); n != 3 || r != 2 || !q {
		t.Fatalf("healthy 2/3 original quorum treated as lost: voters=%d reachable=%d quorum=%t", n, r, q)
	}
	// Mid-repair ADD committed: 3/4 voters alive including replacement d -> healthy, no DR.
	if n, r, q, _ := rp.probeHealth([]v1alpha2ProbeResult{reply("b", 2, mid, true), reply("c", 2, mid, true), reply("d", 2, mid, true)}, applied); n != 4 || r != 3 || !q {
		t.Fatalf("healthy 3/4 intermediate quorum treated as lost: voters=%d reachable=%d quorum=%t", n, r, q)
	}
	// REMOVE committed before status persistence: 2/3 final voters (b + d) alive -> healthy, no DR.
	if n, r, q, _ := rp.probeHealth([]v1alpha2ProbeResult{reply("b", 3, final, true), reply("d", 3, final, true)}, applied); n != 3 || r != 2 || !q {
		t.Fatalf("healthy 2/3 final quorum treated as lost: voters=%d reachable=%d quorum=%t", n, r, q)
	}
	// Mixed configs cannot be pooled to manufacture quorum.
	if _, _, q, _ := rp.probeHealth([]v1alpha2ProbeResult{reply("b", 1, applied, true), reply("c", 2, mid, true), reply("d", 3, final, true)}, applied); q {
		t.Fatal("mixed configurations were pooled into a quorum")
	}
	// Cascading 2/3 loss during 1-Pod replacement: only 1 original voter left, replacement unreachable -> quorum lost.
	if _, _, q, _ := rp.probeHealth([]v1alpha2ProbeResult{reply("b", 1, applied, false)}, applied); q {
		t.Fatal("lost quorum during closed repair was reported healthy")
	}
}

func TestGuardRepairPreemptionAutomaticRecovery(t *testing.T) {
	ctx := t.Context()
	store, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
	a, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	boot, err := a.status.BootstrapPlan()
	if err != nil {
		t.Fatal(err)
	}
	init, err := LoadV1Alpha2ApplicationInit(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	ids := guardBootstrapVoterIDs(boot)
	repPodUID := "replacement-pod-uid"
	repNodeID := mustManagedNodeID(t, repPodUID)
	var repKey quepaxa.PublicKey
	repKey[0] = 0x99
	final := append(slices.Clone(ids[1:]), types.NodeID(repNodeID))
	slices.Sort(final)
	plan := V1Alpha2RepairPlan{
		Sequence:            V1Alpha2RepairAddThenRemove,
		OperationID:         "repair-preempt-1",
		ClusterUID:          ref.UID,
		Generation:          a.Authority().Generation,
		DeploymentUID:       a.Authority().Binding.DeploymentUID,
		StorageID:           a.Authority().Binding.StorageID,
		ExpectedConfigID:    1,
		OldNodeID:           ids[0],
		OldWALIdentity:      "1111111111111111111111111111111111111111111111111111111111111111",
		BootstrapPlanDigest: init.Assignment().Plan.BootstrapPlanDigest,
		FinalVoterIDs:       final,
		Replacement: V1Alpha2RepairMember{
			PodName:   "rhiza-rep-0",
			PodUID:    repPodUID,
			NodeID:    types.NodeID(repNodeID),
			PublicKey: repKey,
			PeerURL:   "quic://10.0.0.99:9090",
		},
	}
	closed, _, err := updateV1Alpha2AdmissionStatus(ctx, store, a, func(status, auth map[string]json.RawMessage) {
		delete(auth, "pendingRequest")
		auth["pendingWrite"] = mustManagedJSON(false)
		status["repair"] = mustManagedJSON(V1Alpha2RepairRecord{Plan: plan, State: "Closed"})
	})
	if err != nil {
		t.Fatal(err)
	}
	since := time.Now().Add(-time.Minute)
	ann := object{guardSource: ref.UID, guardSuspect: since.Format(time.RFC3339Nano)}
	svc := incidentService(ref.UID, ann)
	k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) { _ = json.NewEncoder(w).Encode(svc) })
	g := &guardIntent{
		version:         BeforeAckVersion,
		kube:            k,
		path:            incidentPath,
		sourceSpec:      closed.status.object["spec"],
		sourceAuthority: closed.Authority(),
		guardChecks:     incidentChecks{func(context.Context, V1Alpha2GuardScope) error { return nil }},
	}
	if err := g.bind(svc, ref, nil); err != nil {
		t.Fatal(err)
	}
	req := V1Alpha2BeforeAckRequest{
		Source:       ref,
		SourcePrefix: prefix,
		RequestID:    g.requestID(ref),
		Target:       stagedBeforeAckTarget(t, closed.status),
		Guards:       g,
		Automatic: &V1Alpha2AutomaticAttempt{
			Authority:      closed.Authority(),
			AdminToken:     "test",
			Policy:         AutoPolicy{FailureGraceSeconds: 1, CooldownSeconds: 1, MaxRecoveriesPerDay: 1},
			SuspectedSince: since,
		},
	}
	down := func(context.Context, object, types.ClusterID, quepaxa.NodeID, string) (network.VoterRecoveryStatus, bool) {
		return network.VoterRecoveryStatus{}, false
	}
	result, err := executeBeforeAckRecovery(ctx, store, bucket, req, down)
	if err != nil {
		t.Fatalf("executeBeforeAckRecovery during closed repair: %v", err)
	}
	if err := VerifyV1Alpha2BeforeAckTarget(ctx, store, bucket, req, result); err != nil {
		t.Fatal(err)
	}
	restart, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil || !matchesRepairPreemptionReservation(restart.status, restart.Transition()) {
		t.Fatalf("repair preemption reservation lost after reload: %v", err)
	}
	req.Automatic = nil
	resume, err := executeBeforeAckRecovery(ctx, store, bucket, req, down)
	if err != nil || !reflect.DeepEqual(result, resume) {
		t.Fatalf("non-idempotent resume after closed repair preemption: %v", err)
	}
}

func TestGuardWritersAllowsRunningClosedReplacementPod(t *testing.T) {
	p := testGuardProfile()
	p.Storage.AdminToken = "admin-token-0123456789"
	replicas := int32(3)
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "sql", UID: "c1"}
	spec := V1Alpha2ClusterSpec{
		LogicalID:           "logical",
		ApplicationProtocol: p.ApplicationProtocol,
		RuntimeProfileRef:   &V1Alpha2RuntimeProfileRef{Name: p.ProfileSecretName},
		Replicas:            &replicas,
		Workload: V1Alpha2Workload{
			PodTemplate: V1Alpha2PodTemplate{
				Spec: V1Alpha2PodSpec{
					Containers: []V1Alpha2Container{{
						Name:           "app",
						Image:          p.WriterImage,
						Ports:          []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8080}},
						ReadinessProbe: &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Port: 8080, Path: "/readyz"}},
					}},
				},
			},
		},
	}
	members := make([]V1Alpha2BootstrapMember, 0, 3)
	for i := 1; i <= 3; i++ {
		pod := fmt.Sprintf("pod-%d", i)
		var key quepaxa.PublicKey
		key[0] = byte(i)
		members = append(members, V1Alpha2BootstrapMember{
			PodUID: pod,
			Member: quepaxa.Member{
				ID:        mustManagedNodeID(t, pod),
				PeerURL:   fmt.Sprintf("quic://10.0.0.%d:1234", i),
				PublicKey: key,
			},
		})
	}
	slices.SortFunc(members, func(a, b V1Alpha2BootstrapMember) int {
		if a.Member.ID < b.Member.ID {
			return -1
		}
		if a.Member.ID > b.Member.ID {
			return 1
		}
		return 0
	})
	plan, boot, err := BuildV1Alpha2RuntimePlan(ref, spec.LogicalID, "dep-uid", p, members)
	if err != nil {
		t.Fatal(err)
	}
	podSpec, err := V1Alpha2ManagedSQLPodSpec(ref, p, spec.Workload.PodTemplate.Spec.Containers, runtimeProfileKey(spec.RuntimeProfileRef))
	if err != nil {
		t.Fatal(err)
	}
	if err := ApplyV1Alpha2PodTemplate(podSpec, spec.Workload.PodTemplate); err != nil {
		t.Fatal(err)
	}
	var tplSpec object
	if err := decodeV1Alpha2(mustMarshal(podSpec), &tplSpec); err != nil {
		t.Fatal(err)
	}
	rawProfile, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	repUID := "pod-replacement"
	repNode := types.NodeID(mustManagedNodeID(t, repUID))
	stage := guardStage{
		repairPreemption: &guardRepairPreemption{
			configID:        1,
			sequence:        V1Alpha2RepairAddThenRemove,
			replacementUID:  repUID,
			replacementNode: repNode,
		},
		Spec:       spec,
		Deployment: "dep",
		Target: V1Alpha2BeforeAckTarget{
			Ref:        ref,
			Assignment: plan,
			Bootstrap:  boot,
		},
	}

	makeRunningPod := func(uid, ip string) object {
		return object{
			"metadata": object{
				"uid":    uid,
				"labels": object{guardClusterLabel: ref.UID, guardGenerationLabel: "0"},
				"ownerReferences": []any{
					object{"kind": "ReplicaSet", "uid": "rs-uid", "controller": true},
				},
			},
			"spec": tplSpec,
			"status": object{
				"phase": "Running",
				"podIP": ip,
				"containerStatuses": []any{
					object{"name": "app", "ready": true, "started": true, "state": object{"running": object{"startedAt": "2026-01-01T00:00:00Z"}}},
				},
			},
		}
	}
	makePendingPod := func(uid string) object {
		return object{
			"metadata": object{
				"uid":    uid,
				"labels": object{guardClusterLabel: ref.UID, guardGenerationLabel: "0"},
				"ownerReferences": []any{
					object{"kind": "ReplicaSet", "uid": "rs-uid", "controller": true},
				},
			},
			"spec": tplSpec,
			"status": object{
				"phase": "Pending",
				"containerStatuses": []any{
					object{"name": "app", "ready": false, "started": false, "state": object{"waiting": object{"reason": "PodInitializing"}}},
				},
			},
		}
	}

	pods := []object{
		makeRunningPod(members[1].PodUID, "10.0.0.2"), // 1 surviving voter
		makeRunningPod(repUID, "10.0.0.9"),            // running closed replacement pod
		makePendingPod("new-init-pod-1"),              // init-gated replacement for deleted voter
		makePendingPod("new-init-pod-2"),              // init-gated replacement for deleted voter
	}
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/namespaces/ns/secrets/"+p.ProfileSecretName, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"immutable": true,
			"metadata":  map[string]any{"name": p.ProfileSecretName, "namespace": "ns", "uid": "sec-uid"},
			"data":      map[string]any{runtimeProfileKey(spec.RuntimeProfileRef): rawProfile},
		})
	})
	mux.HandleFunc("/apis/apps/v1/namespaces/ns/deployments/dep", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"metadata": map[string]any{
				"uid":             "dep-uid",
				"generation":      2,
				"annotations":     map[string]any{"deployment.kubernetes.io/revision": "1"},
				"ownerReferences": []any{map[string]any{"kind": "RhizaCluster", "uid": ref.UID, "controller": true}},
			},
			"spec": map[string]any{
				"replicas": 4,
				"template": map[string]any{"spec": tplSpec},
			},
		})
	})
	mux.HandleFunc("/apis/apps/v1/namespaces/ns/replicasets", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"items": []any{map[string]any{
				"metadata": map[string]any{
					"uid":             "rs-uid",
					"annotations":     map[string]any{"deployment.kubernetes.io/revision": "1"},
					"ownerReferences": []any{map[string]any{"kind": "Deployment", "uid": "dep-uid", "controller": true}},
				},
				"spec": map[string]any{"replicas": 4, "template": map[string]any{"spec": tplSpec}},
			}},
		})
	})
	mux.HandleFunc("/api/v1/namespaces/ns/pods", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"items": pods})
	})
	srv := httptest.NewTLSServer(mux)
	defer srv.Close()
	k := &Kubernetes{BaseURL: srv.URL, Namespace: "ns", TokenFile: tokenFile, Client: srv.Client()}
	gw := &guardWriters{kube: k, profile: p, source: stage}
	got, err := gw.verifySourceWriters(t.Context(), stage)
	if err != nil {
		t.Fatalf("verifySourceWriters rejected running closed replacement pod: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 probeable pods (1 surviving voter + 1 running closed replacement), got %d", len(got))
	}

	// Terminating and Failed/Evicted voter pods alongside replacement pods must
	// not deadlock DR with "unknown or replaced writer" or "writer inventory incomplete".
	terminatingVoter := makeRunningPod(members[0].PodUID, "10.0.0.1")
	asObject(terminatingVoter["metadata"])["deletionTimestamp"] = "2026-01-01T00:00:05Z"
	failedVoter := makeRunningPod(members[2].PodUID, "10.0.0.3")
	asObject(failedVoter["status"])["phase"] = "Failed"
	pods = append(pods, terminatingVoter, failedVoter)
	got, err = gw.verifySourceWriters(t.Context(), stage)
	if err != nil {
		t.Fatalf("verifySourceWriters rejected terminating/failed voters: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 probeable pods (excluding terminating/failed voters), got %d", len(got))
	}

	// Sibling guardScale flow: Pending learner (no podIP) and Running learner
	// during scale-up must both be handled cleanly.
	learnerUID := "pod-learner"
	learnerNode := types.NodeID(mustManagedNodeID(t, learnerUID))
	scaleStage := guardStage{
		scale: &guardScale{
			step: V1Alpha2ReplicaStep{From: 3, To: 4, ConfigID: 1},
			next: append(slices.Clone(guardBootstrapVoterIDs(boot)), learnerNode),
		},
		Spec:       spec,
		Deployment: "dep",
		Target:     stage.Target,
	}
	slices.Sort(scaleStage.scale.next)
	gw.source = scaleStage
	pods = []object{
		makeRunningPod(members[0].PodUID, "10.0.0.1"),
		makeRunningPod(members[1].PodUID, "10.0.0.2"),
		makeRunningPod(members[2].PodUID, "10.0.0.3"),
		makePendingPod(learnerUID),
	}
	got, err = gw.verifySourceWriters(t.Context(), scaleStage)
	if err != nil {
		t.Fatalf("verifySourceWriters rejected pending enrolled learner: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 probeable pods with pending learner, got %d", len(got))
	}
	pods[3] = makeRunningPod(learnerUID, "10.0.0.4")
	got, err = gw.verifySourceWriters(t.Context(), scaleStage)
	if err != nil {
		t.Fatalf("verifySourceWriters rejected running enrolled learner: %v", err)
	}
	if len(got) != 4 {
		t.Fatalf("expected 4 probeable pods with running learner, got %d", len(got))
	}
}
