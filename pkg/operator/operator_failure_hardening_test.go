package operator

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/fencing"
	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestSameGuardTargetSpecIgnoresOperationalToggles(t *testing.T) {
	grace30 := int64(30)
	grace90 := int64(90)
	ret60 := int64(60)
	ret300 := int64(300)
	enabled := true
	disabled := false

	live := V1Alpha2ClusterSpec{
		LogicalID:                   "app",
		AutomaticRecovery:           "A",
		FailureGraceSeconds:         &grace30,
		ProvisionalRetentionSeconds: &ret60,
		PodDisruptionBudget:         &V1Alpha2PodDisruptionBudgetSpec{Enabled: &enabled},
	}
	desired := V1Alpha2ClusterSpec{
		LogicalID:                   "app",
		AutomaticRecovery:           "B",
		FailureGraceSeconds:         &grace90,
		ProvisionalRetentionSeconds: &ret300,
		PodDisruptionBudget:         &V1Alpha2PodDisruptionBudgetSpec{Enabled: &disabled},
	}
	var liveObj map[string]any
	if err := json.Unmarshal(mustMarshal(live), &liveObj); err != nil {
		t.Fatal(err)
	}
	if !sameGuardTargetSpec(liveObj, mustMarshal(desired)) {
		t.Fatal("expected operational policy toggles to be ignored in sameGuardTargetSpec")
	}
	desired.LogicalID = "different"
	if sameGuardTargetSpec(liveObj, mustMarshal(desired)) {
		t.Fatal("expected real spec mismatch to fail sameGuardTargetSpec")
	}
}

func TestGuardRetainedVoterRestartAllowsPreHandoffAbortedAndRemoveThenAdd(t *testing.T) {
	var keyD quepaxa.PublicKey
	keyD[0] = 4
	saved := V1Alpha2RepairPlan{
		Sequence:         V1Alpha2RepairAddThenRemove,
		ExpectedConfigID: 1,
		OldNodeID:        "n1",
		Replacement: V1Alpha2RepairMember{
			NodeID:    "n4",
			PodUID:    "pod-4",
			PeerURL:   "quic://10.0.0.4:9090",
			PublicKey: keyD,
		},
		FinalVoterIDs: []opcontract.NodeID{"n2", "n3", "n4"},
	}
	applied := []opcontract.NodeID{"n2", "n3", "n4"}

	// Case 1: Later repair aborted BEFORE PreparedHandoff was captured.
	abortedPreHandoff := V1Alpha2RepairRecord{
		State: "Aborted",
		Plan: V1Alpha2RepairPlan{
			Sequence:         V1Alpha2RepairAdd,
			ExpectedConfigID: 3,
			Replacement:      V1Alpha2RepairMember{NodeID: "n5", PodUID: "pod-5"},
			FinalVoterIDs:    []opcontract.NodeID{"n2", "n3", "n4", "n5"},
		},
		Completion: &V1Alpha2RepairCompletion{
			Kind:     "Abort",
			ConfigID: 3,
		},
	}
	if !guardRetainedVoterRestart(applied, abortedPreHandoff, saved) {
		t.Fatal("expected pre-handoff Aborted repair to allow previously-repaired voter D to restart")
	}

	// Case 2: Later removeThenAdd repair with Survivors handoff (PreparedConfig == nil).
	removeThenAdd := V1Alpha2RepairRecord{
		State: "Closed",
		Plan: V1Alpha2RepairPlan{
			Sequence:         V1Alpha2RepairRemoveThenAdd,
			ExpectedConfigID: 3,
			OldNodeID:        "n2",
			Replacement:      V1Alpha2RepairMember{NodeID: "n5", PodUID: "pod-5"},
			FinalVoterIDs:    []opcontract.NodeID{"n3", "n4", "n5"},
		},
		PreparedHandoff: &V1Alpha2RepairHandoff{
			Survivors: quepaxa.Cluster{
				ConfigID: 4,
				Members: []quepaxa.Member{
					{ID: "n3", WALIdentity: "wal-3"},
					{ID: "n4", WALIdentity: "wal-4", PublicKey: keyD, PeerURL: "quic://10.0.0.4:9090"},
				},
			},
		},
	}
	if !guardRetainedVoterRestart(applied, removeThenAdd, saved) {
		t.Fatal("expected removeThenAdd repair with Survivors handoff to allow retained voter D to restart")
	}
}

func TestFencingExecutorAuthenticateAllowsDeletingPodForShutdownActions(t *testing.T) {
	id := fencing.Identity{
		SourceClusterID: "cluster-1",
		NodeID:          "sts-0",
		PodUID:          "pod-uid-0",
		RunID:           "run-1",
	}
	kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/tokenreviews"):
			return phase2Response(200, `{
				"status": {
					"authenticated": true,
					"audiences": ["rhiza-fencer"],
					"user": {
						"username": "system:serviceaccount:ns:default",
						"extra": {
							"authentication.kubernetes.io/pod-uid": ["pod-uid-0"],
							"authentication.kubernetes.io/pod-name": ["sts-0"]
						}
					}
				}
			}`), nil
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods/sts-0"):
			return phase2Response(200, `{
				"metadata": {
					"name": "sts-0",
					"namespace": "ns",
					"uid": "pod-uid-0",
					"deletionTimestamp": "2027-01-02T15:00:00Z",
					"annotations": {"`+fencingProtocolAnnotation+`": "1"},
					"ownerReferences": [{"kind": "StatefulSet", "name": "sts", "uid": "sts-uid", "controller": true}]
				},
				"spec": {
					"containers": [{
						"name": "rhiza",
						"command": ["/usr/local/bin/rhiza-fencer"],
						"args": ["supervise", "--", "/usr/local/bin/rhiza"],
						"securityContext": {"allowPrivilegeEscalation": false, "capabilities": {"drop": ["ALL"]}},
						"env": [{"name": "RHIZA_CLUSTER_ID", "value": "cluster-1"}]
					}]
				}
			}`), nil
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/statefulsets/sts"):
			return phase2Response(200, `{"metadata":{"name":"sts","namespace":"ns","uid":"sts-uid"}}`), nil
		}
		return phase2Response(404, ""), nil
	}).Kube
	kube.Namespace = "ns"
	exec := &FencingExecutor{Kube: kube}

	// Register/bind must STILL reject terminating Pods.
	if _, err := exec.authenticate(t.Context(), "Bearer tok", id, false); err == nil {
		t.Fatal("expected terminating Pod to be rejected when allowDeleting=false")
	}
	// Stop/drain/exit/never-bound-exit must be allowed for terminating Pods.
	uid, err := exec.authenticate(t.Context(), "Bearer tok", id, true)
	if err != nil || uid != "sts-uid" {
		t.Fatalf("expected terminating Pod to authenticate when allowDeleting=true, got uid=%q err=%v", uid, err)
	}
}

func TestAbandonAndCrossGenRepairInReplicaScaleStatus(t *testing.T) {
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "cluster", UID: "uid"}
	future := time.Now().Add(5 * time.Minute).UTC().Format(time.RFC3339Nano)
	rawCluster := seededManagedClusterJSON(t, "", "example/sql@sha256:"+strings.Repeat("2", 64))
	var parsed map[string]any
	if err := json.Unmarshal(rawCluster, &parsed); err != nil {
		t.Fatal(err)
	}
	specMap := parsed["spec"].(map[string]any)
	specMap["replicas"] = 4
	statusMap := parsed["status"].(map[string]any)
	authMap := statusMap["authority"].(map[string]any)
	authMap["generation"] = 1
	depUID := authMap["binding"].(map[string]any)["deploymentUID"].(string)
	statusMap["replicaStep"] = map[string]any{
		"generation":                1,
		"deploymentUID":             depUID,
		"deploymentResourceVersion": "5",
		"configID":                  1,
		"from":                      3,
		"to":                        4,
		"expiresAt":                 future,
	}
	// Historical Completed 1-Pod replacement repair from Generation 0 (ConfigID 4).
	var replKey quepaxa.PublicKey
	replKey[0] = 9
	oldGenRemoved := mustManagedNodeID(t, "old-p0")
	oldGenReplID := mustManagedNodeID(t, "old-p4")
	oldGenVoters := []opcontract.NodeID{
		mustManagedNodeID(t, "old-p1"),
		mustManagedNodeID(t, "old-p2"),
		oldGenReplID,
	}
	slices.Sort(oldGenVoters)
	appInitMap := statusMap["applicationInit"].(map[string]any)
	planMap := appInitMap["plan"].(map[string]any)
	bootDigest := planMap["bootstrapPlanDigest"].(string)
	oldPlan := V1Alpha2RepairPlan{
		OperationID:         "op-old-gen",
		Sequence:            V1Alpha2RepairRemoveThenAdd,
		ClusterUID:          ref.UID,
		Generation:          0,
		DeploymentUID:       depUID,
		StorageID:           authMap["binding"].(map[string]any)["storageID"].(string),
		ExpectedConfigID:    2,
		OldNodeID:           oldGenRemoved,
		OldWALIdentity:      "old-wal",
		BootstrapPlanDigest: bootDigest,
		Replacement: V1Alpha2RepairMember{
			NodeID:    oldGenReplID,
			PodName:   "old-pod-4",
			PodUID:    "old-p4",
			PeerURL:   "quic://10.0.0.4:9090",
			PublicKey: replKey,
		},
		FinalVoterIDs: oldGenVoters,
	}
	statusMap["repair"] = V1Alpha2RepairRecord{
		State: "Completed",
		Plan:  oldPlan,
		Completion: &V1Alpha2RepairCompletion{
			OperationID:      "op-old-gen",
			PlanDigest:       oldPlan.Digest(),
			ExpectedConfigID: oldPlan.ExpectedConfigID,
			Kind:             "Terminal",
			ConfigID:         4,
			Slot:             10,
			Hash:             strings.Repeat("b", 64),
			FinalVoterIDs:    oldGenVoters,
		},
	}
	objBytes, err := json.Marshal(parsed)
	if err != nil {
		t.Fatal(err)
	}

	var putBody map[string]json.RawMessage
	store := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodGet {
			return phase2Response(200, string(objBytes)), nil
		}
		if err := json.NewDecoder(r.Body).Decode(&putBody); err != nil {
			return phase2Response(400, err.Error()), nil
		}
		var meta map[string]any
		_ = json.Unmarshal(putBody["metadata"], &meta)
		meta["resourceVersion"] = "999"
		putBody["metadata"], _ = json.Marshal(meta)
		b, _ := json.Marshal(putBody)
		return phase2Response(200, string(b)), nil
	})
	adm, err := LoadV1Alpha2Admission(t.Context(), store, ref)
	if err != nil {
		t.Fatal(err)
	}

	// AppliedVoterIDs must NOT return old Generation 0 voters.
	ids, err := adm.AppliedVoterIDs()
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 3 || slices.Contains(ids, oldGenReplID) {
		t.Fatalf("AppliedVoterIDs=%v, must ignore prior-generation repair", ids)
	}

	// validateV1Alpha2ReplicaRepairStep must NOT be blocked by prior-generation repair ConfigID=3.
	addPlan := V1Alpha2RepairPlan{
		Generation:       1,
		Sequence:         V1Alpha2RepairAdd,
		ExpectedConfigID: 1,
		FinalVoterIDs:    append(slices.Clone(ids), "n4"),
	}
	if err := validateV1Alpha2ReplicaRepairStep(adm, addPlan); err != nil {
		t.Fatalf("expected cross-gen repair to allow new add plan, got: %v", err)
	}

	// GuardScaleState must also ignore prior-generation Completed repairs when a new generation replicaStep is active.
	if _, err := guardScaleState(adm.status); err != nil {
		t.Fatalf("expected guardScaleState to ignore prior-generation Completed repair, got: %v", err)
	}

	// AbandonV1Alpha2ReplicaStep must succeed despite historical Completed repair.
	_, obs, err := AbandonV1Alpha2ReplicaStep(t.Context(), store, adm, adm.Authority(), 3)
	if err != nil || obs != V1Alpha2CASApplied {
		t.Fatalf("expected AbandonV1Alpha2ReplicaStep to succeed, got obs=%s err=%v", obs, err)
	}
}

func TestMembershipPodsSkipsMissingAndTerminatingVoters(t *testing.T) {
	kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/pods/sts-0"):
			return phase2Response(200, `{"metadata":{"name":"sts-0","uid":"u0"}}`), nil
		case strings.HasSuffix(r.URL.Path, "/pods/sts-1"):
			return phase2Response(404, `{"reason":"NotFound"}`), nil
		case strings.HasSuffix(r.URL.Path, "/pods/sts-2"):
			return phase2Response(200, `{"metadata":{"name":"sts-2","uid":"u2","deletionTimestamp":"2027-01-02T15:00:00Z"}}`), nil
		}
		return phase2Response(500, "unexpected"), nil
	}).Kube
	kube.Namespace = "ns"
	ctrl := &Controller{Kube: kube}
	pods, err := ctrl.membershipPods(t.Context(), []VoterPod{
		{NodeID: "sts-0", Pod: "sts-0"},
		{NodeID: "sts-1", Pod: "sts-1"},
		{NodeID: "sts-2", Pod: "sts-2"},
	})
	if err != nil {
		t.Fatalf("membershipPods failed: %v", err)
	}
	if len(pods) != 1 || pods["sts-0"] == nil {
		t.Fatalf("expected only healthy sts-0 returned, got %v", pods)
	}
}

func TestInitializeV1Alpha2ListRecoversPerClusterPanic(t *testing.T) {
	img := "example/app@sha256:" + strings.Repeat("1", 64)
	listJSON := `{
		"apiVersion":"rhiza.mrchypark.dev/v1alpha2",
		"kind":"RhizaClusterList",
		"metadata":{"resourceVersion":"1"},
		"items":[
			{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","metadata":{"name":"bad","namespace":"ns","uid":"u-bad","resourceVersion":"1"},"spec":{"logicalID":"bad","replicas":3,"genesisIntent":"Create","workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"` + img + `"}]}}}}},
			{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","metadata":{"name":"good","namespace":"ns","uid":"u-good","resourceVersion":"1"},"spec":{"logicalID":"good","replicas":3,"genesisIntent":"Create","workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"` + img + `"}]}}}}}
		]
	}`
	kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		return phase2Response(200, listJSON), nil
	}).Kube
	kube.Namespace = "ns"

	var goodReconciled atomic.Bool
	err := initializeV1Alpha2ListWithContext(t.Context(), kube, func(_ context.Context, ref V1Alpha2ClusterRef) error {
		if ref.Name == "bad" {
			panic("simulated nil pointer in single cluster")
		}
		goodReconciled.Store(true)
		return nil
	})
	if err != nil {
		t.Fatalf("initializeV1Alpha2ListWithContext returned error: %v", err)
	}
	if !goodReconciled.Load() {
		t.Fatal("sibling cluster 'good' was not reconciled after 'bad' panicked")
	}
}

func TestPruneOrphanedPartitionReadersRequiresOwnershipAndDeletionAllowlist(t *testing.T) {
	var mu sync.Mutex
	var deletedPaths []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodGet:
			if strings.HasSuffix(r.URL.Path, "/deployments") {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"items": []map[string]any{
						{
							"metadata": map[string]any{
								"name":      "unowned-dep",
								"namespace": "ns",
								"uid":       "uid-unowned",
								"labels":    map[string]any{partitionReaderRoleLabel: partitionReaderRoleValue, partitionReaderClusterLabel: "uid-1"},
							},
						},
						{
							"metadata": map[string]any{
								"name":      "owned-dep",
								"namespace": "ns",
								"uid":       "uid-owned",
								"labels":    map[string]any{partitionReaderRoleLabel: partitionReaderRoleValue, partitionReaderClusterLabel: "uid-1"},
								"ownerReferences": []map[string]any{{
									"kind": "RhizaCluster", "uid": "uid-1", "controller": true,
								}},
							},
						},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		case http.MethodDelete:
			deletedPaths = append(deletedPaths, r.URL.Path)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "Success"})
		}
	}))
	defer srv.Close()

	tok := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tok, []byte("tok"), 0o600); err != nil {
		t.Fatal(err)
	}
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "app", UID: "uid-1"}

	// Without ConfigureDeletion, deleting even an owned Deployment must fail closed.
	kubeBlocked := &Kubernetes{BaseURL: srv.URL, Namespace: "ns", TokenFile: tok, Client: srv.Client()}
	if err := pruneOrphanedPartitionReaders(t.Context(), kubeBlocked, ref, map[string]bool{}); err == nil {
		t.Fatal("expected deletion to be refused when ConfigureDeletion is unset")
	}

	// With ConfigureDeletion, ONLY owned-dep is deleted; unowned-dep is untouched.
	kubeAllowed := &Kubernetes{BaseURL: srv.URL, Namespace: "ns", TokenFile: tok, Client: srv.Client()}
	kubeAllowed.ConfigureDeletion("ns", "ns")
	if err := pruneOrphanedPartitionReaders(t.Context(), kubeAllowed, ref, map[string]bool{}); err != nil {
		t.Fatalf("pruneOrphanedPartitionReaders failed: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(deletedPaths) != 1 || !strings.HasSuffix(deletedPaths[0], "/owned-dep") {
		t.Fatalf("expected only owned-dep deleted, got %v", deletedPaths)
	}
}

func TestManagedResourcesAcceptableAcceptsCanonicalizedPartialResources(t *testing.T) {
	want := json.RawMessage(`{"requests":{"cpu":"1000m","memory":"512Mi"},"limits":{"cpu":"2000m","memory":"1024Mi"}}`)
	got := json.RawMessage(`{"requests":{"cpu":"1","memory":"512Mi"},"limits":{"cpu":"2","memory":"1Gi"}}`)
	if !managedResourcesAcceptable(got, want) {
		t.Fatal("expected Kubernetes-canonicalized partial resources (without ephemeral-storage) to be accepted")
	}
}

func TestManagedCandidateSpecMatchesNormalizesTolerationOperatorEqual(t *testing.T) {
	want := json.RawMessage(`{
		"replicas": 3,
		"template": {
			"metadata": {"labels": {"app": "rhiza"}},
			"spec": {
				"tolerations": [{"key":"dedicated","value":"rhiza","effect":"NoSchedule"}],
				"initContainers": [],
				"containers": [{"name":"app","image":"example/app@sha256:` + strings.Repeat("1", 64) + `"}]
			}
		}
	}`)
	actual := json.RawMessage(`{
		"replicas": 3,
		"template": {
			"metadata": {"labels": {"app": "rhiza"}},
			"spec": {
				"tolerations": [{"key":"dedicated","operator":"Equal","value":"rhiza","effect":"NoSchedule"}],
				"initContainers": [],
				"containers": [{"name":"app","image":"example/app@sha256:` + strings.Repeat("1", 64) + `","imagePullPolicy":"IfNotPresent","resources":{},"terminationMessagePath":"/dev/termination-log","terminationMessagePolicy":"File"}]
			}
		}
	}`)
	if !managedCandidateSpecMatches(actual, want) {
		t.Fatal("expected managedCandidateSpecMatches to accept K8s-defaulted toleration operator=Equal")
	}
}

func TestModeRequestPersistDoesNotMutatePhaseOnFailure(t *testing.T) {
	kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		return phase2Response(503, `{"message":"apiserver unavailable"}`), nil
	}).Kube
	kube.Namespace = "ns"
	req := &modeRequest{
		APIVersion: modeVersion,
		Kind:       "RhizaModeTransition",
		Metadata:   modeMetadata{Name: "t1", Namespace: "ns", UID: "u1", ResourceVersion: "7", Generation: 1},
		Status:     modeStatus{Phase: "Stopping"},
	}
	if err := req.persist(t.Context(), kube, "Signing"); err == nil {
		t.Fatal("expected persist error on 503")
	}
	if req.Status.Phase != "Stopping" {
		t.Fatalf("failed persist mutated r.Status.Phase to %q, want Stopping", req.Status.Phase)
	}
	// Ensure types import stays meaningful for future guard profile assertions.
	_ = types.ObjectStoreDurabilityBeforeAck
}

func TestSameAdmissionReservationStateDetectsReplicaCheckAndAppliedVoterChanges(t *testing.T) {
	base := V1Alpha2AdmissionSnapshot{
		status: V1Alpha2StatusSnapshot{
			object: map[string]json.RawMessage{
				"spec": json.RawMessage(`{"logicalID":"app"}`),
			},
			authorityRaw: json.RawMessage(`{}`),
		},
	}
	if !sameAdmissionReservationState(base, base) {
		t.Fatal("identical admission snapshots must match")
	}

	withCheck := base
	withCheck.status.replicaCheck = &V1Alpha2ReplicaCheck{ID: "chk-1", DeploymentResourceVersion: "5"}
	if sameAdmissionReservationState(withCheck, base) {
		t.Fatal("sameAdmissionReservationState must return false when replicaCheck changes")
	}

	count4 := int32(4)
	withCount := base
	withCount.status.appliedVoterCount = &count4
	if sameAdmissionReservationState(withCount, base) {
		t.Fatal("sameAdmissionReservationState must return false when appliedVoterCount changes")
	}

	withIDs := base
	withIDs.status.appliedVoterIDs = []opcontract.NodeID{"n1", "n2", "n3"}
	if sameAdmissionReservationState(withIDs, base) {
		t.Fatal("sameAdmissionReservationState must return false when appliedVoterIDs changes")
	}
}

func TestAppliedVoterIDsIgnoresAddLeaveBeforeReplicaStepCommit(t *testing.T) {
	rawCluster := seededManagedClusterJSON(t, "", "example/sql@sha256:"+strings.Repeat("2", 64))
	var parsed map[string]any
	if err := json.Unmarshal(rawCluster, &parsed); err != nil {
		t.Fatal(err)
	}
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "cluster", UID: "uid"}
	statusMap := parsed["status"].(map[string]any)
	authMap := statusMap["authority"].(map[string]any)
	authMap["generation"] = 1
	depUID := authMap["binding"].(map[string]any)["deploymentUID"].(string)
	storageID := authMap["binding"].(map[string]any)["storageID"].(string)
	bootDigest := statusMap["applicationInit"].(map[string]any)["plan"].(map[string]any)["bootstrapPlanDigest"].(string)
	parsed["spec"].(map[string]any)["replicas"] = 4

	store := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		b, _ := json.Marshal(parsed)
		return phase2Response(200, string(b)), nil
	})
	baseAdm, err := LoadV1Alpha2Admission(t.Context(), store, ref)
	if err != nil {
		t.Fatal(err)
	}
	baseIDs, err := baseAdm.AppliedVoterIDs()
	if err != nil || len(baseIDs) != 3 {
		t.Fatalf("base AppliedVoterIDs=%v err=%v", baseIDs, err)
	}

	var replKey quepaxa.PublicKey
	replKey[0] = 7
	newVoter := mustManagedNodeID(t, "pod-add-4")
	finalVoters := append(slices.Clone(baseIDs), newVoter)
	slices.Sort(finalVoters)
	addPlan := V1Alpha2RepairPlan{
		OperationID:         "op-add-4",
		Sequence:            V1Alpha2RepairAdd,
		ClusterUID:          ref.UID,
		Generation:          1,
		DeploymentUID:       depUID,
		StorageID:           storageID,
		ExpectedConfigID:    1,
		BootstrapPlanDigest: bootDigest,
		Replacement: V1Alpha2RepairMember{
			NodeID:    newVoter,
			PodName:   "pod-add-4",
			PodUID:    "pod-add-4",
			PeerURL:   "quic://10.0.0.4:9090",
			PublicKey: replKey,
		},
		FinalVoterIDs: finalVoters,
	}
	snap := baseAdm.status
	snap.replicaStep = &V1Alpha2ReplicaStep{
		Generation:                1,
		DeploymentUID:             depUID,
		DeploymentResourceVersion: "5",
		ConfigID:                  1,
		From:                      3,
		To:                        4,
		ExpiresAt:                 time.Now().Add(5 * time.Minute).UTC(),
	}
	snap.repair = &V1Alpha2RepairRecord{
		State: "Completed",
		Plan:  addPlan,
		Completion: &V1Alpha2RepairCompletion{
			OperationID:      addPlan.OperationID,
			PlanDigest:       addPlan.Digest(),
			ExpectedConfigID: addPlan.ExpectedConfigID,
			Kind:             "Terminal",
			ConfigID:         2,
			Slot:             12,
			Hash:             strings.Repeat("c", 64),
			FinalVoterIDs:    finalVoters,
		},
	}

	ids, err := snap.AppliedVoterIDs()
	if err != nil {
		t.Fatalf("AppliedVoterIDs failed: %v", err)
	}
	if !slices.Equal(ids, baseIDs) {
		t.Fatalf("AppliedVoterIDs=%v, want pre-commit 3-voter roster %v", ids, baseIDs)
	}
	if _, err := guardScaleState(snap); err != nil {
		t.Fatalf("guardScaleState must not deadlock before CommitV1Alpha2ReplicaStep: %v", err)
	}
}

func TestSameGuardTargetSpecNormalizesK8sPodSpecDefaults(t *testing.T) {
	grace30 := int64(30)
	period10 := int32(10)
	timeout1 := int32(1)
	success1 := int32(1)
	failure3 := int32(3)
	delay0 := int32(0)
	rep3 := int32(3)
	img := "example/app@sha256:" + strings.Repeat("1", 64)

	desired := V1Alpha2ClusterSpec{
		LogicalID: "app",
		Replicas:  &rep3,
		Workload: V1Alpha2Workload{
			PodTemplate: V1Alpha2PodTemplate{
				Spec: V1Alpha2PodSpec{
					Tolerations: []json.RawMessage{json.RawMessage(`{"key":"dedicated","value":"rhiza","effect":"NoSchedule"}`)},
					Volumes:     []json.RawMessage{json.RawMessage(`{"name":"cfg","configMap":{"name":"app-cfg"}}`)},
					Containers: []V1Alpha2Container{{
						Name:      "app",
						Image:     img,
						Resources: json.RawMessage(`{"requests":{"cpu":"1000m","memory":"512Mi"},"limits":{"cpu":"2000m","memory":"1024Mi"}}`),
						Ports:     []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8080}},
						ReadinessProbe: &V1Alpha2Probe{
							HTTPGet: &V1Alpha2HTTPGet{Path: "/", Port: 8080},
						},
					}},
				},
			},
		},
	}
	live := V1Alpha2ClusterSpec{
		LogicalID: "app",
		Replicas:  &rep3,
		Workload: V1Alpha2Workload{
			PodTemplate: V1Alpha2PodTemplate{
				Spec: V1Alpha2PodSpec{
					TerminationGracePeriodSeconds: &grace30,
					Tolerations:                   []json.RawMessage{json.RawMessage(`{"key":"dedicated","operator":"Equal","value":"rhiza","effect":"NoSchedule"}`)},
					Volumes:                       []json.RawMessage{json.RawMessage(`{"name":"cfg","configMap":{"name":"app-cfg","defaultMode":420}}`)},
					Containers: []V1Alpha2Container{{
						Name:      "app",
						Image:     img,
						Resources: json.RawMessage(`{"requests":{"cpu":"1","memory":"512Mi"},"limits":{"cpu":"2","memory":"1Gi"}}`),
						Ports:     []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8080, Protocol: "TCP"}},
						ReadinessProbe: &V1Alpha2Probe{
							HTTPGet:             &V1Alpha2HTTPGet{Path: "/", Port: 8080},
							InitialDelaySeconds: &delay0,
							PeriodSeconds:       &period10,
							TimeoutSeconds:      &timeout1,
							SuccessThreshold:    &success1,
							FailureThreshold:    &failure3,
						},
					}},
				},
			},
		},
	}
	var liveObj map[string]any
	if err := json.Unmarshal(mustMarshal(live), &liveObj); err != nil {
		t.Fatal(err)
	}
	if !sameGuardTargetSpec(liveObj, mustMarshal(desired)) {
		t.Fatal("expected sameGuardTargetSpec to accept K8s-defaulted PodSpec fields")
	}

	// Non-default changes must still be rejected.
	grace60 := int64(60)
	live.Workload.PodTemplate.Spec.TerminationGracePeriodSeconds = &grace60
	liveObj = nil
	_ = json.Unmarshal(mustMarshal(live), &liveObj)
	if sameGuardTargetSpec(liveObj, mustMarshal(desired)) {
		t.Fatal("expected non-default terminationGracePeriodSeconds=60 to fail sameGuardTargetSpec")
	}
}

func TestBootstrapTemplateInstalledAndReconcileRejectsMalformedCredentials(t *testing.T) {
	r := autoClusterResource("cluster-1", "uid-1", "logical-1")
	r.Spec.VoterCount, r.Spec.Bootstrap = 3, true
	normalizeClusterSpec(r)
	secretName := bootstrapSecretName(r)

	// Spoofed RHIZA_PEER_TOKEN with valueFrom (no literal empty value) must NOT count as installed.
	spoofed := object{
		"env": []any{
			object{"name": "RHIZA_CLUSTER_MEMBERS", "valueFrom": object{"secretKeyRef": object{"name": secretName, "key": "members"}}},
			object{"name": "RHIZA_ADMIN_TOKEN", "valueFrom": object{"secretKeyRef": object{"name": secretName, "key": "admin"}}},
			object{"name": "RHIZA_PEER_TOKENS", "valueFrom": object{"secretKeyRef": object{"name": secretName, "key": "peer_tokens"}}},
			object{"name": "RHIZA_PEER_TOKEN", "valueFrom": object{"secretKeyRef": object{"name": "other", "key": "tok"}}},
		},
	}
	if bootstrapTemplateInstalled(spoofed, r) {
		t.Fatal("bootstrapTemplateInstalled must reject RHIZA_PEER_TOKEN using valueFrom")
	}

	// Missing RHIZA_ADMIN_TOKEN or wrong secretKeyRef key must NOT count as installed.
	missingAdmin := object{
		"env": []any{
			object{"name": "RHIZA_CLUSTER_MEMBERS", "valueFrom": object{"secretKeyRef": object{"name": secretName, "key": "members"}}},
			object{"name": "RHIZA_PEER_TOKENS", "valueFrom": object{"secretKeyRef": object{"name": secretName, "key": "peer_tokens"}}},
			object{"name": "RHIZA_PEER_TOKEN", "value": ""},
		},
	}
	if bootstrapTemplateInstalled(missingAdmin, r) {
		t.Fatal("bootstrapTemplateInstalled must reject missing RHIZA_ADMIN_TOKEN")
	}

	// K8s apiserver-normalized RHIZA_PEER_TOKEN (omitted empty value, no valueFrom) must be accepted.
	normalized := object{
		"env": []any{
			object{"name": "RHIZA_CLUSTER_MEMBERS", "valueFrom": object{"secretKeyRef": object{"name": secretName, "key": "members"}}},
			object{"name": "RHIZA_ADMIN_TOKEN", "valueFrom": object{"secretKeyRef": object{"name": secretName, "key": "admin"}}},
			object{"name": "RHIZA_PEER_TOKENS", "valueFrom": object{"secretKeyRef": object{"name": secretName, "key": "peer_tokens"}}},
			object{"name": "RHIZA_PEER_TOKEN"},
		},
	}
	if !bootstrapTemplateInstalled(normalized, r) {
		t.Fatal("bootstrapTemplateInstalled must accept K8s-normalized empty RHIZA_PEER_TOKEN")
	}

	// Pre-installed template without a bootstrap reservation (when members key is empty,
	// so !adopted && r.Spec.Bootstrap enters reconcileBootstrap) must be rejected.
	api := &clusterAPI{sts: freshBootstrapSTS(3)}
	membersJSON := base64.StdEncoding.EncodeToString(jsonBytes(adoptedClusterMembers(t, r, api.sts)))
	api.secrets = map[string]object{
		secretName: {
			"metadata": object{"name": secretName},
			"data": object{
				"members":     "",
				"admin":       base64.StdEncoding.EncodeToString([]byte(strings.Repeat("a", 32))),
				"peer_tokens": base64.StdEncoding.EncodeToString([]byte(`{"rhiza-0":"t0","rhiza-1":"t1","rhiza-2":"t2"}`)),
			},
		},
	}
	c := clusterController(t, api)
	ctr, _ := container(api.sts, "rhiza")
	applyTargetCredentials(ctr, secretName)
	if err := c.reconcileCluster(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	if r.Status.Phase != "Blocked" || !strings.Contains(r.Status.Message, "uninstalled template before reservation") {
		t.Fatalf("expected pre-installed template without reservation to block, got %+v", r.Status)
	}

	// Even with a matching reservation and populated members, a mutable/unowned bootstrap Secret must be rejected before scale-up.
	asObject(api.secrets[secretName]["data"])["members"] = membersJSON
	if err := c.immutable(t.Context(), c.bootstrapCandidateKey(r), jsonBytes(expectedBootstrapCandidate(r, api.sts))); err != nil {
		t.Fatal(err)
	}
	if err := c.reconcileCluster(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	if r.Status.Phase != "Blocked" || !strings.Contains(r.Status.Message, "bootstrap credentials verification failed") {
		t.Fatalf("expected mutable/unowned bootstrap secret to block, got %+v", r.Status)
	}
}

func TestSemanticResourcesEqualAndManagedQuantityRejectInvalidInputs(t *testing.T) {
	for _, bad := range []string{"1/2", "+1", "0x10", "1_000", "-1", "0", "", "1e999999999", "1e-999999999", "1e25", "1e-25", ".", "e3", "1e", "1e+", "1..2", strings.Repeat("9", 65)} {
		if _, ok := managedQuantity(bad); ok {
			t.Fatalf("managedQuantity(%q) unexpectedly succeeded", bad)
		}
	}
	for _, good := range []string{"500m", "1", "1.5", ".5", "1e3", "1e+3", "2.5E+6", "5e-1", "1e24", "1e-24", "512Mi", "2Gi"} {
		if _, ok := managedQuantity(good); !ok {
			t.Fatalf("managedQuantity(%q) unexpectedly failed", good)
		}
	}
	valid := json.RawMessage(`{"requests":{"cpu":"1000m"}}`)
	if !semanticResourcesEqual(json.RawMessage(`{"requests":{"cpu":1}}`), valid) {
		t.Fatal("semanticResourcesEqual must accept Kubernetes int-or-string positive numeric quantities")
	}
	for _, badJSON := range []string{
		`{"requests":{"cpu":"1"},"claims":null}`,
		`{"requests":{"cpu":"1"},"bogus":{}}`,
		`{"requests":{"cpu":0}}`,
		`{"requests":{"cpu":-1}}`,
		`{"requests":{"cpu":true}}`,
		`null`,
	} {
		if semanticResourcesEqual(json.RawMessage(badJSON), valid) {
			t.Fatalf("semanticResourcesEqual unexpectedly accepted %s", badJSON)
		}
	}
}

func TestGoldfishR2HardeningRegressions(t *testing.T) {
	t.Run("AppliedVoterIDs prefers terminal replacement on scaled cluster without replicaStep", func(t *testing.T) {
		snap := V1Alpha2StatusSnapshot{
			authority:       V1Alpha2AuthorityView{Generation: 1},
			appliedVoterIDs: []opcontract.NodeID{"n1", "n2", "n3"},
			repair: &V1Alpha2RepairRecord{
				State: "Completed",
				Plan: V1Alpha2RepairPlan{
					Generation:    1,
					Sequence:      V1Alpha2RepairAddThenRemove,
					OldNodeID:     "n1",
					FinalVoterIDs: []opcontract.NodeID{"n2", "n3", "n4"},
				},
				Completion: &V1Alpha2RepairCompletion{
					Kind:          "Terminal",
					ConfigID:      3,
					FinalVoterIDs: []opcontract.NodeID{"n2", "n3", "n4"},
				},
			},
		}
		ids, err := snap.AppliedVoterIDs()
		if err != nil {
			t.Fatalf("AppliedVoterIDs failed: %v", err)
		}
		if !slices.Equal(ids, []opcontract.NodeID{"n2", "n3", "n4"}) {
			t.Fatalf("AppliedVoterIDs=%v, want [n2 n3 n4]", ids)
		}
	})

	t.Run("guardRetainedVoterRestart allows pre-commit completed Add and Leave", func(t *testing.T) {
		var keyD quepaxa.PublicKey
		keyD[0] = 4
		saved := V1Alpha2RepairPlan{
			Sequence:         V1Alpha2RepairAddThenRemove,
			ExpectedConfigID: 1,
			OldNodeID:        "n1",
			Replacement: V1Alpha2RepairMember{
				NodeID:    "n4",
				PodUID:    "pod-4",
				PeerURL:   "quic://10.0.0.4:9090",
				PublicKey: keyD,
			},
			FinalVoterIDs: []opcontract.NodeID{"n2", "n3", "n4"},
		}
		// Pre-commit completed Add (applied is still [n2 n3 n4], completion is [n2 n3 n4 n5]).
		addRec := V1Alpha2RepairRecord{
			State: "Completed",
			Plan: V1Alpha2RepairPlan{
				Sequence:         V1Alpha2RepairAdd,
				ExpectedConfigID: 3,
				Replacement:      V1Alpha2RepairMember{NodeID: "n5", PodUID: "pod-5"},
				FinalVoterIDs:    []opcontract.NodeID{"n2", "n3", "n4", "n5"},
			},
			PreparedHandoff: &V1Alpha2RepairHandoff{
				PreparedConfig: &quepaxa.Cluster{
					ConfigID: 4,
					Members: []quepaxa.Member{
						{ID: "n2", WALIdentity: "w2"},
						{ID: "n3", WALIdentity: "w3"},
						{ID: "n4", WALIdentity: "w4", PublicKey: keyD, PeerURL: "quic://10.0.0.4:9090"},
						{ID: "n5", WALIdentity: "w5"},
					},
				},
			},
			Completion: &V1Alpha2RepairCompletion{
				Kind:          "Terminal",
				ConfigID:      4,
				FinalVoterIDs: []opcontract.NodeID{"n2", "n3", "n4", "n5"},
			},
		}
		if !guardRetainedVoterRestart([]opcontract.NodeID{"n2", "n3", "n4"}, addRec, saved) {
			t.Fatal("expected retained voter D to be authorized during pre-commit completed Add")
		}

		// Pre-commit completed Leave (applied is still [n2 n3 n4 n5], completion is [n2 n3 n4]).
		leaveRec := V1Alpha2RepairRecord{
			State: "Completed",
			Plan: V1Alpha2RepairPlan{
				Sequence:         V1Alpha2RepairLeave,
				ExpectedConfigID: 4,
				OldNodeID:        "n5",
				FinalVoterIDs:    []opcontract.NodeID{"n2", "n3", "n4"},
			},
			PreparedHandoff: &V1Alpha2RepairHandoff{
				RemoveTerminalSlot: 15,
				RemoveTerminalHash: "h15",
				Survivors: quepaxa.Cluster{
					ConfigID: 5,
					Members: []quepaxa.Member{
						{ID: "n2", WALIdentity: "w2"},
						{ID: "n3", WALIdentity: "w3"},
						{ID: "n4", WALIdentity: "w4", PublicKey: keyD, PeerURL: "quic://10.0.0.4:9090"},
					},
				},
			},
			Completion: &V1Alpha2RepairCompletion{
				Kind:          "Terminal",
				ConfigID:      5,
				Slot:          15,
				Hash:          "h15",
				FinalVoterIDs: []opcontract.NodeID{"n2", "n3", "n4"},
			},
		}
		if !guardRetainedVoterRestart([]opcontract.NodeID{"n2", "n3", "n4", "n5"}, leaveRec, saved) {
			t.Fatal("expected retained voter D to be authorized during pre-commit completed Leave")
		}
	})

	t.Run("sameGuardTargetSpec normalizes empty env value, default primary probe, default resources, and pod metadata", func(t *testing.T) {
		rep3 := int32(3)
		empty := ""
		img := "example/app@sha256:" + strings.Repeat("1", 64)
		defaultRes := mustMarshal(V1Alpha2ManagedResources(false))

		live := V1Alpha2ClusterSpec{
			LogicalID: "app",
			Replicas:  &rep3,
			Workload: V1Alpha2Workload{
				PodTemplate: V1Alpha2PodTemplate{
					Metadata: &V1Alpha2PodMetadata{
						Labels:      map[string]string{"rhiza.mrchypark.dev/cluster-uid": "u1"},
						Annotations: map[string]string{kubectlRestartedAtAnnotation: "2027-01-01T00:00:00Z"},
					},
					Spec: V1Alpha2PodSpec{
						Containers: []V1Alpha2Container{{
							Name:      "app",
							Image:     img,
							Resources: defaultRes,
							Ports:     []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8080}},
							ReadinessProbe: &V1Alpha2Probe{
								HTTPGet: &V1Alpha2HTTPGet{Path: "/readyz", Port: 8080},
							},
							Env: []V1Alpha2EnvVar{{Name: "EMPTY_FLAG", Value: &empty}},
						}},
					},
				},
			},
		}
		reconstructed := V1Alpha2ClusterSpec{
			LogicalID: "app",
			Replicas:  &rep3,
			Workload: V1Alpha2Workload{
				PodTemplate: V1Alpha2PodTemplate{
					Spec: V1Alpha2PodSpec{
						Containers: []V1Alpha2Container{{
							Name:  "app",
							Image: img,
							Ports: []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8080}},
							Env:   []V1Alpha2EnvVar{{Name: "EMPTY_FLAG"}},
						}},
					},
				},
			},
		}
		var liveObj map[string]any
		if err := json.Unmarshal(mustMarshal(live), &liveObj); err != nil {
			t.Fatal(err)
		}
		if !sameGuardTargetSpec(liveObj, mustMarshal(reconstructed)) {
			t.Fatal("expected sameGuardTargetSpec to accept normalized empty env, default /readyz probe, default resources, and pod metadata")
		}
	})
}
