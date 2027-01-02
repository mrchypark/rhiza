package operator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestManagedResourcesAcceptable(t *testing.T) {
	want, _ := json.Marshal(V1Alpha2ManagedResources(false))
	within, _ := json.Marshal(map[string]any{
		"requests": map[string]any{"cpu": "250m", "memory": "256Mi", "ephemeral-storage": "512Mi"},
		"limits":   map[string]any{"cpu": "1", "memory": "1Gi", "ephemeral-storage": "4Gi"},
	})
	if !managedResourcesAcceptable(within, want) {
		t.Fatal("rejected valid LimitRange-adjusted resources within guardrails")
	}
	exceeds, _ := json.Marshal(map[string]any{
		"requests": map[string]any{"cpu": "500m", "memory": "512Mi", "ephemeral-storage": "1Gi"},
		"limits":   map[string]any{"cpu": "2", "memory": "2Gi", "ephemeral-storage": "8Gi"},
	})
	if managedResourcesAcceptable(exceeds, want) {
		t.Fatal("accepted resources exceeding operator CPU limit guardrail")
	}
	if !managedResourcesAcceptable(json.RawMessage(`{}`), nil) {
		t.Fatal("rejected Kubernetes empty resources default when template omitted resources")
	}
}

func seededManagedClusterJSON(t *testing.T, deletionPolicy, image string) []byte {
	t.Helper()
	bootstrap, digest, err := testBootstrapPlan(phase2Ref)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := NewV1Alpha2ApplicationInitPlan(phase2Ref, "logical", "deployment", "assignment", bootstrap.PhysicalBinding, digest, bootstrap.EvidenceFormat)
	if err != nil {
		t.Fatal(err)
	}
	plan.ApplicationProtocol = phase9RuntimeProfile().ApplicationProtocol
	var cluster map[string]any
	_ = json.Unmarshal([]byte(phase8Cluster), &cluster)
	spec := cluster["spec"].(map[string]any)
	spec["applicationProtocol"] = plan.ApplicationProtocol
	if deletionPolicy != "" {
		spec["deletionPolicy"] = deletionPolicy
	}
	if image != "" {
		spec["workload"].(map[string]any)["podTemplate"].(map[string]any)["spec"].(map[string]any)["containers"] = []any{
			map[string]any{"name": "sql", "image": image},
		}
	}
	evRaw := []byte(`{"slot":1}`)
	evSum := sha256.Sum256(evRaw)
	cluster["status"] = map[string]any{
		"bootstrapPlan": bootstrap,
		"genesis": v1alpha2Genesis{
			OwnerUID:      phase2Ref.UID,
			LogicalID:     "logical",
			DeploymentUID: "deployment",
			StorageID:     plan.StorageID,
			IntentHash:    plan.IntentHash,
		},
		"applicationInit": V1Alpha2ApplicationInitAssignment{Plan: plan, State: "Consumed", InitialEvidenceDigest: hex.EncodeToString(evSum[:])},
		"authority": map[string]any{
			"everApplicationReserved": true,
			"owner":                   map[string]any{"namespace": phase2Ref.Namespace, "name": phase2Ref.Name, "uid": phase2Ref.UID, "logicalID": "logical"},
			"generation":              0,
			"binding":                 map[string]any{"deploymentUID": "deployment", "storageID": plan.StorageID},
			"pendingWrite":            false,
			"evidence":                json.RawMessage(evRaw),
		},
	}
	b, err := json.Marshal(cluster)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestReconcileV1Alpha2ManagedProductionPolicies(t *testing.T) {
	depName, err := V1Alpha2GenesisDeploymentName(phase2Ref.UID)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		policy string
	}{
		{name: "orphan-default", policy: ""},
		{name: "delete-owned", policy: "Delete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rawCluster := seededManagedClusterJSON(t, tc.policy, "")
			var mu sync.Mutex
			var pdb map[string]any
			kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
				mu.Lock()
				defer mu.Unlock()
				if strings.Contains(r.URL.Path, "/rhizaclusters/") {
					return phase2Response(200, string(rawCluster)), nil
				}
				if strings.HasSuffix(r.URL.Path, "/poddisruptionbudgets") && r.Method == http.MethodPost {
					if err := json.NewDecoder(r.Body).Decode(&pdb); err != nil {
						return phase2Response(400, err.Error()), nil
					}
					pdb["metadata"].(map[string]any)["uid"] = "pdb-uid"
					return phase2Response(201, "{}"), nil
				}
				if strings.Contains(r.URL.Path, "/poddisruptionbudgets/") && r.Method == http.MethodGet {
					if pdb == nil {
						return phase2Response(404, ""), nil
					}
					b, _ := json.Marshal(pdb)
					return phase2Response(200, string(b)), nil
				}
				return phase2Response(404, ""), nil
			}).Kube
			if err := ReconcileV1Alpha2ManagedProduction(context.Background(), kube, phase2Ref); err != nil {
				t.Fatalf("ReconcileV1Alpha2ManagedProduction(%s): %v", tc.name, err)
			}
			// New PDBs are owned by the generation's Deployment so Kubernetes GC
			// deletes them automatically whenever the Deployment is removed.
			owners, _ := pdb["metadata"].(map[string]any)["ownerReferences"].([]any)
			if len(owners) != 1 {
				t.Fatalf("policy=%q expected Deployment ownerReference, got %v", tc.policy, owners)
			}
			owner := owners[0].(map[string]any)
			if owner["apiVersion"] != "apps/v1" || owner["kind"] != "Deployment" || owner["name"] != depName || owner["uid"] != "deployment" || owner["controller"] != true {
				t.Fatalf("policy=%q unexpected PDB ownerReference: %+v", tc.policy, owner)
			}
		})
	}

	// Verify backward compatibility: pre-upgrade active clusters with legacy
	// Orphan (unowned) or Delete (RhizaCluster-owned) PDBs still reconcile cleanly.
	for _, tc := range []struct {
		name   string
		policy string
		owners []any
	}{
		{name: "legacy-orphan-unowned", policy: "", owners: nil},
		{name: "legacy-delete-cr-owned", policy: "Delete", owners: []any{map[string]any{
			"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster",
			"name": phase2Ref.Name, "uid": phase2Ref.UID, "controller": true,
		}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rawCluster := seededManagedClusterJSON(t, tc.policy, "")
			labels := map[string]string{guardClusterLabel: phase2Ref.UID, guardGenerationLabel: "0"}
			existing := map[string]any{
				"apiVersion": "policy/v1", "kind": "PodDisruptionBudget",
				"metadata": map[string]any{"name": depName + "-pdb", "namespace": phase2Ref.Namespace, "uid": "pdb-legacy", "labels": labels, "ownerReferences": tc.owners},
				"spec":     map[string]any{"maxUnavailable": 1, "selector": map[string]any{"matchLabels": labels}},
			}
			b, _ := json.Marshal(existing)
			kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
				if strings.Contains(r.URL.Path, "/rhizaclusters/") {
					return phase2Response(200, string(rawCluster)), nil
				}
				if strings.Contains(r.URL.Path, "/poddisruptionbudgets/") && r.Method == http.MethodGet {
					return phase2Response(200, string(b)), nil
				}
				return phase2Response(404, ""), nil
			}).Kube
			if err := ReconcileV1Alpha2ManagedProduction(context.Background(), kube, phase2Ref); err != nil {
				t.Fatalf("legacy PDB compatibility failed (%s): %v", tc.name, err)
			}
		})
	}
}

func TestReconcileV1Alpha2ManagedProductionDisabledPDB(t *testing.T) {
	resetRetiredMetricsForTest(t)
	rawCluster := seededManagedClusterJSON(t, "", "")
	var obj map[string]any
	if err := json.Unmarshal(rawCluster, &obj); err != nil {
		t.Fatal(err)
	}
	obj["spec"].(map[string]any)["podDisruptionBudget"] = map[string]any{"enabled": false}
	disabledJSON, _ := json.Marshal(obj)
	depName, err := V1Alpha2GenesisDeploymentName(phase2Ref.UID)
	if err != nil {
		t.Fatal(err)
	}
	pdbName := depName + "-pdb"

	t.Run("skips creation and deletes existing PDB when disabled", func(t *testing.T) {
		resetRetiredMetricsForTest(t)
		var mu sync.Mutex
		pdbExists := true
		postCount := 0
		deleteCount := 0
		kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			defer mu.Unlock()
			switch {
			case strings.Contains(r.URL.Path, "/rhizaclusters/"):
				return phase2Response(200, string(disabledJSON)), nil
			case strings.HasSuffix(r.URL.Path, "/poddisruptionbudgets") && r.Method == http.MethodPost:
				postCount++
				return phase2Response(201, "{}"), nil
			case strings.HasSuffix(r.URL.Path, "/poddisruptionbudgets/"+pdbName) && r.Method == http.MethodGet:
				if !pdbExists {
					return phase2Response(404, ""), nil
				}
				b, _ := json.Marshal(object{
					"apiVersion": "policy/v1",
					"kind":       "PodDisruptionBudget",
					"metadata": object{
						"name":      pdbName,
						"namespace": phase2Ref.Namespace,
						"uid":       "pdb-uid-1",
						"labels": object{
							guardClusterLabel:    phase2Ref.UID,
							guardGenerationLabel: "0",
						},
					},
					"spec": object{
						"maxUnavailable": 1,
						"selector": object{
							"matchLabels": object{
								guardClusterLabel:    phase2Ref.UID,
								guardGenerationLabel: "0",
							},
						},
					},
				})
				return phase2Response(200, string(b)), nil
			case strings.HasSuffix(r.URL.Path, "/poddisruptionbudgets/"+pdbName) && r.Method == http.MethodDelete:
				deleteCount++
				pdbExists = false
				return phase2Response(200, `{"status":"Success"}`), nil
			default:
				return phase2Response(404, ""), nil
			}
		}).Kube
		if err := kube.ConfigureDeletion(phase2Ref.Namespace, phase2Ref.Namespace); err != nil {
			t.Fatal(err)
		}
		if err := ReconcileV1Alpha2ManagedProduction(context.Background(), kube, phase2Ref); err != nil {
			t.Fatalf("ReconcileV1Alpha2ManagedProduction(disabled): %v", err)
		}
		if postCount != 0 {
			t.Fatalf("expected 0 PDB POSTs when disabled, got %d", postCount)
		}
		if deleteCount != 1 || pdbExists {
			t.Fatalf("expected existing PDB deleted when disabled: deleteCount=%d exists=%v", deleteCount, pdbExists)
		}
	})

	t.Run("tolerates 403 on PDB GET when disabled", func(t *testing.T) {
		resetRetiredMetricsForTest(t)
		kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
			if strings.Contains(r.URL.Path, "/rhizaclusters/") {
				return phase2Response(200, string(disabledJSON)), nil
			}
			if strings.Contains(r.URL.Path, "/poddisruptionbudgets/") {
				return phase2Response(403, `{"message":"forbidden"}`), nil
			}
			return phase2Response(404, ""), nil
		}).Kube
		if err := ReconcileV1Alpha2ManagedProduction(context.Background(), kube, phase2Ref); err != nil {
			t.Fatalf("expected 403 on PDB GET to be ignored when PDB disabled: %v", err)
		}
	})

	t.Run("managed PVC creates StatefulSet-owned PDB and toggles off/on cleanly", func(t *testing.T) {
		resetRetiredMetricsForTest(t)
		var pvcObj map[string]any
		_ = json.Unmarshal(rawCluster, &pvcObj)
		pvcObj["spec"].(map[string]any)["persistentVolume"] = map[string]any{"size": "10Gi"}
		pvcObj["spec"].(map[string]any)["automaticRecovery"] = "OFF"
		pvcEnabledJSON, _ := json.Marshal(pvcObj)
		pvcObj["spec"].(map[string]any)["podDisruptionBudget"] = map[string]any{"enabled": false}
		pvcDisabledJSON, _ := json.Marshal(pvcObj)

		var mu sync.Mutex
		currentJSON := pvcEnabledJSON
		var livePDB map[string]any
		kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			defer mu.Unlock()
			switch {
			case strings.Contains(r.URL.Path, "/rhizaclusters/"):
				return phase2Response(200, string(currentJSON)), nil
			case strings.HasSuffix(r.URL.Path, "/poddisruptionbudgets") && r.Method == http.MethodPost:
				_ = json.NewDecoder(r.Body).Decode(&livePDB)
				livePDB["metadata"].(map[string]any)["uid"] = "sts-pdb-uid"
				return phase2Response(201, "{}"), nil
			case strings.HasSuffix(r.URL.Path, "/poddisruptionbudgets/"+pdbName) && r.Method == http.MethodGet:
				if livePDB == nil {
					return phase2Response(404, ""), nil
				}
				b, _ := json.Marshal(livePDB)
				return phase2Response(200, string(b)), nil
			case strings.HasSuffix(r.URL.Path, "/poddisruptionbudgets/"+pdbName) && r.Method == http.MethodDelete:
				livePDB = nil
				return phase2Response(200, `{"status":"Success"}`), nil
			default:
				return phase2Response(404, ""), nil
			}
		}).Kube
		if err := kube.ConfigureDeletion(phase2Ref.Namespace, phase2Ref.Namespace); err != nil {
			t.Fatal(err)
		}
		// 1. Enabled -> creates StatefulSet-owned PDB.
		if err := ReconcileV1Alpha2ManagedProduction(context.Background(), kube, phase2Ref); err != nil {
			t.Fatalf("managed PVC enable PDB failed: %v", err)
		}
		owners := livePDB["metadata"].(map[string]any)["ownerReferences"].([]any)
		owner := owners[0].(map[string]any)
		if owner["apiVersion"] != "apps/v1" || owner["kind"] != "StatefulSet" || owner["name"] != depName || owner["uid"] != "deployment" {
			t.Fatalf("expected StatefulSet ownerReference, got %+v", owner)
		}
		// 2. Disabled -> deletes StatefulSet-owned PDB.
		currentJSON = pvcDisabledJSON
		if err := ReconcileV1Alpha2ManagedProduction(context.Background(), kube, phase2Ref); err != nil {
			t.Fatalf("managed PVC disable PDB failed: %v", err)
		}
		if livePDB != nil {
			t.Fatal("expected StatefulSet-owned PDB to be deleted when disabled")
		}
		// 3. Re-enabled -> clears cache and recreates PDB.
		currentJSON = pvcEnabledJSON
		if err := ReconcileV1Alpha2ManagedProduction(context.Background(), kube, phase2Ref); err != nil {
			t.Fatalf("managed PVC re-enable PDB failed: %v", err)
		}
		if livePDB == nil {
			t.Fatal("expected PDB recreated when re-enabled")
		}
	})
}

func TestReconcileV1Alpha2ManagedImageUpgrade(t *testing.T) {
	depName, _ := V1Alpha2GenesisDeploymentName("uid")
	profile := phase9RuntimeProfile()
	profile.WriterImage = "example/sql@sha256:" + strings.Repeat("2", 64)
	rawCluster := seededManagedClusterJSON(t, "", profile.WriterImage)

	dep := map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": map[string]any{
			"name": depName, "namespace": "ns", "uid": "deployment", "generation": 1, "resourceVersion": "10",
			"ownerReferences": []any{map[string]any{"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster", "name": "cluster", "uid": "uid", "controller": true}},
		},
		"spec": map[string]any{
			"replicas": 3,
			"template": map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "sql", "image": "example/sql:v1"}}}},
		},
		"status": map[string]any{"observedGeneration": 1, "replicas": 3, "readyReplicas": 3, "updatedReplicas": 3},
	}

	var mu sync.Mutex
	var putCount int
	kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case strings.Contains(r.URL.Path, "/rhizaclusters/") && !strings.HasSuffix(r.URL.Path, "/status"):
			return phase2Response(200, string(rawCluster)), nil
		case strings.Contains(r.URL.Path, "/deployments/"+depName):
			if r.Method == http.MethodPut {
				putCount++
				var updated map[string]any
				if err := json.NewDecoder(r.Body).Decode(&updated); err != nil {
					return phase2Response(400, err.Error()), nil
				}
				updated["metadata"].(map[string]any)["resourceVersion"] = "11"
				dep = updated
			}
			b, _ := json.Marshal(dep)
			return phase2Response(200, string(b)), nil
		}
		return phase2Response(404, ""), nil
	}).Kube

	if err := ReconcileV1Alpha2ManagedImageUpgrade(context.Background(), kube, phase2Ref, profile); err == nil || !strings.Contains(err.Error(), "NoPVC") {
		t.Fatalf("expected NoPVC in-place image upgrade rejection, got %v", err)
	}
	if putCount != 0 {
		t.Fatalf("expected 0 Deployment PUTs for rejected NoPVC image upgrade, got %d", putCount)
	}

	// Same-image rollout/strategy restart on NoPVC remains allowed.
	dep["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"] = []any{
		map[string]any{"name": "sql", "image": profile.WriterImage},
	}
	if err := ReconcileV1Alpha2ManagedImageUpgrade(context.Background(), kube, phase2Ref, profile); err != nil {
		t.Fatalf("expected same-image NoPVC restart/strategy update to succeed: %v", err)
	}
	if putCount != 1 {
		t.Fatalf("expected 1 Deployment PUT for same-image NoPVC update, got %d", putCount)
	}
}

func TestRunLeaderElectionAcquireAndCancel(t *testing.T) {
	var mu sync.Mutex
	var lease operatorLease
	hasLease := false
	kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case strings.HasSuffix(r.URL.Path, "/leases/rhiza-operator") && r.Method == http.MethodGet:
			if !hasLease {
				return phase2Response(404, `{"reason":"NotFound"}`), nil
			}
			b, _ := json.Marshal(lease)
			return phase2Response(200, string(b)), nil
		case strings.HasSuffix(r.URL.Path, "/leases") && r.Method == http.MethodPost:
			var raw map[string]any
			if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
				return phase2Response(400, err.Error()), nil
			}
			meta, _ := raw["metadata"].(map[string]any)
			if meta["name"] != "rhiza-operator" || meta["namespace"] != "ns" {
				return phase2Response(422, "metadata.name and metadata.namespace must be lowercase"), nil
			}
			if _, hasUpper := meta["Name"]; hasUpper {
				return phase2Response(422, "unexpected uppercase Name in metadata"), nil
			}
			b, _ := json.Marshal(raw)
			if err := json.Unmarshal(b, &lease); err != nil {
				return phase2Response(400, err.Error()), nil
			}
			if _, err := time.Parse(kubernetesMicroTimeFmt, lease.Spec.AcquireTime); err != nil || len(lease.Spec.AcquireTime) != len("2006-01-02T15:04:05.000000Z") {
				return phase2Response(422, "acquireTime must be MicroTime"), nil
			}
			if _, err := time.Parse(kubernetesMicroTimeFmt, lease.Spec.RenewTime); err != nil || len(lease.Spec.RenewTime) != len("2006-01-02T15:04:05.000000Z") {
				return phase2Response(422, "renewTime must be MicroTime"), nil
			}
			lease.Metadata.ResourceVersion = "1"
			hasLease = true
			return phase2Response(201, "{}"), nil
		}
		return phase2Response(404, ""), nil
	}).Kube
	kube.Namespace = "ns"

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	acquired := make(chan struct{})
	errCh := make(chan error, 1)
	go func() {
		errCh <- RunLeaderElection(ctx, kube, "op-pod-1", "rhiza-operator", func(lctx context.Context) error {
			close(acquired)
			<-lctx.Done()
			return lctx.Err()
		})
	}()
	<-acquired
	cancel()
	if err := <-errCh; err != context.Canceled {
		t.Fatalf("RunLeaderElection returned %v, want context.Canceled", err)
	}
}
