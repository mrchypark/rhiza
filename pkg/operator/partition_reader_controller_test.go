package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
)

func TestReconcileV1Alpha2PartitionReadersIndependentScaleAndIsolation(t *testing.T) {
	var mu sync.Mutex
	objects := make(map[string]map[string]any)
	nextRV := 1
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodGet:
			if r.URL.RawQuery != "" && (strings.HasSuffix(r.URL.Path, "/deployments") || strings.HasSuffix(r.URL.Path, "/services")) {
				prefix := r.URL.Path + "/"
				var items []map[string]any
				for p, obj := range objects {
					if strings.HasPrefix(p, prefix) {
						items = append(items, obj)
					}
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "List", "items": items})
				return
			}
			obj, ok := objects[r.URL.Path]
			if !ok {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(obj)
		case http.MethodPost:
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			meta := body["metadata"].(map[string]any)
			name := meta["name"].(string)
			meta["uid"] = "uid-" + name
			meta["resourceVersion"] = fmt.Sprintf("%d", nextRV)
			nextRV++
			if body["kind"] == "Service" {
				specMap := body["spec"].(map[string]any)
				specMap["clusterIP"] = "10.96.0.10"
				specMap["clusterIPs"] = []string{"10.96.0.10"}
			}
			objects[r.URL.Path+"/"+name] = body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(body)
		case http.MethodPut:
			existing, ok := objects[r.URL.Path]
			if !ok {
				http.NotFound(w, r)
				return
			}
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			oldMeta := existing["metadata"].(map[string]any)
			newMeta := body["metadata"].(map[string]any)
			if newMeta["resourceVersion"] != oldMeta["resourceVersion"] {
				http.Error(w, "resourceVersion conflict", http.StatusConflict)
				return
			}
			if body["kind"] == "Service" {
				oldSpec := existing["spec"].(map[string]any)
				newSpec := body["spec"].(map[string]any)
				if newSpec["clusterIP"] != oldSpec["clusterIP"] {
					http.Error(w, "Service clusterIP immutable", http.StatusUnprocessableEntity)
					return
				}
			}
			newMeta["uid"] = oldMeta["uid"]
			newMeta["resourceVersion"] = fmt.Sprintf("%d", nextRV)
			nextRV++
			objects[r.URL.Path] = body
			_ = json.NewEncoder(w).Encode(body)
		case http.MethodDelete:
			if _, ok := objects[r.URL.Path]; !ok {
				http.NotFound(w, r)
				return
			}
			delete(objects, r.URL.Path)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "Success"})
		default:
			http.Error(w, "unexpected method", http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	tok := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tok, []byte("tok"), 0600); err != nil {
		t.Fatal(err)
	}
	kube := &Kubernetes{BaseURL: srv.URL, Namespace: "ns", TokenFile: tok, Client: srv.Client()}
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "app", UID: "uid-1"}
	profile := V1Alpha2RuntimeProfile{
		ProfileSecretName: "runtime",
		Storage: types.ExecutionConfig{
			ObjStoreDurability: types.ObjectStoreDurabilityBeforeAck,
		},
	}
	spec := V1Alpha2ClusterSpec{
		PartitionReaders: []V1Alpha2PartitionReaderSpec{{
			Name:                   "tenant-a",
			Partition:              "tenant-a",
			Table:                  "orders_read",
			Kind:                   "sql",
			Replicas:               2,
			RefreshIntervalSeconds: 5,
			Image:                  "ghcr.io/example/reader:v1",
			CredentialsSecretName:  "reader-token-tenant-a",
			Indexes: []V1Alpha2PartitionIndexSpec{{
				Name:    "idx_orders_created",
				Columns: []string{"created_at"},
			}},
		}},
	}

	if err := ReconcileV1Alpha2PartitionReaders(context.Background(), kube, ref, spec, profile); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}

	depPath := "/apis/apps/v1/namespaces/ns/deployments/app-reader-tenant-a"
	svcPath := "/api/v1/namespaces/ns/services/app-reader-tenant-a"
	mu.Lock()
	dep := objects[depPath]
	svc := objects[svcPath]
	mu.Unlock()
	if dep == nil || svc == nil {
		t.Fatalf("expected Deployment and Service, got dep=%v svc=%v", dep != nil, svc != nil)
	}
	labels := dep["metadata"].(map[string]any)["labels"].(map[string]any)
	if labels[partitionReaderRoleLabel] != partitionReaderRoleValue || labels[partitionReaderClusterLabel] != ref.UID {
		t.Fatalf("unexpected reader role label: %v", labels)
	}
	if _, hasGuardCluster := labels[guardClusterLabel]; hasGuardCluster {
		t.Fatalf("reader must not carry GuardOnly writer cluster label: %v", labels)
	}
	if _, hasGen := labels[guardGenerationLabel]; hasGen {
		t.Fatalf("reader must not carry voter generation label: %v", labels)
	}

	// Scale readers independently from 2 to 5 (verifies resourceVersion + clusterIP preservation on PUT).
	spec.PartitionReaders[0].Replicas = 5
	if err := ReconcileV1Alpha2PartitionReaders(context.Background(), kube, ref, spec, profile); err != nil {
		t.Fatalf("scale reconcile: %v", err)
	}
	mu.Lock()
	scaledDep := objects[depPath]
	mu.Unlock()
	if got := scaledDep["spec"].(map[string]any)["replicas"].(float64); got != 5 {
		t.Fatalf("expected scaled replicas 5, got %v", got)
	}

	// Emptying PartitionReaders must prune orphaned Deployment and Service.
	spec.PartitionReaders = nil
	if err := ReconcileV1Alpha2PartitionReaders(context.Background(), kube, ref, spec, profile); err != nil {
		t.Fatalf("prune reconcile: %v", err)
	}
	mu.Lock()
	_, depStillExists := objects[depPath]
	_, svcStillExists := objects[svcPath]
	mu.Unlock()
	if depStillExists || svcStillExists {
		t.Fatalf("expected orphaned Deployment and Service to be deleted, got dep=%v svc=%v", depStillExists, svcStillExists)
	}
}

func TestReconcileV1Alpha2PartitionReadersValidation(t *testing.T) {
	kube := &Kubernetes{BaseURL: "https://127.0.0.1:1", Namespace: "ns"}
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "app", UID: "uid-1"}
	profile := V1Alpha2RuntimeProfile{
		ProfileSecretName: "runtime",
		GuardOnly: &V1Alpha2GuardOnlyProfile{
			SQLSecret: &V1Alpha2GuardSQLSecret{Name: "sql-writer-secret"},
		},
		Storage: types.ExecutionConfig{
			ObjStoreDurability: types.ObjectStoreDurabilityAsync,
		},
	}

	// Reject mounting runtime profile Secret.
	err := ReconcileV1Alpha2PartitionReaders(context.Background(), kube, ref, V1Alpha2ClusterSpec{
		PartitionReaders: []V1Alpha2PartitionReaderSpec{{
			Name:                  "r1",
			Partition:             "p1",
			Table:                 "items",
			Replicas:              1,
			Image:                 "img:v1",
			CredentialsSecretName: "runtime",
			AllowAsyncLossConsent: true,
		}},
	}, profile)
	if err == nil || !strings.Contains(err.Error(), "runtime profile Secret") {
		t.Fatalf("expected runtime profile Secret rejection, got %v", err)
	}

	// Reject mounting GuardOnly SQL writer Secret.
	err = ReconcileV1Alpha2PartitionReaders(context.Background(), kube, ref, V1Alpha2ClusterSpec{
		PartitionReaders: []V1Alpha2PartitionReaderSpec{{
			Name:                  "r1",
			Partition:             "p1",
			Table:                 "items",
			Replicas:              1,
			Image:                 "img:v1",
			CredentialsSecretName: "sql-writer-secret",
			AllowAsyncLossConsent: true,
		}},
	}, profile)
	if err == nil || !strings.Contains(err.Error(), "writer SQL Secret") {
		t.Fatalf("expected writer SQL Secret rejection, got %v", err)
	}

	// Reject Async durability without explicit loss consent.
	err = ReconcileV1Alpha2PartitionReaders(context.Background(), kube, ref, V1Alpha2ClusterSpec{
		PartitionReaders: []V1Alpha2PartitionReaderSpec{{
			Name:                  "r1",
			Partition:             "p1",
			Table:                 "items",
			Replicas:              1,
			Image:                 "img:v1",
			CredentialsSecretName: "reader-scoped-secret",
			AllowAsyncLossConsent: false,
		}},
	}, profile)
	if err == nil || !strings.Contains(err.Error(), "allowAsyncLossConsent") {
		t.Fatalf("expected async loss consent rejection, got %v", err)
	}

	// Reject invalid index name, port > 65535, and shared credentialsSecretName.
	err = ReconcileV1Alpha2PartitionReaders(context.Background(), kube, ref, V1Alpha2ClusterSpec{
		PartitionReaders: []V1Alpha2PartitionReaderSpec{{
			Name:                  "r1",
			Partition:             "p1",
			Table:                 "items",
			Replicas:              1,
			Image:                 "img:v1",
			CredentialsSecretName: "reader-scoped-secret",
			AllowAsyncLossConsent: true,
			Indexes:               []V1Alpha2PartitionIndexSpec{{Name: "sqlite_bad", Columns: []string{"c1"}}},
		}},
	}, profile)
	if err == nil || !strings.Contains(err.Error(), "invalid index name") {
		t.Fatalf("expected invalid index name rejection, got %v", err)
	}

	err = ReconcileV1Alpha2PartitionReaders(context.Background(), kube, ref, V1Alpha2ClusterSpec{
		PartitionReaders: []V1Alpha2PartitionReaderSpec{
			{
				Name:                  "r1",
				Partition:             "p1",
				Table:                 "items",
				Replicas:              1,
				Image:                 "img:v1",
				CredentialsSecretName: "shared-secret",
				AllowAsyncLossConsent: true,
			},
			{
				Name:                  "r2",
				Partition:             "p2",
				Table:                 "items",
				Replicas:              1,
				Image:                 "img:v1",
				CredentialsSecretName: "shared-secret",
				AllowAsyncLossConsent: true,
			},
		},
	}, profile)
	if err == nil || !strings.Contains(err.Error(), "cannot share credentialsSecretName") {
		t.Fatalf("expected shared secret rejection, got %v", err)
	}
}

func TestValidateV1Alpha2ClusterUpdateAllowsPartitionReadersOnManagedPVC(t *testing.T) {
	replicas := int32(3)
	genesis := "Create"
	base := V1Alpha2Cluster{
		APIVersion: V1Alpha2APIVersion,
		Kind:       "RhizaCluster",
		Metadata:   map[string]json.RawMessage{"name": json.RawMessage(`"app"`), "namespace": json.RawMessage(`"ns"`)},
		Spec: V1Alpha2ClusterSpec{
			PersistentVolume:    &V1Alpha2PersistentVolume{Size: "10Gi"},
			RuntimeProfileRef:   &V1Alpha2RuntimeProfileRef{Name: "runtime", Key: "runtime.json"},
			ApplicationProtocol: types.ManagedApplicationProtocolSQLKV,
			GenesisIntent:       &genesis,
			LogicalID:           "app-1",
			Replicas:            &replicas,
			AutomaticRecovery:   "OFF",
			Workload: V1Alpha2Workload{
				PodTemplate: V1Alpha2PodTemplate{
					Spec: V1Alpha2PodSpec{
						Containers: []V1Alpha2Container{{Name: "app", Image: "ghcr.io/example/app@sha256:" + strings.Repeat("a", 64)}},
					},
				},
			},
		},
	}
	next := base
	next.Spec.PartitionReaders = []V1Alpha2PartitionReaderSpec{{
		Name:                  "tenant-a",
		Partition:             "tenant-a",
		Table:                 "orders_read",
		Replicas:              2,
		Image:                 "ghcr.io/example/reader:v1",
		CredentialsSecretName: "reader-secret",
	}}
	if err := ValidateV1Alpha2ClusterUpdate(base, next); err != nil {
		t.Fatalf("expected PartitionReaders update on ManagedPVC to succeed, got %v", err)
	}
}
