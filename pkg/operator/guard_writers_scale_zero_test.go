package operator

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestGuardWritersSourceAllowsExplicitScaleToZero(t *testing.T) {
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
				PeerURL:   fmt.Sprintf("quic://127.0.0.%d:1234", i),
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
	stage := guardStage{
		Spec:       spec,
		Deployment: "dep",
		Target: V1Alpha2BeforeAckTarget{
			Ref:        ref,
			Assignment: plan,
			Bootstrap:  boot,
		},
	}

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	run := func(depReplicas any, includeReplicas bool, source bool) error {
		mux := http.NewServeMux()
		mux.HandleFunc("/api/v1/namespaces/ns/secrets/"+p.ProfileSecretName, func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"immutable": true,
				"metadata":  map[string]any{"name": p.ProfileSecretName, "namespace": "ns", "uid": "sec-uid"},
				"data":      map[string]any{runtimeProfileKey(spec.RuntimeProfileRef): rawProfile},
			})
		})
		mux.HandleFunc("/apis/apps/v1/namespaces/ns/deployments/dep", func(w http.ResponseWriter, _ *http.Request) {
			depSpec := object{"template": object{"spec": tplSpec}}
			if includeReplicas {
				depSpec["replicas"] = depReplicas
			}
			_ = json.NewEncoder(w).Encode(object{
				"metadata": object{
					"uid":             "dep-uid",
					"generation":      2,
					"annotations":     object{"deployment.kubernetes.io/revision": "1"},
					"ownerReferences": []any{object{"kind": "RhizaCluster", "uid": ref.UID, "controller": true}},
				},
				"spec": depSpec,
			})
		})
		mux.HandleFunc("/apis/apps/v1/namespaces/ns/replicasets", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(object{
				"items": []any{object{
					"metadata": object{
						"uid":             "rs-uid",
						"annotations":     object{"deployment.kubernetes.io/revision": "1"},
						"ownerReferences": []any{object{"kind": "Deployment", "uid": "dep-uid", "controller": true}},
					},
					"spec": object{"template": object{"spec": tplSpec}},
				}},
			})
		})
		mux.HandleFunc("/api/v1/namespaces/ns/pods", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(object{"items": []any{}})
		})
		srv := httptest.NewTLSServer(mux)
		defer srv.Close()
		gw := &guardWriters{kube: &Kubernetes{BaseURL: srv.URL, Client: srv.Client(), Namespace: "ns", TokenFile: tokenFile}, profile: p}
		if source {
			_, err = gw.verifySourceWriters(t.Context(), stage)
		} else {
			_, err = gw.verifyWriters(t.Context(), stage)
		}
		return err
	}

	if err := run(0, true, true); err != nil {
		t.Fatalf("expected verifySourceWriters to allow explicit replicas=0, got %v", err)
	}
	if err := run(0, false, true); err == nil {
		t.Fatal("expected verifySourceWriters to reject omitted spec.replicas")
	}
	if err := run(2, true, true); err == nil {
		t.Fatal("expected verifySourceWriters to reject mismatched non-zero replicas=2")
	}
	if err := run(4, true, true); err == nil {
		t.Fatal("expected verifySourceWriters to reject unauthorized scale-out replicas=4")
	}
	if err := run(0, true, false); err == nil {
		t.Fatal("expected verifyWriters (target) to reject replicas=0")
	}
}

func TestReconcileGuardSourceDeploymentReplicas(t *testing.T) {
	p := testGuardProfile()
	p.Storage.AdminToken = "admin-token-0123456789"
	replicas := int32(3)
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "sql", UID: "c1"}
	spec := V1Alpha2ClusterSpec{
		LogicalID:           "logical",
		ApplicationProtocol: p.ApplicationProtocol,
		RuntimeProfileRef:   &V1Alpha2RuntimeProfileRef{Name: p.ProfileSecretName},
		Replicas:            &replicas,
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
				PeerURL:   fmt.Sprintf("quic://127.0.0.%d:1234", i),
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
	stage := guardStage{
		Spec:       spec,
		Deployment: "dep",
		Target: V1Alpha2BeforeAckTarget{
			Ref:        ref,
			Assignment: plan,
			Bootstrap:  boot,
		},
	}
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name      string
		live      int64
		wantCall  bool
		wantCount int64
	}{
		{name: "matching 3", live: 3, wantCall: false},
		{name: "zero triggers DR path untouched", live: 0, wantCall: false},
		{name: "drift 3 to 2 restored to 3", live: 2, wantCall: true, wantCount: 3},
		{name: "drift 3 to 5 restored to 3", live: 5, wantCall: true, wantCount: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gotPut bool
			var gotReplicas int64
			var gotRV string
			mux := http.NewServeMux()
			mux.HandleFunc("/apis/apps/v1/namespaces/ns/deployments/dep", func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(object{
					"metadata": object{
						"uid":             "dep-uid",
						"resourceVersion": "42",
						"generation":      2,
						"annotations":     object{"deployment.kubernetes.io/revision": "1"},
						"ownerReferences": []any{object{"kind": "RhizaCluster", "uid": ref.UID, "controller": true}},
					},
					"spec": object{"replicas": tc.live},
				})
			})
			mux.HandleFunc("/apis/apps/v1/namespaces/ns/deployments/dep/scale", func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPut {
					t.Errorf("expected PUT on /scale, got %s", r.Method)
				}
				var body object
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Fatal(err)
				}
				gotPut = true
				gotReplicas = number(nested(body, "spec", "replicas"))
				gotRV = str(nested(body, "metadata", "resourceVersion"))
				_ = json.NewEncoder(w).Encode(body)
			})
			srv := httptest.NewTLSServer(mux)
			defer srv.Close()
			kube := &Kubernetes{BaseURL: srv.URL, Client: srv.Client(), Namespace: "ns", TokenFile: tokenFile}
			corrected, err := reconcileGuardSourceDeploymentReplicas(t.Context(), kube, ref, stage)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if corrected != tc.wantCall || gotPut != tc.wantCall {
				t.Fatalf("corrected=%v gotPut=%v want=%v", corrected, gotPut, tc.wantCall)
			}
			if tc.wantCall && (gotReplicas != tc.wantCount || gotRV != "42") {
				t.Fatalf("got replicas=%d rv=%q, want replicas=%d rv=42", gotReplicas, gotRV, tc.wantCount)
			}
		})
	}
}

func mustManagedNodeID(t *testing.T, podUID string) quepaxa.NodeID {
	t.Helper()
	id, err := types.ManagedNodeID(podUID)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
