package operator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func profileTestKube(t *testing.T, server *httptest.Server, namespace string) *Kubernetes {
	t.Helper()
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("test-token"), 0600); err != nil {
		t.Fatal(err)
	}
	return &Kubernetes{BaseURL: server.URL, Namespace: namespace, Client: server.Client(), TokenFile: token}
}

func namespacedProfileCluster(t *testing.T, namespace, uid, key string) map[string]any {
	t.Helper()
	var cluster map[string]any
	if err := json.Unmarshal([]byte(phase9CurrentManagedCluster()), &cluster); err != nil {
		t.Fatal(err)
	}
	metadata := cluster["metadata"].(map[string]any)
	metadata["namespace"], metadata["uid"], metadata["name"] = namespace, uid, "cluster"
	cluster["spec"].(map[string]any)["runtimeProfileRef"] = map[string]any{"name": "runtime", "key": key}
	return cluster
}

func TestWatchNamespaceSelection(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want []string
	}{
		{"", []string{"control"}}, {"alpha,beta", []string{"alpha", "beta"}},
		{" alpha , beta ", []string{"alpha", "beta"}}, {"*", []string{"*"}},
		{"alpha,alpha", nil}, {"*,alpha", nil}, {"alpha,", nil}, {"../beta", nil},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			got, err := ParseV1Alpha2WatchNamespaces(tc.raw, "control")
			if (err != nil) != (tc.want == nil) || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %v, %v; want %v", got, err, tc.want)
			}
		})
	}
}

func TestClusterProfileNamespaceCredentialsAndSecretKey(t *testing.T) {
	profiles := map[string]V1Alpha2RuntimeProfile{}
	for _, namespace := range []string{"alpha", "beta"} {
		profile := phase9RuntimeProfile()
		profile.Storage.ObjStoreBucket = namespace + "-bucket"
		profile.Storage.ObjStoreSecretKey = namespace + "-credential-sentinel"
		profile.Storage.AdminToken = namespace + "-admin-sentinel"
		profiles[namespace] = profile
	}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for namespace, profile := range profiles {
			if r.Method != http.MethodGet {
				t.Error("profile lookup mutated Kubernetes")
			}
			if r.URL.Path == "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/"+namespace+"/rhizaclusters/cluster" {
				_ = json.NewEncoder(w).Encode(namespacedProfileCluster(t, namespace, namespace+"-uid", "profile.json"))
				return
			}
			if r.URL.Path == "/api/v1/namespaces/"+namespace+"/secrets/runtime" {
				body, _ := json.Marshal(profile)
				_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{"name": "runtime", "namespace": namespace, "uid": namespace + "-secret", "resourceVersion": "3"}, "data": map[string][]byte{"profile.json": body}})
				return
			}
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	for namespace, want := range profiles {
		kube := profileTestKube(t, server, namespace)
		got, err := LoadV1Alpha2ClusterRuntimeProfile(context.Background(), kube, V1Alpha2ClusterRef{Namespace: namespace, Name: "cluster", UID: namespace + "-uid"})
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s profile was not isolated: %v", namespace, err)
		}
		pod, err := V1Alpha2ManagedSQLPodSpec(V1Alpha2ClusterRef{Namespace: namespace, Name: "cluster", UID: namespace + "-uid"}, got, []V1Alpha2Container{{Name: "app", Image: "app:v1"}}, "profile.json")
		if err != nil {
			t.Fatal(err)
		}
		volumes := pod["volumes"].([]any)
		secret := volumes[len(volumes)-1].(map[string]any)["secret"].(map[string]any)
		projection := secret["items"].([]any)[0].(map[string]any)
		if secret["secretName"] != "runtime" || projection["key"] != "profile.json" || projection["path"] != "runtime.json" {
			t.Fatal("selected Secret key was not projected to the fixed host path")
		}
	}
}

func TestSharedPrefixExampleSameNamespaceProfiles(t *testing.T) {
	b, err := os.ReadFile("../../deploy/operator-managed/shared-prefix.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	profiles := map[string]V1Alpha2RuntimeProfile{}
	clusters := map[string]V1Alpha2Cluster{}
	objects := map[string]map[string]any{}
	decoder := yaml.NewDecoder(bytes.NewReader(b))
	for {
		var doc map[string]any
		if err := decoder.Decode(&doc); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		meta := doc["metadata"].(map[string]any)
		name := meta["name"].(string)
		if meta["namespace"] != "rhiza" {
			t.Fatal("example must reuse the installed managed namespace")
		}
		meta["uid"], meta["resourceVersion"] = name+"-uid", "1"
		switch doc["kind"] {
		case "Secret":
			profileJSON := doc["stringData"].(map[string]any)["runtime.json"].(string)
			profile, err := DecodeV1Alpha2RuntimeProfile(strings.NewReader(profileJSON))
			if err != nil || profile.ProfileSecretName != name {
				t.Fatalf("example profile identity: %v", err)
			}
			if _, exists := profiles[name]; exists {
				t.Fatal("duplicate profile Secret")
			}
			profiles[name] = profile
			objects["/api/v1/namespaces/rhiza/secrets/"+name] = map[string]any{
				"apiVersion": "v1", "kind": "Secret", "metadata": meta,
				"data": map[string][]byte{"runtime.json": []byte(profileJSON)},
			}
		case "RhizaCluster":
			raw, err := json.Marshal(doc)
			if err != nil {
				t.Fatal(err)
			}
			cluster, err := DecodeV1Alpha2Cluster(raw)
			if err != nil {
				t.Fatal(err)
			}
			if _, exists := clusters[name]; exists {
				t.Fatal("duplicate cluster")
			}
			clusters[name] = cluster
			objects["/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/rhiza/rhizaclusters/"+name] = doc
		default:
			t.Fatal("unexpected example resource")
		}
	}
	if len(profiles) != 2 || len(clusters) != 2 {
		t.Fatal("example must contain two profiles and two clusters")
	}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		object, ok := objects[r.URL.Path]
		if r.Method != http.MethodGet || !ok {
			t.Errorf("unexpected profile request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(object)
	}))
	defer server.Close()
	kube := profileTestKube(t, server, "rhiza")
	bindings := map[string]string{}
	for _, suffix := range []string{"alpha", "beta"} {
		name, secret := "database-"+suffix, "runtime-"+suffix
		cluster, ok := clusters[name]
		if !ok || cluster.Spec.RuntimeProfileRef == nil || cluster.Spec.RuntimeProfileRef.Name != secret || runtimeProfileKey(cluster.Spec.RuntimeProfileRef) != "runtime.json" {
			t.Fatal("cluster must select its own same-namespace Secret")
		}
		ref := V1Alpha2ClusterRef{Namespace: "rhiza", Name: name, UID: name + "-uid"}
		profile, err := LoadV1Alpha2ClusterRuntimeProfile(context.Background(), kube, ref)
		if err != nil || !reflect.DeepEqual(profile, profiles[secret]) {
			t.Fatalf("same-namespace profile selection failed: %v", err)
		}
		storage := profile.Storage
		if storage.ObjStoreProvider != "s3" || storage.ObjStoreBucket != "REPLACE_WITH_SAME_EXISTING_BUCKET" || storage.ObjStoreEndpoint != "REPLACE_WITH_SAME_S3_HOST_AND_OPTIONAL_PORT" || storage.ObjStoreRegion != "REPLACE_WITH_SAME_REGION" || storage.ObjStorePrefix != "team-"+suffix || storage.ObjStoreDurability != "before-ack" {
			t.Fatal("example must share one destination with distinct base prefixes")
		}
		plan, _, err := BuildV1Alpha2RuntimePlan(ref, cluster.Spec.LogicalID, name+"-deployment", profile, nil)
		if err != nil || plan.Generation != 0 {
			t.Fatalf("example runtime plan failed: %v", err)
		}
		bindings[name] = plan.PhysicalBinding
	}
	if bindings["database-alpha"] == bindings["database-beta"] {
		t.Fatal("cluster storage bindings overlapped")
	}
}

func TestClusterProfileRejectsMismatchedSecretAndRedactsErrors(t *testing.T) {
	for _, mutation := range []string{"name", "namespace", "uid", "deleting", "profileName", "invalidJSON", "missingKey"} {
		t.Run(mutation, func(t *testing.T) {
			profile := phase9RuntimeProfile()
			profile.Storage.ObjStoreSecretKey = "credential-sentinel"
			if mutation == "profileName" {
				profile.ProfileSecretName = "another"
			}
			body, _ := json.Marshal(profile)
			if mutation == "invalidJSON" {
				body = []byte(`{"credential-sentinel":`)
			}
			metadata := map[string]any{"name": "runtime", "namespace": "alpha", "uid": "secret-uid", "resourceVersion": "3"}
			switch mutation {
			case "name":
				metadata["name"] = "another"
			case "namespace":
				metadata["namespace"] = "beta"
			case "uid":
				metadata["uid"] = ""
			case "deleting":
				metadata["deletionTimestamp"] = "2026-12-05T00:00:00Z"
			}
			data := map[string][]byte{"runtime.json": body}
			if mutation == "missingKey" {
				data = nil
			}
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/alpha/rhizaclusters/cluster":
					_ = json.NewEncoder(w).Encode(namespacedProfileCluster(t, "alpha", "alpha-uid", ""))
				case "/api/v1/namespaces/alpha/secrets/runtime":
					_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "Secret", "metadata": metadata, "data": data})
				default:
					t.Errorf("unexpected namespace or resource: %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			kube := profileTestKube(t, server, "alpha")
			_, err := LoadV1Alpha2ClusterRuntimeProfile(context.Background(), kube, V1Alpha2ClusterRef{Name: "cluster", Namespace: "alpha", UID: "alpha-uid"})
			if err == nil || strings.Contains(err.Error(), "credential-sentinel") {
				t.Fatalf("unsafe Secret error: %v", err)
			}
		})
	}
}

func TestAllNamespaceListSameNamesAndPagination(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/apis/rhiza.mrchypark.dev/v1alpha2/rhizaclusters" {
			t.Errorf("unexpected list path: %s", r.URL.Path)
		}
		namespace, next := "alpha", "page2"
		if r.URL.Query().Get("continue") == "page2" {
			namespace, next = "beta", ""
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": V1Alpha2APIVersion, "kind": "RhizaClusterList", "metadata": map[string]any{"resourceVersion": "9", "continue": next}, "items": []any{namespacedProfileCluster(t, namespace, namespace+"-uid", "")}})
	}))
	defer server.Close()
	kube := profileTestKube(t, server, "")
	var refs []V1Alpha2ClusterRef
	if err := initializeV1Alpha2ListWith(context.Background(), kube, func(ref V1Alpha2ClusterRef) error { refs = append(refs, ref); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(refs) != 2 || refs[0].Namespace != "alpha" || refs[1].Namespace != "beta" || refs[0].Name != refs[1].Name {
		t.Fatalf("same-name clusters were lost: %v", refs)
	}
}

func TestNamespaceScanContinuesAfterBadSecret(t *testing.T) {
	seen := map[string]int{}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen[r.URL.Path]++
		for _, namespace := range []string{"alpha", "beta"} {
			base := "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/" + namespace + "/rhizaclusters"
			cluster := namespacedProfileCluster(t, namespace, namespace+"-uid", "")
			if r.URL.Path == base {
				_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": V1Alpha2APIVersion, "kind": "RhizaClusterList", "metadata": map[string]any{"resourceVersion": "9"}, "items": []any{cluster}})
				return
			}
			if r.URL.Path == base+"/cluster" {
				_ = json.NewEncoder(w).Encode(cluster)
				return
			}
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	kube := profileTestKube(t, server, "control")
	if err := initializeV1Alpha2Namespaces(context.Background(), kube, []string{"alpha", "beta"}); err != nil {
		t.Fatal(err)
	}
	for _, namespace := range []string{"alpha", "beta"} {
		if seen[fmt.Sprintf("/api/v1/namespaces/%s/secrets/runtime", namespace)] != 1 {
			t.Fatal("bad Secret prevented another namespace from reconciling")
		}
	}
	if kube.Namespace != "control" {
		t.Fatal("watching mutated the leader election namespace")
	}
}

func TestCommittedProfileRejectsStorageRetargetingAllowsCredentialRotation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(*V1Alpha2RuntimeProfile)
		allowed bool
	}{
		{"bucket", func(p *V1Alpha2RuntimeProfile) { p.Storage.ObjStoreBucket = "other-bucket" }, false},
		{"endpoint", func(p *V1Alpha2RuntimeProfile) { p.Storage.ObjStoreEndpoint = "other.example.test" }, false},
		{"prefix", func(p *V1Alpha2RuntimeProfile) { p.Storage.ObjStorePrefix = "other-prefix" }, false},
		{"durability", func(p *V1Alpha2RuntimeProfile) { p.Storage.ObjStoreDurability = "async" }, false},
		{"reconfiguration", func(p *V1Alpha2RuntimeProfile) { p.Storage.EnableReconfiguration = !p.Storage.EnableReconfiguration }, false},
		{"peerPort", func(p *V1Alpha2RuntimeProfile) { p.PeerPort++ }, false},
		{"credentials", func(p *V1Alpha2RuntimeProfile) {
			p.Storage.ObjStoreAccessKey = "new-access"
			p.Storage.ObjStoreSecretKey = "new-secret-sentinel"
			p.Storage.AdminToken = "new-admin-sentinel"
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, kube := phase9Setup(t, phase9CurrentManagedCluster())
			profile := phase9RuntimeProfile()
			if _, err := ReconcileV1Alpha2ManagedInitialization(context.Background(), kube, phase2Ref, profile); err != nil {
				t.Fatal(err)
			}
			posts, puts := s.posts, s.puts
			tc.mutate(&profile)
			_, err := ReconcileV1Alpha2ManagedInitialization(context.Background(), kube, phase2Ref, profile)
			if (err == nil) != tc.allowed || (err != nil && strings.Contains(err.Error(), "sentinel")) {
				t.Fatalf("wrong profile mutation outcome: %v", err)
			}
			if s.posts != posts || s.puts != puts {
				t.Fatal("committed profile check wrote Kubernetes resources")
			}
		})
	}
}

func TestRuntimeProfileReferenceValidation(t *testing.T) {
	for _, ref := range []map[string]any{
		{"name": "other/runtime"}, {"name": "runtime", "namespace": "other"},
		{"name": "runtime", "key": "../runtime.json"}, {"name": ""},
	} {
		cluster := namespacedProfileCluster(t, "alpha", "alpha-uid", "")
		cluster["spec"].(map[string]any)["runtimeProfileRef"] = ref
		raw, _ := json.Marshal(cluster)
		if _, err := DecodeV1Alpha2Cluster(raw); err == nil {
			t.Fatal("unsafe cross-namespace or invalid profile reference accepted")
		}
	}
}

func TestRuntimeProfileReferenceUpdateIsImmutable(t *testing.T) {
	decode := func(ref *V1Alpha2RuntimeProfileRef) V1Alpha2Cluster {
		t.Helper()
		raw, _ := json.Marshal(namespacedProfileCluster(t, "alpha", "alpha-uid", ""))
		cluster, err := DecodeV1Alpha2Cluster(raw)
		if err != nil {
			t.Fatal(err)
		}
		cluster.Spec.RuntimeProfileRef = ref
		return cluster
	}
	old := decode(&V1Alpha2RuntimeProfileRef{Name: "runtime"})
	for _, ref := range []*V1Alpha2RuntimeProfileRef{nil, {Name: "other"}, {Name: "runtime", Key: "other.json"}} {
		if err := ValidateV1Alpha2ClusterUpdate(old, decode(ref)); err == nil {
			t.Fatal("runtime profile reference changed")
		}
	}
	if err := ValidateV1Alpha2ClusterUpdate(decode(nil), old); err == nil {
		t.Fatal("runtime profile reference added after creation")
	}
	if err := ValidateV1Alpha2ClusterUpdate(old, decode(&V1Alpha2RuntimeProfileRef{Name: "runtime", Key: "runtime.json"})); err != nil {
		t.Fatal("explicit default key changed effective reference", err)
	}
}

func TestAllNamespaceListRejectsIncompleteIdentityOrPagination(t *testing.T) {
	for _, failure := range []string{"resourceVersion", "duplicateUID", "duplicateName", "repeatedToken"} {
		t.Run(failure, func(t *testing.T) {
			pages := 0
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				pages++
				namespace, uid, version, next := "alpha", "alpha-uid", "9", "page2"
				if pages > 1 {
					namespace, uid, next = "beta", "beta-uid", ""
					switch failure {
					case "resourceVersion":
						version = "10"
					case "duplicateUID":
						uid = "alpha-uid"
					case "duplicateName":
						namespace = "alpha"
					case "repeatedToken":
						next = "page2"
					}
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": V1Alpha2APIVersion, "kind": "RhizaClusterList", "metadata": map[string]any{"resourceVersion": version, "continue": next}, "items": []any{namespacedProfileCluster(t, namespace, uid, "")}})
			}))
			defer server.Close()
			kube := profileTestKube(t, server, "")
			calls := 0
			err := initializeV1Alpha2ListWith(context.Background(), kube, func(V1Alpha2ClusterRef) error { calls++; return nil })
			if err == nil || calls != 0 {
				t.Fatalf("incomplete or ambiguous list reconciled: calls=%d err=%v", calls, err)
			}
		})
	}
}
