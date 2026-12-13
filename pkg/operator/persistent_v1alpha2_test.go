package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPersistentRuntimeProfileRejectsIgnoredStorage(t *testing.T) {
	p := map[string]any{"InitImage": "init:1", "PeerPort": 9090, "ProfileSecretName": "runtime"}
	b, _ := json.Marshal(p)
	if _, err := decodePVCProfile(b, "runtime"); err != nil {
		t.Fatal(err)
	}
	for _, storage := range []any{nil, map[string]any{}, map[string]any{"objstore_bucket": "ignored"}} {
		p["Storage"] = storage
		b, _ := json.Marshal(p)
		if _, err := decodePVCProfile(b, "runtime"); err == nil {
			t.Fatal("accepted ignored Storage field")
		}
	}
}

func TestPersistentVoterProjection(t *testing.T) {
	ref := V1Alpha2ClusterRef{Namespace: "test", Name: "cluster", UID: "uid"}
	name, _ := V1Alpha2GenesisDeploymentName(ref.UID)
	intent := "Create"
	c := V1Alpha2Cluster{APIVersion: V1Alpha2APIVersion, Kind: "RhizaCluster", Spec: V1Alpha2ClusterSpec{LogicalID: "test", GenesisIntent: &intent, Replicas: phase1Int32(3), PersistentVolume: &V1Alpha2PersistentVolume{Size: "1Gi"}, RuntimeProfileRef: &V1Alpha2RuntimeProfileRef{Name: "runtime"}}}
	c.Spec.Workload.PodTemplate.Spec.Containers = []V1Alpha2Container{{Name: "app", Image: "example:1"}}
	if err := ValidateV1Alpha2Cluster(c); err != nil {
		t.Fatal(err)
	}
	changed := c
	changed.Spec.Replicas = phase1Int32(4)
	if ValidateV1Alpha2ClusterUpdate(c, changed) == nil {
		t.Fatal("accepted PVC membership change")
	}
	changed = c
	changed.Spec.ApplicationProtocol = managedPVCFixture(t).Spec.ApplicationProtocol
	if !c.Spec.FixedPVC() || c.Spec.ManagedPVC() || ValidateV1Alpha2ClusterUpdate(c, changed) == nil {
		t.Fatal("fixed PVC allowed switching to managed membership")
	}
	profile := V1Alpha2RuntimeProfile{InitImage: "init:1", PeerPort: 9090, ProfileSecretName: "runtime"}
	objects := map[string]map[string]any{}
	wantIDs := []string{strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)}
	ids := append([]string(nil), wantIDs...)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enc := json.NewEncoder(w)
		path := r.URL.Path
		switch r.Method {
		case http.MethodPost:
			var obj map[string]any
			if err := json.NewDecoder(r.Body).Decode(&obj); err != nil {
				t.Error(err)
				return
			}
			meta := obj["metadata"].(map[string]any)
			meta["uid"] = "owned"
			objects[path+"/"+meta["name"].(string)] = obj
		case http.MethodPut:
			if !strings.HasSuffix(path, "/status") {
				t.Error(path)
			}
			var update V1Alpha2Cluster
			if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
				t.Error(err)
			}
			c.Status = update.Status
		case http.MethodGet:
			if strings.Contains(path, "/pods/") {
				for i, id := range ids {
					pod := fmt.Sprintf("%s-%d", name, i)
					if !strings.HasSuffix(path, "/"+pod) {
						continue
					}
					meta := map[string]any{"name": pod, "namespace": "test", "uid": "pod-" + pod, "ownerReferences": []any{map[string]any{"controller": true, "apiVersion": "apps/v1", "kind": "StatefulSet", "uid": "owned", "name": name}}}
					state := map[string]any{"terminated": map[string]any{"exitCode": 0, "message": id}}
					_ = enc.Encode(map[string]any{"metadata": meta, "status": map[string]any{"initContainerStatuses": []any{map[string]any{"name": "prepare-pvc", "state": state}}}})
					return
				}
			}
			if obj := objects[path]; obj != nil {
				_ = enc.Encode(obj)
				return
			}
			http.NotFound(w, r)
		default:
			t.Errorf("unexpected %s", r.Method)
		}
	}))
	defer server.Close()
	k := profileTestKube(t, server, "test")
	run := func() error { return reconcilePVC(context.Background(), k, ref, c, profile) }
	if err := run(); err != nil {
		t.Fatal(err)
	}
	claimPrefix := "/api/v1/namespaces/test/persistentvolumeclaims/data-" + name + "-"
	stsPath := "/apis/apps/v1/namespaces/test/statefulsets/" + name
	objects[claimPrefix+"2"] = map[string]any{}
	if run() == nil || objects[stsPath] != nil {
		t.Fatal("adopted preexisting claim")
	}
	delete(objects, claimPrefix+"2")
	if err := run(); err != nil {
		t.Fatal(err)
	}
	if err := run(); err != nil || len(c.Status) != 0 {
		t.Fatal("committed before claims bound", err)
	}
	for i := range ids {
		n := fmt.Sprint(i)
		meta := map[string]any{"namespace": "test", "name": "data-" + name + "-" + n, "uid": "claim-" + n, "labels": map[string]string{"rhiza.mrchypark.dev/cluster-uid": ref.UID}}
		objects[claimPrefix+n] = map[string]any{"metadata": meta, "status": map[string]string{"phase": "Bound"}}
	}
	sts := objects["/apis/apps/v1/namespaces/test/statefulsets/"+name]
	raw, _ := json.Marshal(sts)
	for _, s := range []string{"Parallel", "Retain", "prepare-pvc", "await-pvc", "RHIZA_PVC_PEER_TOKEN", "RHIZA_PVC_CONFIG", "/handoff/config.json", "RHIZA_PVC_SERVICE", "RHIZA_PVC_PEER_PORT", "RHIZA_APP_MODE", "ReadWriteOnce"} {
		if !strings.Contains(string(raw), s) {
			t.Fatalf("missing %s", s)
		}
	}
	ids[2] = ids[0]
	if run() == nil || len(c.Status) != 0 {
		t.Fatal("accepted duplicate disk")
	}
	ids[2] = wantIDs[2]
	if err := run(); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/namespaces/test/configmaps/" + name + "-roster"
	if objects[path] != nil || len(c.Status) == 0 {
		t.Fatal("roster not committed before projection")
	}
	m := objects[claimPrefix+"2"]["metadata"].(map[string]any)
	m["uid"] = "replaced"
	if run() == nil || objects[path] != nil {
		t.Fatal("published after claim replacement")
	}
	m["uid"] = "claim-2"
	m["labels"] = map[string]string{"rhiza.mrchypark.dev/cluster-uid": "other"}
	if run() == nil || objects[path] != nil {
		t.Fatal("published with foreign claim")
	}
	m["labels"] = map[string]string{"rhiza.mrchypark.dev/cluster-uid": ref.UID}
	ids[0] = strings.Repeat("d", 64)
	expected, _ := json.Marshal(wantIDs)
	for i := 0; i < 2; i++ {
		delete(objects, path)
		if err := run(); err != nil {
			t.Fatal(err)
		}
		cm := objects[path]
		if cm["immutable"] != true || cm["data"].(map[string]any)["roster.json"] != string(expected) {
			t.Fatal("lost disk silently joined")
		}
	}
	objects[path]["immutable"] = false
	if run() == nil {
		t.Fatal("accepted mutable projection")
	}
}
