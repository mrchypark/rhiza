package operator

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

func managedPVCFixture(t *testing.T) V1Alpha2Cluster {
	t.Helper()
	c, err := DecodeV1Alpha2Cluster([]byte(phase9CurrentManagedCluster()))
	if err != nil {
		t.Fatal(err)
	}
	c.Spec.PersistentVolume = &V1Alpha2PersistentVolume{Size: "1024Mi", StorageClassName: "local-path"}
	c.Spec.RuntimeProfileRef = &V1Alpha2RuntimeProfileRef{Name: "runtime"}
	c.Spec.Replicas = new(int32(3))
	return c
}

func TestManagedPVCScaleContract(t *testing.T) {
	c := managedPVCFixture(t)
	if err := ValidateV1Alpha2Cluster(c); err != nil {
		t.Fatal(err)
	}
	if !c.Spec.ManagedPVC() {
		t.Fatal("wrong membership contract")
	}
	next := c
	next.Spec.Replicas = new(int32(5))
	if ValidateV1Alpha2ClusterUpdate(c, next) == nil {
		t.Fatal("scaled before genesis")
	}
	c.Status = mustManagedJSON(map[string]any{"genesis": map[string]any{}})
	next.Status = c.Status
	if err := ValidateV1Alpha2ClusterUpdate(c, next); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*V1Alpha2ClusterSpec){
		func(s *V1Alpha2ClusterSpec) { s.PersistentVolume = nil },
		func(s *V1Alpha2ClusterSpec) { s.PersistentVolume = &V1Alpha2PersistentVolume{Size: "2Gi"} },
		func(s *V1Alpha2ClusterSpec) { s.ApplicationProtocol = "" },
		func(s *V1Alpha2ClusterSpec) { s.Replicas = nil },
		func(s *V1Alpha2ClusterSpec) { s.Replicas = new(int32(2)) },
	} {
		next = c
		change(&next.Spec)
		if ValidateV1Alpha2ClusterUpdate(c, next) == nil {
			t.Fatalf("unsafe transition: %+v", next.Spec)
		}
	}
}

func TestManagedPVCBootstrapBindings(t *testing.T) {
	c := managedPVCFixture(t)
	_, store, name := phase8Setup(t, phase9CurrentManagedCluster(), "")
	profile := phase9RuntimeProfile()
	profile.WriterImage = ""
	profile.Service = ""
	profile.Policy = AutoPolicy{}
	ref := phase2Ref
	clusterPath, err := store.path(ref)
	if err != nil {
		t.Fatal(err)
	}
	apps := "/apis/apps/v1/namespaces/ns/statefulsets"
	core := "/api/v1/namespaces/ns"
	objects := map[string]any{clusterPath: c, core + "/serviceaccounts/" + V1Alpha2ManagedHostServiceAccount: managedFixtureServiceAccount(ref), core + "/secrets/runtime": map[string]any{"metadata": map[string]string{"name": "runtime", "namespace": "ns", "uid": "secret"}, "data": map[string][]byte{"runtime.json": mustManagedJSON(profile)}}}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if r.Method == http.MethodPost {
			var obj map[string]any
			if err := json.NewDecoder(r.Body).Decode(&obj); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			meta := obj["metadata"].(map[string]any)
			n := meta["name"].(string)
			path += "/" + n
			if objects[path] != nil {
				w.WriteHeader(409)
				return
			}
			meta["uid"] = "uid-" + n
			meta["resourceVersion"] = "11"
			spec := obj["spec"].(map[string]any)
			if obj["kind"] == "Service" && spec["clusterIP"] == nil {
				spec["clusterIP"] = "10.43.0.1" + strings.TrimSuffix(strings.TrimPrefix(n, name+"-"), "-peer")
			}
			if obj["kind"] == "StatefulSet" {
				claim := spec["volumeClaimTemplates"].([]any)[0].(map[string]any)
				claim["status"] = map[string]any{"phase": "Pending"}
				claim["spec"].(map[string]any)["resources"] = map[string]any{"requests": map[string]string{"storage": "1Gi"}}
			}
			objects[path] = obj
		}
		v, ok := objects[path]
		if !ok {
			w.WriteHeader(404)
			return
		}
		if err := json.NewEncoder(w).Encode(v); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	k := store.Kube
	k.Client = server.Client()
	k.BaseURL = server.URL
	objects[core+"/pods"] = map[string]any{"kind": "PodList", "apiVersion": "v1", "metadata": map[string]string{"resourceVersion": "2"}, "items": []any{}}
	_, err = ReconcileV1Alpha2ManagedInitialization(t.Context(), k, ref, profile)
	if err == nil || !strings.Contains(err.Error(), "bootstrap identities not ready") {
		t.Fatalf("expected pending bootstrap: %v", err)
	}
	sts := objects[apps+"/"+name].(map[string]any)
	stsUID := sts["metadata"].(map[string]any)["uid"].(string)
	spec := sts["spec"].(map[string]any)
	template := spec["template"].(map[string]any)["spec"]
	security := template.(map[string]any)["securityContext"].(map[string]any)
	if security["fsGroupChangePolicy"] != "OnRootMismatch" || security["fsGroup"] != float64(65532) {
		t.Fatalf("unsafe PVC remount security: %v", security)
	}
	if _, ok := V1Alpha2ManagedPodSecurity()["fsGroupChangePolicy"]; ok {
		t.Fatal("PVC remount policy leaked into the default Pod profile")
	}
	claim := spec["volumeClaimTemplates"].([]any)[0].(map[string]any)
	claimSpec := claim["spec"].(map[string]any)
	claimSpec["volumeName"] = "pv"
	var pods []any
	for i := 0; i < 3; i++ {
		n := name + "-" + strconv.Itoa(i)
		id := "pod-" + n
		pvc := managedClaimName(n)
		disk := "disk-" + n
		objects[core+"/persistentvolumeclaims/"+pvc] = map[string]any{"kind": "PersistentVolumeClaim", "apiVersion": "v1", "metadata": map[string]any{"uid": disk, "name": pvc, "namespace": "ns", "resourceVersion": "9", "labels": claim["metadata"].(map[string]any)["labels"]}, "spec": claimSpec, "status": map[string]string{"phase": "Bound"}}
		var podSpec map[string]any
		if err := json.Unmarshal(mustManagedJSON(template), &podSpec); err != nil {
			t.Fatal(err)
		}
		podSpec["volumes"] = append(podSpec["volumes"].([]any), map[string]any{"name": V1Alpha2BootstrapVolume, "persistentVolumeClaim": map[string]string{"claimName": pvc}})
		managedFixtureAdmitPodToken(podSpec)
		key := base64.StdEncoding.EncodeToString([]byte(strings.Repeat(string(rune('a'+i)), 32)))
		msg := mustManagedJSON(map[string]any{"version": 1, "publicKey": key, "registrationUID": id, "claimUID": disk})
		pod := map[string]any{"kind": "Pod", "apiVersion": "v1", "metadata": map[string]any{"uid": id, "name": n, "namespace": "ns", "resourceVersion": "7", "ownerReferences": []any{map[string]any{"apiVersion": "apps/v1", "kind": "StatefulSet", "controller": true, "name": name, "uid": stsUID}}}, "spec": podSpec, "status": map[string]any{"podIP": fmt.Sprintf("10.42.0.%d", i+1), "initContainerStatuses": []any{map[string]any{"name": V1Alpha2PrepareIdentityContainer, "state": map[string]any{"terminated": map[string]any{"exitCode": 0, "message": string(msg)}}}, map[string]any{"name": V1Alpha2AwaitBootstrapContainer, "state": map[string]any{"running": map[string]any{}}}}}}
		objects[core+"/pods/"+n] = pod
		pods = append(pods, pod)
	}
	objects[core+"/pods"].(map[string]any)["items"] = pods
	collect := func() ([]V1Alpha2BootstrapMember, error) {
		return CollectV1Alpha2BootstrapMembers(t.Context(), k, ref, name, stsUID, profile.InitImage, 3, profile.PeerPort, profile)
	}
	members, err := collect()
	if err != nil {
		t.Fatal(err)
	}
	if len(members) != 3 {
		t.Fatalf("members=%d", len(members))
	}
	for _, m := range members {
		if !strings.HasPrefix(m.Member.PeerURL, "quic://10.43.0.") {
			t.Fatal("used transient Pod IP")
		}
	}
	n := name + "-0"
	liveSecurity := pods[0].(map[string]any)["spec"].(map[string]any)["securityContext"].(map[string]any)
	for _, policy := range []string{"Always", ""} {
		liveSecurity["fsGroupChangePolicy"] = policy
		if policy == "" {
			delete(liveSecurity, "fsGroupChangePolicy")
		}
		if _, err := collect(); err == nil || !strings.Contains(err.Error(), "invalid managed pod security") {
			t.Fatalf("expected refusal for fsGroupChangePolicy %q, got %v", policy, err)
		}
	}
	liveSecurity["fsGroupChangePolicy"] = "OnRootMismatch"
	b, err := ManagedStatefulPod(t.Context(), k, ref, "", n, "pod-"+n)
	if err != nil || b.WorkloadUID != stsUID || b.ClaimUID != "disk-"+n || b.PeerIP != "10.43.0.10" {
		t.Fatalf("unexpected binding %+v: %v", b, err)
	}
	// ManagedStatefulPod runs inside Managed PVC embedded pods and must tolerate
	// operator-only spec fields (including podDisruptionBudget and future fields),
	// while operator-side CollectV1Alpha2BootstrapMembers keeps strict validation.
	liveClusterPath := "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/ns/rhizaclusters/cluster"
	var clusterObj map[string]any
	if err := json.Unmarshal(mustManagedJSON(objects[liveClusterPath]), &clusterObj); err != nil {
		t.Fatal(err)
	}
	clusterSpec := clusterObj["spec"].(map[string]any)
	clusterSpec["podDisruptionBudget"] = map[string]any{"enabled": false}
	clusterSpec["futureOperatorField"] = map[string]any{"mode": "canary"}
	savedCluster := objects[liveClusterPath]
	objects[liveClusterPath] = clusterObj
	b, err = ManagedStatefulPod(t.Context(), k, ref, "", n, "pod-"+n)
	if err != nil || b.WorkloadUID != stsUID || b.ClaimUID != "disk-"+n || b.PeerIP != "10.43.0.10" {
		t.Fatalf("ManagedStatefulPod failed with future operator-only spec field: binding=%+v err=%v", b, err)
	}
	if _, err := collect(); err == nil {
		t.Fatal("CollectV1Alpha2BootstrapMembers must keep rejecting unknown operator spec fields")
	}
	objects[liveClusterPath] = savedCluster
	if ValidateManagedStatefulPod(t.Context(), k, ref, "stale", n, "pod-"+n) == nil {
		t.Fatal("accepted foreign controller")
	}
	metadata := objects[core+"/persistentvolumeclaims/"+managedClaimName(n)].(map[string]any)["metadata"].(map[string]any)
	metadata["uid"] = "replacement"
	if _, err := collect(); err == nil {
		t.Fatal("accepted changed claim UID")
	}
	metadata["uid"] = "disk-" + n
	selector := objects[core+"/services/"+n+"-peer"].(map[string]any)["spec"].(map[string]any)["selector"].(map[string]any)
	delete(selector, "statefulset.kubernetes.io/pod-name")
	if _, err := collect(); err == nil {
		t.Fatal("accepted shared Service")
	}
}
