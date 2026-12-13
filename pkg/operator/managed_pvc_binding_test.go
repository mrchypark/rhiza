package operator

import (
	"context"
	"net/http"
	"strings"
	"testing"
)

func TestManagedPVCBindingSurvivesPodRestartButNotClaimOrKeyChanges(t *testing.T) {
	ctx := context.Background()
	f, _ := repairTestSetup(t)
	cluster, _, name := replicaScaleFixture(t)
	s, _ := replicaScaleServerFor(t, cluster, name)
	s.useManagedPVC()
	asObject(s.cluster["spec"])["runtimeProfileRef"] = map[string]any{"name": "runtime"}
	spec := asObject(s.deployment["spec"])
	spec["serviceName"], spec["podManagementPolicy"] = name+"-peer", "Parallel"
	pod := name + "-2"
	m := asObject(f.pod["metadata"])
	m["name"] = pod
	m["ownerReferences"] = []any{map[string]any{"apiVersion": "apps/v1", "kind": "StatefulSet", "name": name, "uid": f.plan.DeploymentUID, "controller": true}}
	f.pod["spec"] = map[string]any{"volumes": []any{map[string]any{"name": V1Alpha2BootstrapVolume, "persistentVolumeClaim": map[string]any{"claimName": managedClaimName(pod)}}}}
	f.plan.Replacement.PodName = pod
	f.plan.Replacement.PeerURL = "quic://10.43.0.3:9090"
	init := asObject(f.pod["status"])["initContainerStatuses"].([]any)[0]
	term := asObject(nested(asObject(init), "state", "terminated"))
	report := map[string]any{"version": 1, "publicKey": f.plan.Replacement.PublicKey, "claimUID": "claim", "registrationUID": f.plan.Replacement.PodUID}
	term["message"] = string(mustManagedJSON(report))
	meta := func(name, uid string) map[string]any {
		return map[string]any{"name": name, "namespace": phase2Ref.Namespace, "uid": uid, "resourceVersion": "5"}
	}
	claimMeta := meta(managedClaimName(pod), "claim")
	claimMeta["labels"] = nested(s.deployment, "metadata", "labels")
	claim := map[string]any{"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": claimMeta, "status": map[string]any{"phase": "Bound"}, "spec": map[string]any{"volumeName": "pv1", "volumeMode": "Filesystem", "accessModes": []string{"ReadWriteOnce"}, "resources": map[string]any{"requests": map[string]string{"storage": "1Gi"}}}}
	svcMeta := meta(pod+"-peer", "service")
	svcMeta["ownerReferences"] = nested(s.deployment, "metadata", "ownerReferences")
	selector := map[string]string{v1alpha2ReplicaClusterLabel: phase2Ref.UID, v1alpha2ReplicaGenerationLabel: "0", "statefulset.kubernetes.io/pod-name": pod}
	svc := map[string]any{"apiVersion": "v1", "kind": "Service", "metadata": svcMeta, "spec": map[string]any{"type": "ClusterIP", "clusterIP": "10.43.0.3", "publishNotReadyAddresses": true, "selector": selector, "ports": []any{map[string]any{"port": 9090, "targetPort": 9090, "protocol": "UDP"}}}}
	store := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodGet {
			t.Fatalf("unexpected mutation %s", r.Method)
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/pods/"+pod):
			return replicaScaleResponse(200, f.pod), nil
		case strings.HasSuffix(r.URL.Path, "/services/"+pod+"-peer"):
			return replicaScaleResponse(200, svc), nil
		case strings.HasSuffix(r.URL.Path, "/persistentvolumeclaims/"+managedClaimName(pod)):
			return replicaScaleResponse(200, claim), nil
		default:
			return s.roundTrip(r)
		}
	})
	before, err := ValidateV1Alpha2RepairPodBinding(ctx, store, phase2Ref, f.plan)
	if err != nil {
		t.Fatal(err)
	}
	m["uid"] = "new-pod-uid"
	asObject(f.pod["status"])["podIP"] = "10.42.9.5"
	after, err := ValidateV1Alpha2RepairPodBinding(ctx, store, phase2Ref, f.plan)
	if err != nil || after != before || after.ClaimUID != "claim" {
		t.Fatalf("unchanged registration: %+v %v", after, err)
	}
	if err := validateV1Alpha2RepairPod(ctx, store, phase2Ref, f.plan); err == nil {
		t.Fatal("retained registration accepted as a fresh ADD")
	}
	claimMeta["uid"] = "wrong-claim"
	if _, err := ValidateV1Alpha2RepairPodBinding(ctx, store, phase2Ref, f.plan); err == nil {
		t.Fatal("accepted replaced claim")
	}
	claimMeta["uid"] = "claim"
	f.plan.Replacement.PublicKey[0] ^= 1
	if _, err := ValidateV1Alpha2RepairPodBinding(ctx, store, phase2Ref, f.plan); err == nil {
		t.Fatal("accepted mismatched key")
	}
}
