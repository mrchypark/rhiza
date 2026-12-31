package operator

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func rollingFixture(t *testing.T) (V1Alpha2StatusSnapshot, V1Alpha2RuntimeProfile, V1Alpha2ClusterSpec, object) {
	t.Helper()
	p := testGuardProfile()
	p.PeerPort = 9443
	s := V1Alpha2StatusSnapshot{
		ref:       V1Alpha2ClusterRef{Namespace: "ns", Name: "app", UID: "uid"},
		authority: V1Alpha2AuthorityView{Binding: V1Alpha2AuthorityBinding{DeploymentUID: "dep"}},
		object:    map[string]json.RawMessage{},
	}
	spec := V1Alpha2ClusterSpec{LogicalID: "app", ApplicationProtocol: p.ApplicationProtocol, RuntimeProfileRef: &V1Alpha2RuntimeProfileRef{Name: p.ProfileSecretName}}
	spec.Workload.PodTemplate.Spec.Containers = sidecarContainers(p.WriterImage)
	d := testLiveNoPVCDeploymentForSpec(t, s.ref, p, spec, "dep")
	d["spec"].(map[string]any)["strategy"] = managedRolloutStrategy()
	d["status"] = object{"observedGeneration": 1, "replicas": 3, "updatedReplicas": 3, "readyReplicas": 3, "availableReplicas": 3}
	var dep object
	if err := json.Unmarshal(mustMarshal(d), &dep); err != nil {
		t.Fatal(err)
	}
	return s, p, spec, dep
}

func TestGuardRollingRequiresExplicitStrategyAndExclusiveAdmission(t *testing.T) {
	s, _, spec, _ := rollingFixture(t)
	for _, value := range []string{"", "BlueGreen", "Rolling", "Unsupported"} {
		s.object["metadata"] = mustMarshal(object{"annotations": object{guardUpgradeStrategy: value}})
		rolling, err := guardRollingOptIn(s)
		if rolling != (value == "Rolling") || (err != nil) != (value == "Unsupported") {
			t.Fatalf("strategy %q: rolling=%t err=%v", value, rolling, err)
		}
	}
	digest := s.rolloutDigest(spec.Workload.PodTemplate)
	s.authorityRaw = mustMarshal(object{"guardRolloutPending": digest})
	a := V1Alpha2AdmissionSnapshot{status: s}
	if !replicaStepPending(a) || a.SQLReservationsClosed() {
		t.Fatal("pending rollout must exclude scale but not block writes")
	}
	if _, err := (V1Alpha2BeforeAckRequest{}).bindTarget(a); err == nil {
		t.Fatal("unverified recovery preempted pending rollout")
	}
	s.authorityRaw = mustMarshal(object{"guardRolloutPending": "invalid"})
	if _, err := readGuardRollout(s); err == nil || !guardRolloutPending(s) {
		t.Fatal("malformed pending state must fail closed")
	}
}

func TestGuardRollingRequiresStableDeployment(t *testing.T) {
	s, _, _, dep := rollingFixture(t)
	if !stableRollingDeployment(dep, s, 3) {
		t.Fatal("stable cohort rejected")
	}
	for _, change := range []struct {
		field, key string
		value      any
	}{
		{"metadata", "uid", "other"}, {"metadata", "generation", 2}, {"metadata", "deletionTimestamp", "now"},
		{"spec", "paused", true}, {"spec", "replicas", 4}, {"spec", "strategy", object{"type": "Recreate"}},
		{"status", "availableReplicas", 2}, {"status", "readyReplicas", 2}, {"status", "terminatingReplicas", 1},
	} {
		obj := asObject(dep[change.field])
		previous := obj[change.key]
		if err := json.Unmarshal(mustMarshal(change.value), &change.value); err != nil {
			t.Fatal(err)
		}
		obj[change.key] = change.value
		if stableRollingDeployment(dep, s, 3) {
			t.Errorf("accepted %s.%s=%v", change.field, change.key, change.value)
		}
		obj[change.key] = previous
	}
}

func TestGuardRollingBindsWriterAndSidecarAcrossRestart(t *testing.T) {
	s, p, old, dep := rollingFixture(t)
	want := old
	want.Workload.PodTemplate.Spec.Containers = sidecarContainers("example.com/app@sha256:" + strings.Repeat("c", 64))[:1]
	digest := s.rolloutDigest(want.Workload.PodTemplate)
	_, target, _, err := plannedNoPVCBlueGreenTarget(old, want, p, digest)
	if err != nil {
		t.Fatal(err)
	}
	secret := object{"metadata": object{"name": target.ProfileSecretName, "namespace": s.ref.Namespace, "uid": "secret"}, "immutable": true,
		"data": map[string][]byte{runtimeProfileKey(old.RuntimeProfileRef): mustMarshal(target)}}
	k := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		if r.Method != "GET" || !strings.HasSuffix(r.URL.Path, "/secrets/"+target.ProfileSecretName) {
			t.Fatalf("unexpected %v %s", r.Method, r.URL.Path)
		}
		return phase2Response(200, string(mustMarshal(secret))), nil
	}).Kube
	effective, err := loadRollingTemplate(t.Context(), k, s, p, old, digest)
	if err != nil {
		t.Fatal(err)
	}
	if effective.WriterImage != target.WriterImage || effective.ProfileSecretName != p.ProfileSecretName || effective.CommittedPodTemplate == nil {
		t.Fatal("new writer did not retain original mounted profile")
	}
	if changed, _, err := detectNoPVCBlueGreenUpgrade(t.Context(), k, s.ref, effective, s, want); err != nil || changed {
		t.Fatalf("committed rollout triggered another upgrade: %v", err)
	}
	if changed, src, err := detectNoPVCBlueGreenUpgrade(t.Context(), k, s.ref, effective, s, old); err != nil || !changed || src.Workload.PodTemplate.Spec.Containers[0].Image != effective.WriterImage {
		t.Fatalf("next rollout lost committed source: %v", err)
	}
	if err := setManagedUpgradeTemplate(s.ref, effective, want, asObject(dep["spec"])); err != nil {
		t.Fatal(err)
	}
	var pod object
	if err := json.Unmarshal(mustMarshal(nested(dep, "spec", "template", "spec")), &pod); err != nil {
		t.Fatal(err)
	}
	containers := list(pod["containers"])
	if len(containers) != 1 || asObject(containers[0])["image"] != target.WriterImage || !managedRolloutStrategyMatches(mustMarshal(nested(dep, "spec", "strategy"))) {
		t.Fatal("writer/sidecar replacement or one-at-a-time strategy missing")
	}
	if err := checkGuardPod(pod, pod); err != nil {
		t.Fatal(err)
	}
	asObject(containers[0])["lifecycle"] = object{"preStop": object{"sleep": object{"seconds": 1}}}
	if err := checkGuardPod(pod, pod); err == nil {
		t.Fatal("arbitrary hook accepted")
	}
	secret["immutable"] = false
	if _, err := loadRollingTemplate(t.Context(), k, s, p, old, digest); err == nil {
		t.Fatal("mutable Secret accepted")
	}
	secret["immutable"] = true
	s.authority.Binding.DeploymentUID = "different"
	if _, err := loadRollingTemplate(t.Context(), k, s, p, old, digest); err == nil {
		t.Fatal("unrelated Deployment reused authorization")
	}
}
