package operator

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestEmbeddedRuntimePreservesApplicationAndIdentity(t *testing.T) {
	value := "production"
	c := V1Alpha2Container{
		Name: "app", Image: "app:v1", Command: []string{"/app"}, Args: []string{"serve"},
		Env:            []V1Alpha2EnvVar{{Name: "MODE", Value: &value}},
		ReadinessProbe: &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Path: "/ready", Port: 8080}},
	}
	profile := V1Alpha2RuntimeProfile{EmbeddedRuntime: true, ProfileSecretName: "runtime", InitImage: "init:v1", PeerPort: 9090}
	pod, err := V1Alpha2ManagedSQLPodSpec(V1Alpha2ClusterRef{Name: "c", Namespace: "ns", UID: "uid"}, profile, []V1Alpha2Container{c})
	if err != nil {
		t.Fatal(err)
	}
	containers := pod["containers"].([]map[string]any)
	if len(containers) != 1 || containers[0]["image"] != c.Image || !reflect.DeepEqual(containers[0]["command"], c.Command) || !reflect.DeepEqual(containers[0]["args"], c.Args) {
		t.Fatalf("application container not preserved: %#v", containers)
	}
	if containers[0]["readinessProbe"] == nil {
		t.Fatal("missing readiness probe")
	}
	b, _ := json.Marshal(containers[0]["env"])
	var env []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(b, &env); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, e := range env {
		if seen[e.Name] {
			t.Fatalf("duplicate env %s", e.Name)
		}
		seen[e.Name] = true
	}
	for _, name := range []string{"MODE", "POD_UID", "POD_NAME", "POD_NAMESPACE", "RHIZA_CLUSTER_NAME", "RHIZA_CLUSTER_UID"} {
		if !seen[name] {
			t.Errorf("missing %s", name)
		}
	}
	for _, name := range []string{"POD_UID", "POD_NAME", "POD_NAMESPACE", "RHIZA_CLUSTER_NAME", "RHIZA_CLUSTER_UID"} {
		if err := validateV1Alpha2Env([]V1Alpha2EnvVar{{Name: name, Value: &value}}); err == nil {
			t.Errorf("accepted reserved %s", name)
		}
	}
}

func TestEmbeddedReadinessKubernetesDefaults(t *testing.T) {
	want := json.RawMessage(`{"httpGet":{"port":8080}}`)
	live := json.RawMessage(`{"httpGet":{"path":"/","port":8080,"scheme":"HTTP"},"initialDelaySeconds":0,"periodSeconds":10,"timeoutSeconds":1,"successThreshold":1,"failureThreshold":3}`)
	if !embeddedReadinessJSONEqual(live, want) {
		t.Fatal("Kubernetes defaults must compare equal")
	}
	bad := json.RawMessage(`{"httpGet":{"path":"/","port":8080,"scheme":"HTTPS"},"periodSeconds":10,"timeoutSeconds":1,"successThreshold":1,"failureThreshold":3}`)
	if embeddedReadinessJSONEqual(bad, want) {
		t.Fatal("different scheme must not compare equal")
	}
}

func TestEmbeddedUpgradeComparison(t *testing.T) {
	v := "production"
	live := []V1Alpha2EnvVar{{Name: "POD_UID"}, {Name: "MODE", Value: &v}}
	want := []V1Alpha2EnvVar{{Name: "MODE", Value: &v}}
	if !embeddedEnvEqual(live, want) {
		t.Fatal("injected variables must not trigger rollout")
	}
	want[0].Value = nil
	if embeddedEnvEqual(live, want) {
		t.Fatal("changed application env must trigger rollout")
	}
	period := int32(10)
	if !embeddedProbeEqual(&V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Path: "/", Port: 8080}, PeriodSeconds: &period}, &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Port: 8080}}) {
		t.Fatal("defaulted probe must compare equal")
	}
}

func TestEmbeddedFieldRefDefaultVersion(t *testing.T) {
	want := json.RawMessage(`[{"name":"APP_POD","valueFrom":{"fieldRef":{"fieldPath":"metadata.name"}}}]`)
	live := json.RawMessage(`[{"name":"APP_POD","valueFrom":{"fieldRef":{"apiVersion":"v1","fieldPath":"metadata.name"}}}]`)
	if !embeddedEnvironmentJSONEqual(live, want) {
		t.Fatal("bootstrap rejected defaulted fieldRef")
	}
	var l, w []V1Alpha2EnvVar
	if err := json.Unmarshal(live, &l); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(want, &w); err != nil {
		t.Fatal(err)
	}
	if !embeddedEnvEqual(l, w) {
		t.Fatal("upgrade detected change due to fieldRef default")
	}
	w[0].ValueFrom = json.RawMessage(`{"fieldRef":{"fieldPath":"metadata.namespace"}}`)
	if embeddedEnvEqual(l, w) {
		t.Fatal("different fieldPath must trigger rollout")
	}
	if embeddedEnvironmentJSONEqual(json.RawMessage(`[{"name":"APP_POD","valueFrom":{"fieldRef":{"apiVersion":"v2","fieldPath":"metadata.name"}}}]`), want) {
		t.Fatal("different apiVersion must be rejected")
	}
}

func TestEmbeddedEmptyEnvironmentDefault(t *testing.T) {
	want := json.RawMessage(`[{"name":"EMPTY","value":""}]`)
	live := json.RawMessage(`[{"name":"EMPTY"}]`)
	if !embeddedEnvironmentJSONEqual(live, want) {
		t.Fatal("bootstrap rejected omitted empty value")
	}
	var actual, desired []V1Alpha2EnvVar
	if err := json.Unmarshal(live, &actual); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(want, &desired); err != nil {
		t.Fatal(err)
	}
	if !embeddedEnvEqual(actual, desired) {
		t.Fatal("upgrade detected change for omitted empty value")
	}
	if embeddedEnvironmentJSONEqual(json.RawMessage(`[{"name":"EMPTY","value":"nonempty"}]`), want) {
		t.Fatal("nonempty value must not match")
	}
}

func TestReferenceHostRejectsIgnoredApplicationSettings(t *testing.T) {
	profile := V1Alpha2RuntimeProfile{ProfileSecretName: "runtime", InitImage: "init:v1", PeerPort: 9090}
	ref := V1Alpha2ClusterRef{Name: "c", Namespace: "ns", UID: "uid"}
	for name, container := range map[string]V1Alpha2Container{
		"command": {Name: "app", Image: "app:v1", Command: []string{"app"}},
		"args":    {Name: "app", Image: "app:v1", Args: []string{"serve"}},
		"env":     {Name: "app", Image: "app:v1", Env: []V1Alpha2EnvVar{{Name: "APP"}}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := V1Alpha2ManagedSQLPodSpec(ref, profile, []V1Alpha2Container{container}); err == nil {
				t.Fatal("expected rejection")
			}
		})
	}
}
