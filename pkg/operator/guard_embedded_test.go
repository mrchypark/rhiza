package operator

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
)

func embeddedGuardFixture() (V1Alpha2RuntimeProfile, V1Alpha2ClusterSpec) {
	p := testGuardProfile()
	p.EmbeddedRuntime, p.GuardOnly.TrustedEmbeddedSQL = true, true
	s := V1Alpha2ClusterSpec{RuntimeProfileRef: &V1Alpha2RuntimeProfileRef{Name: p.ProfileSecretName}, ApplicationProtocol: p.ApplicationProtocol}
	s.Workload.PodTemplate.Spec.Containers = []V1Alpha2Container{{
		Name: "app", Image: p.GuardOnly.WriterImage,
		Ports:          []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8080}},
		ReadinessProbe: &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Path: "/readyz", Port: 8080}},
	}}
	return p, s
}

func TestGuardEmbeddedServiceAndReadiness(t *testing.T) {
	port := object{"port": float64(8080), "targetPort": "http", "protocol": "TCP"}
	svc := object{"spec": object{"type": "ClusterIP", "clusterIP": "10.0.0.1", "ports": []any{port}}}
	if !guardAppService(svc) {
		t.Fatal("valid application Service rejected")
	}
	port["targetPort"] = float64(9090)
	if guardAppService(svc) {
		t.Fatal("Service routes to peer port")
	}
	ready := object{"status": object{"phase": "Running", "conditions": []any{object{"type": "Ready", "status": "True"}}}}
	if !guardAppsReady([]object{ready, ready, ready}) || guardAppsReady([]object{ready, ready, {}}) {
		t.Fatal("expected every application to report Ready")
	}
}

func TestGuardEmbeddedAssignmentAndRestart(t *testing.T) {
	p, spec := embeddedGuardFixture()
	if err := validateGuardWorkload(spec, p); err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeV1Alpha2RuntimeProfile(strings.NewReader(string(mustMarshal(p)))); err != nil {
		t.Fatal(err)
	}
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "orders", UID: "source"}
	plan, _, err := BuildV1Alpha2RuntimePlan(ref, "logical", "dep", p, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, other := range []V1Alpha2RuntimeProfile{testGuardProfile(), phase9RuntimeProfile()} {
		if _, _, err := ManagedGenerationGuard(t.Context(), nil, ref, other, plan, GuardOnlyVersion); err == nil {
			t.Fatal("downgraded embedded assignment")
		}
	}
	if ok, pin, err := ManagedGenerationGuard(t.Context(), nil, ref, p, plan, GuardOnlyVersion); err != nil || !ok || pin != ([32]byte{}) {
		t.Fatalf("source guard: %v", err)
	}
	ref.Name, ref.UID = guardTargetPrefix+"replacement", "target"
	plan, _, err = BuildV1Alpha2RuntimePlan(ref, "logical", "new-dep", p, nil)
	if err != nil {
		t.Fatal(err)
	}
	var expected [32]byte
	expected[0] = 1
	cm := object{"metadata": object{"namespace": "ns", "name": guardPinName(ref)}, "immutable": true,
		"data": object{"assignment": hashJSON(plan), "anchor": "01" + strings.Repeat("0", 62)}}
	k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/namespaces/ns/configmaps/"+guardPinName(ref) {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(cm)
	})
	for range 2 {
		if ok, pin, err := ManagedGenerationGuard(t.Context(), k, ref, p, plan, GuardOnlyVersion); err != nil || !ok || pin != expected {
			t.Fatalf("target pin: %v", err)
		}
	}
	if _, _, err := ManagedGenerationGuard(t.Context(), nil, ref, p, plan, GuardOnlyVersion); err == nil {
		t.Fatal("target reopened without pin")
	}
	for _, r := range []V1Alpha2ClusterRef{ref, {Name: "orders", UID: "source", Namespace: "ns"}} {
		pod, err := V1Alpha2ManagedSQLPodSpec(r, p, spec.Workload.PodTemplate.Spec.Containers)
		if err != nil {
			t.Fatal(err)
		}
		var want object
		if err := json.Unmarshal(mustMarshal(pod), &want); err != nil {
			t.Fatal(err)
		}
		if err := checkGuardPod(want, want); err != nil {
			t.Fatal(err)
		}
		main := asObject(list(want["containers"])[0])
		if main["command"] != nil || main["args"] != nil || !strings.Contains(string(mustMarshal(main["env"])), GenerationGuardEnv) ||
			strings.Contains(string(mustMarshal(want["initContainers"])), "--verify-guard-pin-access") != (r.UID == "target") {
			t.Fatal("wrong writer entrypoint or guard wiring")
		}
		var live object
		if err := json.Unmarshal(mustMarshal(pod), &live); err != nil {
			t.Fatal(err)
		}
		asObject(list(live["containers"])[0])["readinessProbe"] = nil
		if checkGuardPod(live, want) == nil {
			t.Fatal("missing readiness accepted")
		}
	}
}

func TestGuardEmbeddedRejectsOverrides(t *testing.T) {
	for name, alter := range map[string]func(*V1Alpha2RuntimeProfile, *V1Alpha2ClusterSpec, *V1Alpha2Container){
		"reference": func(p *V1Alpha2RuntimeProfile, _ *V1Alpha2ClusterSpec, _ *V1Alpha2Container) {
			p.EmbeddedRuntime = false
		},
		"async": func(p *V1Alpha2RuntimeProfile, _ *V1Alpha2ClusterSpec, _ *V1Alpha2Container) {
			*p = asyncGuardProfile()
			p.EmbeddedRuntime = true
			p.GuardOnly.TrustedEmbeddedSQL = true
		},
		"graph": func(p *V1Alpha2RuntimeProfile, s *V1Alpha2ClusterSpec, _ *V1Alpha2Container) {
			p.ApplicationProtocol = sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol
			p.EvidenceFormat = p.ApplicationProtocol
			s.ApplicationProtocol = p.ApplicationProtocol
		},
		"pvc": func(_ *V1Alpha2RuntimeProfile, s *V1Alpha2ClusterSpec, _ *V1Alpha2Container) {
			s.PersistentVolume = &V1Alpha2PersistentVolume{Size: "1Gi"}
		},
		"command": func(_ *V1Alpha2RuntimeProfile, _ *V1Alpha2ClusterSpec, c *V1Alpha2Container) {
			c.Command = []string{"other"}
		},
		"env": func(_ *V1Alpha2RuntimeProfile, _ *V1Alpha2ClusterSpec, c *V1Alpha2Container) {
			c.Env = []V1Alpha2EnvVar{{Name: "RHIZA_APP_MODE"}}
		},
		"mount": func(_ *V1Alpha2RuntimeProfile, _ *V1Alpha2ClusterSpec, c *V1Alpha2Container) {
			c.VolumeMounts = []V1Alpha2VolumeMount{{Name: "other"}}
		},
		"probe": func(_ *V1Alpha2RuntimeProfile, _ *V1Alpha2ClusterSpec, c *V1Alpha2Container) {
			c.ReadinessProbe.HTTPGet.Path = "/fake"
		},
		"port": func(_ *V1Alpha2RuntimeProfile, _ *V1Alpha2ClusterSpec, c *V1Alpha2Container) {
			c.Ports[0].ContainerPort = 9090
		},
		"image": func(_ *V1Alpha2RuntimeProfile, _ *V1Alpha2ClusterSpec, c *V1Alpha2Container) { c.Image = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			p, s := embeddedGuardFixture()
			alter(&p, &s, &s.Workload.PodTemplate.Spec.Containers[0])
			if validateGuardWorkload(s, p) == nil {
				t.Fatal("unsafe combination allowed")
			}
		})
	}
}
