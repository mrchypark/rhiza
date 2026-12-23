package operator

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestEmbeddedBeforeAckRechecksExistingAnchor(t *testing.T) {
	p := testGuardProfile()
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: guardTargetPrefix + "dest", UID: "target"}
	plan, _, err := BuildV1Alpha2RuntimePlan(ref, "logical", "dep", p, nil)
	if err != nil {
		t.Fatal(err)
	}
	target := V1Alpha2BeforeAckTarget{Ref: ref, Assignment: plan}
	var expected [32]byte
	expected[0] = 1
	const base = "/api/v1/namespaces/ns/configmaps"
	for _, tc := range []struct {
		name   string
		change func(object)
	}{
		{"matching", nil},
		{"wrong anchor", func(cm object) { asObject(cm["data"])["anchor"] = strings.Repeat("2", 64) }},
		{"wrong assignment", func(cm object) { asObject(cm["data"])["assignment"] = strings.Repeat("3", 64) }},
		{"mutable", func(cm object) { cm["immutable"] = false }},
		{"deleting", func(cm object) { asObject(cm["metadata"])["deletionTimestamp"] = "2026-01-01T00:00:00Z" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Path == base:
					w.WriteHeader(http.StatusConflict)
				case r.Method == http.MethodGet && r.URL.Path == base+"/"+guardPinName(ref):
					cm := object{"metadata": object{"name": guardPinName(ref), "namespace": ref.Namespace}, "immutable": true,
						"data": object{"assignment": hashJSON(plan), "anchor": hex.EncodeToString(expected[:])}}
					if tc.change != nil {
						tc.change(cm)
					}
					_ = json.NewEncoder(w).Encode(cm)
				default:
					t.Errorf("unexpected recovery pin operation: %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			})
			if err := installGuardPin(t.Context(), k, p, target, expected); (err != nil) != (tc.change != nil) {
				t.Fatalf("existing anchor check: %v", err)
			}
		})
	}
}

func TestEmbeddedGuardAssignmentAndPod(t *testing.T) {
	for _, factory := range []func() V1Alpha2RuntimeProfile{testGuardProfile, asyncGuardProfile} {
		p := factory()
		t.Run(p.GuardVersion(), func(t *testing.T) {
			value := "prod"
			app := V1Alpha2Container{Name: "app", Image: p.WriterImage, Command: []string{"/app"}, Args: []string{"serve"}, Env: []V1Alpha2EnvVar{{Name: "APP_ENV", Value: &value}}, Ports: []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8181}}, ReadinessProbe: &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Port: 8181, Path: "/readyz"}}}
			spec := V1Alpha2ClusterSpec{ApplicationProtocol: p.ApplicationProtocol, RuntimeProfileRef: &V1Alpha2RuntimeProfileRef{Name: p.ProfileSecretName}}
			spec.Workload.PodTemplate.Spec.Containers = []V1Alpha2Container{app}
			if err := validateGuardWorkload(spec, p); err != nil {
				t.Fatal(err)
			}
			for _, ref := range []V1Alpha2ClusterRef{{Namespace: "ns", Name: "source", UID: "old"}, {Namespace: "ns", Name: guardTargetPrefix + "dest", UID: "new"}} {
				target := ref.UID == "new"
				plan, _, err := BuildV1Alpha2RuntimePlan(ref, "logical", "dep", p, nil)
				if err != nil {
					t.Fatal(err)
				}
				if _, _, err := ManagedGenerationGuard(t.Context(), nil, ref, p, plan, p.GuardVersion()); (err == nil) == target {
					t.Fatalf("target=%v err=%v", target, err)
				}
				pod, err := V1Alpha2ManagedSQLPodSpec(ref, p, []V1Alpha2Container{app})
				if err != nil {
					t.Fatal(err)
				}
				raw := mustMarshal(pod)
				for _, bad := range []string{"serve-managed-sql", "--guard-sql-secret", "rhiza-sql-credential"} {
					if strings.Contains(string(raw), bad) {
						t.Fatalf("reference setting %s leaked", bad)
					}
				}
				if strings.Contains(string(raw), "--verify-guard-pin-access") != target {
					t.Fatal("wrong pin check")
				}
				var live, want object
				for _, out := range []*object{&live, &want} {
					if err := json.Unmarshal(raw, out); err != nil {
						t.Fatal(err)
					}
				}
				main := asObject(list(live["containers"])[0])
				env := map[string]string{}
				for _, entry := range list(main["env"]) {
					e := asObject(entry)
					env[str(e["name"])] = str(e["value"])
				}
				if env[GenerationGuardEnv] != p.GuardVersion() || env["RHIZA_CLUSTER_NAME"] != ref.Name || env["RHIZA_CLUSTER_UID"] != ref.UID || env["APP_ENV"] != value || main["image"] != app.Image || list(main["command"])[0] != "/app" || list(main["args"])[0] != "serve" {
					t.Fatal("wrong application or identity")
				}
				get := asObject(nested(main, "readinessProbe", "httpGet"))
				get["scheme"] = "HTTP"
				if err := checkGuardPod(live, want); err != nil {
					t.Fatal(err)
				}
				get["path"] = "/wrong"
				if checkGuardPod(live, want) == nil {
					t.Fatal("changed readiness accepted")
				}
			}
			for _, change := range []func(*V1Alpha2Container){
				func(c *V1Alpha2Container) { c.Image = "other" },
				func(c *V1Alpha2Container) { c.ReadinessProbe = &V1Alpha2Probe{} },
				func(c *V1Alpha2Container) { c.Env = []V1Alpha2EnvVar{{Name: GenerationGuardEnv, Value: &value}} },
				func(c *V1Alpha2Container) { c.Env = []V1Alpha2EnvVar{{Name: "RHIZA_APP_MODE", Value: &value}} },
			} {
				bad := app
				change(&bad)
				if validateGuardContainer(bad, p) == nil {
					t.Fatal("invalid app accepted")
				}
			}
			port := object{"port": float64(80), "targetPort": "http"}
			svc := object{"metadata": object{"name": p.Service}, "spec": object{"ports": []any{port}}}
			for _, v := range []any{"http", float64(8181), float64(8080), "peer-quic", nil} {
				port["targetPort"] = v
				if (validateGuardService(svc, p.Service, app, p.PeerPort) == nil) != (v == "http" || v == float64(8181)) {
					t.Fatalf("targetPort=%v", v)
				}
			}
		})
	}
}

func TestEmbeddedGuardArming(t *testing.T) {
	var pods []object
	target := V1Alpha2BeforeAckTarget{Bootstrap: V1Alpha2BootstrapPlan{Durability: types.ObjectStoreDurabilityBeforeAck}}
	for _, id := range []string{"one", "two", "three"} {
		pods = append(pods, runningGuardTestPod(id))
		target.Bootstrap.Members = append(target.Bootstrap.Members, V1Alpha2BootstrapMember{PodUID: id})
	}
	ann := object{guardSuspect: "old", guardSource: "uid"}
	reachable := false
	probe := func(context.Context, object, types.ClusterID, quepaxa.NodeID, string) (network.VoterRecoveryStatus, bool) {
		return network.VoterRecoveryStatus{Ready: true, Quorum: true, Durability: string(target.Bootstrap.Durability)}, reachable
	}
	arm := func() error { return armEmbeddedGuard(t.Context(), ann, "stamp", pods, target, "admin", probe) }
	if arm() == nil || ann[guardArmed] != nil {
		t.Fatal("missing endpoint armed auto recovery")
	}
	reachable = true
	cond := asObject(list(nested(pods[2], "status", "conditions"))[0])
	cond["status"] = "False"
	if arm() == nil || ann[guardArmed] != nil {
		t.Fatal("unready app armed auto recovery")
	}
	cond["status"] = "True"
	if err := arm(); err != nil || ann[guardArmed] != "stamp" || ann[guardSuspect] != nil || ann[guardSource] != nil {
		t.Fatalf("arming: %v %v", err, ann)
	}
}

func TestGuardProbeInventory(t *testing.T) {
	tr, ok := guardHTTPClient().Transport.(*http.Transport)
	if !ok || tr.Proxy != nil {
		t.Fatal("bearer transport can use a proxy")
	}
	pod := func(uid, ip, rs string, port float64) object {
		p := runningGuardTestPod(uid)
		asObject(p["metadata"])["ownerReferences"] = []any{object{"uid": rs}}
		asObject(p["status"])["podIP"] = ip
		asObject(list(nested(p, "spec", "containers"))[0])["ports"] = []any{object{"containerPort": port, "name": "http"}}
		return p
	}
	a := pod("a", "10.0.0.1", "rs", 8080)
	b := pod("b", "10.0.0.2", "rs", 8080)
	c := pod("c", "10.0.0.3", "rs", 8080)
	src := []object{a, b, c}
	if err := matchGuardProbePods(src, []object{c, b, a}); err != nil {
		t.Fatal(err)
	}
	for _, live := range [][]object{
		{a, b}, {a, b, c, a}, {a, b, b}, {a, b, pod("d", "10.0.0.3", "rs", 8080)},
		{a, b, pod("c", "10.0.0.4", "rs", 8080)}, {a, b, pod("c", "10.0.0.3", "another", 8080)}, {a, b, pod("c", "10.0.0.3", "rs", 8081)},
	} {
		if matchGuardProbePods(src, live) == nil {
			t.Fatal("changed inventory accepted")
		}
	}
}

func TestGuardUnknownInventoryNeverProbed(t *testing.T) {
	for _, factory := range []func() V1Alpha2RuntimeProfile{testGuardProfile, asyncGuardProfile} {
		p := factory()
		t.Run(p.GuardVersion(), func(t *testing.T) {
			ctx := t.Context()
			store, ref, _, _, _, _ := testV1Alpha2ClusterWithArchive(t, p.Storage.ObjStoreDurability)
			a, err := LoadV1Alpha2Admission(ctx, store, ref)
			if err != nil {
				t.Fatal(err)
			}
			probe := func(context.Context, object, types.ClusterID, quepaxa.NodeID, string) (network.VoterRecoveryStatus, bool) {
				t.Error("sent bearer without verified source")
				return network.VoterRecoveryStatus{}, false
			}
			now := time.Now()
			since := now.Add(-time.Minute)
			intent := &guardIntent{version: p.GuardVersion(), sourceAuthority: a.Authority(), guardChecks: &guardWriters{profile: p}}
			if h, err := assessV1Alpha2Quorum(ctx, store, ref, "admin", p.Policy, true, now, since, nil, probe, intent); err == nil || h.Decision == AutoRecover {
				t.Fatal("initial sample counted unverified loss")
			}
			req := V1Alpha2BeforeAckRequest{Source: ref, Guards: intent, Automatic: &V1Alpha2AutomaticAttempt{Authority: a.Authority(), AdminToken: "admin", Policy: p.Policy, SuspectedSince: since}}
			if err := req.authorize(ctx, store, a, probe); !errors.Is(err, errGuardObservationReset) {
				t.Fatalf("preseal sample: %v", err)
			}
		})
	}
}

func runningGuardTestPod(uid string) object {
	return object{
		"metadata": object{"uid": uid},
		"spec":     object{"containers": []any{object{"name": "app"}}},
		"status": object{
			"phase":             "Running",
			"conditions":        []any{object{"type": "Ready", "status": "True"}},
			"containerStatuses": []any{object{"name": "app", "state": object{"running": object{}}}},
		},
	}
}

func TestGuardProbeRejectsStalePodBeforeSending(t *testing.T) {
	verified := []object{runningGuardTestPod("one"), runningGuardTestPod("two"), runningGuardTestPod("three")}
	target := V1Alpha2BeforeAckTarget{Bootstrap: V1Alpha2BootstrapPlan{Durability: types.ObjectStoreDurabilityBeforeAck, Members: make([]V1Alpha2BootstrapMember, 3)}}
	probe := func(context.Context, object, types.ClusterID, quepaxa.NodeID, string) (network.VoterRecoveryStatus, bool) {
		t.Fatal("sent bearer with stale inventory")
		return network.VoterRecoveryStatus{}, false
	}
	for _, change := range []func(object, object){
		func(s, c object) { s["phase"] = "Failed" },
		func(s, c object) { s["phase"] = "Succeeded" },
		func(s, c object) { delete(s, "phase") },
		func(s, c object) { delete(s, "containerStatuses") },
		func(s, c object) { c["name"] = "other" },
		func(s, c object) { c["state"] = object{"waiting": object{}} },
		func(s, c object) { c["state"] = object{"terminated": object{}} },
		func(s, c object) { c["state"] = object{"running": object{}, "terminated": object{}} },
	} {
		stale := runningGuardTestPod("three")
		status := asObject(stale["status"])
		change(status, asObject(list(status["containerStatuses"])[0]))
		live := []object{verified[0], verified[1], stale}
		if matchGuardProbePods(verified, live) == nil {
			t.Fatal("stale voter accepted for source probe")
		}
		if checkGuardVoters(t.Context(), live, target, "admin", 0, probe) == nil {
			t.Fatal("stale voter accepted for arming")
		}
		if checkGuardTargetReady(t.Context(), live, target, "admin", 1, probe) == nil {
			t.Fatal("stale voter accepted for cutover")
		}
	}
	p := runningGuardTestPod("three")
	status := asObject(p["status"])
	delete(status, "conditions")
	asObject(list(status["containerStatuses"])[0])["lastState"] = object{"terminated": object{}}
	if err := matchGuardProbePods(verified, []object{verified[0], verified[1], p}); err != nil {
		t.Fatalf("running, unhealthy source: %v", err)
	}
}

func TestGuardReferenceServicePort(t *testing.T) {
	for _, tc := range []struct {
		port   int32
		target any
		ok     bool
	}{
		{0, nil, true}, {0, "http", false}, {0, float64(9090), false},
		{8181, float64(8181), true}, {8181, "http", true}, {8181, nil, false}, {8181, float64(8080), false},
	} {
		app := V1Alpha2Container{}
		if tc.port != 0 {
			app.Ports = []V1Alpha2ContainerPort{{Name: "http", ContainerPort: tc.port}}
		}
		port := object{"port": float64(8080), "targetPort": tc.target}
		svc := object{"metadata": object{"name": "sql"}, "spec": object{"ports": []any{port}}}
		if (validateGuardService(svc, "sql", app, 9443) == nil) != tc.ok {
			t.Fatalf("listener=%d target=%v", tc.port, tc.target)
		}
		port["protocol"] = "UDP"
		if validateGuardService(svc, "sql", app, 9443) == nil {
			t.Fatal("UDP accepted")
		}
	}
	multiApp := V1Alpha2Container{Ports: []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8081}, {Name: "internal", ContainerPort: 8085}}}
	multiSvc := object{"metadata": object{"name": "api"}, "spec": object{"ports": []any{
		object{"name": "http", "port": float64(8081), "targetPort": "http", "protocol": "TCP"},
		object{"name": "internal", "port": float64(8085), "targetPort": float64(8085), "protocol": "TCP"},
	}}}
	if err := validateGuardService(multiSvc, "api", multiApp, 9443); err != nil {
		t.Fatalf("multi-port TCP Service targeting http rejected: %v", err)
	}
	noHTTP := object{"metadata": object{"name": "api"}, "spec": object{"ports": []any{
		object{"name": "internal", "port": float64(8085), "targetPort": float64(8085), "protocol": "TCP"},
		object{"name": "metrics", "port": float64(9090), "targetPort": float64(9090), "protocol": "TCP"},
	}}}
	if validateGuardService(noHTTP, "api", multiApp, 9443) == nil {
		t.Fatal("multi-port Service without HTTP target accepted")
	}
	udpExtra := object{"metadata": object{"name": "api"}, "spec": object{"ports": []any{
		object{"name": "http", "port": float64(8081), "targetPort": "http", "protocol": "TCP"},
		object{"name": "internal", "port": float64(8085), "targetPort": float64(8085), "protocol": "UDP"},
	}}}
	if validateGuardService(udpExtra, "api", multiApp, 9443) == nil {
		t.Fatal("multi-port Service with UDP port accepted")
	}
	peerNumeric := object{"metadata": object{"name": "api"}, "spec": object{"ports": []any{
		object{"name": "http", "port": float64(8081), "targetPort": "http", "protocol": "TCP"},
		object{"name": "peer", "port": float64(9443), "targetPort": float64(9443), "protocol": "TCP"},
	}}}
	if validateGuardService(peerNumeric, "api", multiApp, 9443) == nil {
		t.Fatal("multi-port Service targeting numeric peer port accepted")
	}
	peerNamed := object{"metadata": object{"name": "api"}, "spec": object{"ports": []any{
		object{"name": "http", "port": float64(8081), "targetPort": "http", "protocol": "TCP"},
		object{"name": "peer", "port": float64(9443), "targetPort": "peer-quic", "protocol": "TCP"},
	}}}
	if validateGuardService(peerNamed, "api", multiApp, 9443) == nil {
		t.Fatal("multi-port Service targeting peer-quic accepted")
	}
	aliasApp := V1Alpha2Container{Ports: []V1Alpha2ContainerPort{
		{Name: "http", ContainerPort: 8081},
		{Name: "cluster-mesh", ContainerPort: 9443},
	}}
	peerAlias := object{"metadata": object{"name": "api"}, "spec": object{"ports": []any{
		object{"name": "http", "port": float64(8081), "targetPort": "http", "protocol": "TCP"},
		object{"name": "mesh", "port": float64(9443), "targetPort": "cluster-mesh", "protocol": "TCP"},
	}}}
	if validateGuardService(peerAlias, "api", aliasApp, 9443) == nil {
		t.Fatal("multi-port Service targeting named peerPort alias accepted")
	}
	emptySvc := object{"metadata": object{"name": "api"}, "spec": object{"ports": []any{}}}
	if validateGuardService(emptySvc, "api", multiApp, 9443) == nil {
		t.Fatal("empty ports Service accepted")
	}
}
