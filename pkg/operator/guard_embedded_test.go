package operator

import (
	"context"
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

func TestEmbeddedGuardAssignmentAndPod(t *testing.T) {
	for _, factory := range []func() V1Alpha2RuntimeProfile{testGuardProfile, asyncGuardProfile} {
		p := factory()
		p.EmbeddedRuntime = true
		p.GuardOnly.SQLSecret = nil
		t.Run(p.GuardOnly.Version, func(t *testing.T) {
			value := "prod"
			app := V1Alpha2Container{Name: "app", Image: p.GuardOnly.WriterImage, Command: []string{"/app"}, Args: []string{"serve"}, Env: []V1Alpha2EnvVar{{Name: "APP_ENV", Value: &value}}, Ports: []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8181}}, ReadinessProbe: &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Port: 8181, Path: "/readyz"}}}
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
				other, _, err := BuildV1Alpha2RuntimePlan(ref, "logical", "dep", factory(), nil)
				if err != nil || other.AssignmentID == plan.AssignmentID || other.PhysicalBinding == plan.PhysicalBinding {
					t.Fatalf("reference binding: %v", err)
				}
				if _, _, err := ManagedGenerationGuard(t.Context(), nil, ref, p, other, p.GuardOnly.Version); err == nil {
					t.Fatal("reference assignment accepted")
				}
				if ok, _, err := ManagedGenerationGuard(t.Context(), nil, ref, p, plan, p.GuardOnly.Version); ok == target || (err == nil) == target {
					t.Fatalf("target=%v guard=%v err=%v", target, ok, err)
				}
				pod, err := V1Alpha2ManagedSQLPodSpec(ref, p, []V1Alpha2Container{app})
				if err != nil {
					t.Fatal(err)
				}
				raw := mustMarshal(pod)
				for _, bad := range []string{"serve-managed-sql", "--guard-sql-secret", V1Alpha2GuardSQLSecretVolume} {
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
				if env[GenerationGuardEnv] != p.GuardOnly.Version || env["RHIZA_CLUSTER_NAME"] != ref.Name || env["RHIZA_CLUSTER_UID"] != ref.UID || env["APP_ENV"] != value || main["image"] != app.Image || list(main["command"])[0] != "/app" || list(main["args"])[0] != "serve" {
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
				func(c *V1Alpha2Container) { c.ReadinessProbe = nil },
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
			svc := object{"metadata": object{"name": p.GuardOnly.Service}, "spec": object{"ports": []any{port}}}
			for _, v := range []any{"http", float64(8181), float64(8080), "peer-quic", nil} {
				port["targetPort"] = v
				if (validateEmbeddedGuardService(svc, p.GuardOnly.Service, app) == nil) != (v == "http" || v == float64(8181)) {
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
		pods = append(pods, object{"metadata": object{"uid": id}, "status": object{"conditions": []any{object{"type": "Ready", "status": "True"}}}})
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
		return object{"metadata": object{"uid": uid, "ownerReferences": []any{object{"uid": rs}}}, "status": object{"podIP": ip}, "spec": object{"containers": []any{object{"ports": []any{object{"containerPort": port, "name": "http"}}}}}}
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
		t.Run(p.GuardOnly.Version, func(t *testing.T) {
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
			intent := &guardIntent{version: p.GuardOnly.Version, sourceAuthority: a.Authority(), guardChecks: &guardWriters{profile: p}}
			if h, err := assessV1Alpha2Quorum(ctx, store, ref, "admin", p.GuardOnly.Policy, true, now, since, nil, probe, intent); err == nil || h.Decision == AutoRecover {
				t.Fatal("initial sample counted unverified loss")
			}
			req := V1Alpha2BeforeAckRequest{Source: ref, Guards: intent, Automatic: &V1Alpha2AutomaticAttempt{Authority: a.Authority(), AdminToken: "admin", Policy: p.GuardOnly.Policy, SuspectedSince: since}}
			if err := req.authorize(ctx, store, a, probe); !errors.Is(err, errGuardObservationReset) {
				t.Fatalf("preseal sample: %v", err)
			}
		})
	}
}
