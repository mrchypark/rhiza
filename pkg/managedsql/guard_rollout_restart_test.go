//go:build rhiza_local_testhooks

package managedsql

import (
	"context"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// A,B,C -> A,D,C -> A,D,E -> F,D,E. D's original handoff is no longer the latest
// repair; a restart must use its adopted WAL, not perform a new enrollment.
func TestGuardedRetainedVoterAfterSecondReplacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	configs, f := sqlClusterForProtocolVoters(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, 3, true)
	for i := range configs {
		configs[i].ExperimentalGenerationGuard = true
		configs[i].GuardServiceName = "guard-service"
	}
	store, ref := configs[0].Store, configs[0].Ref
	members := append([]quepaxa.Member(nil), configs[0].Runtime.Members...)
	for _, uid := range []string{"pod-3", "pod-4", "pod-5"} {
		id := mustManagedIDForTest(t, uid)
		members = append(members, quepaxa.Member{ID: id, PeerURL: "quic://" + f.reservePeer(t, id),
			PublicKey: quepaxa.PublicKey(network.PeerPublicKey(configs[0].Runtime.ClusterID, id, uid))})
	}
	pods := replicaObservedPods(make([]Config, len(members)), members)
	for _, pod := range pods[3:] {
		pod["status"].(map[string]any)["containerStatuses"] = []any{map[string]any{
			"name": "app", "restartCount": 0, "state": map[string]any{"waiting": map[string]any{"reason": "ContainerCreating"}},
		}}
	}
	installReplicaObservation(t, store, ref, pods, 3)
	base := store.Kube.Client.Transport
	store.Kube.Client.Transport = repairGateTransport(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodGet && req.URL.Path == "/api/v1/namespaces/"+ref.Namespace+"/services/guard-service" {
			return repairGateJSON(map[string]any{
				"apiVersion": "v1", "kind": "Service",
				"metadata": map[string]any{"name": "guard-service", "namespace": ref.Namespace, "uid": "guard-service-uid"},
				"spec": map[string]any{"selector": map[string]string{
					"rhiza.mrchypark.dev/cluster-uid": ref.UID, "rhiza.mrchypark.dev/generation": "0",
				}},
			}), nil
		}
		return base.RoundTrip(req)
	})
	hosts := openManagedLeaveHosts(t, configs, f)
	if _, err := hosts[0].Execute(ctx, ExecuteRequest{RequestID: "create", SQL: "CREATE TABLE rollout (id INTEGER)"}); err != nil {
		t.Fatal(err)
	}
	replace := func(writer *Host, old, survivor, next int) (Config, *Host) {
		t.Helper()
		if err := f.closeHost(hosts[old]); err != nil {
			t.Fatal(err)
		}
		member := members[next]
		uid := pods[next]["metadata"].(map[string]any)["uid"].(string)
		replacement := operator.V1Alpha2RepairPodRequest{PodName: uid, PodUID: uid,
			NodeID: member.ID, PublicKey: member.PublicKey, PeerURL: member.PeerURL}
		plan, err := writer.PlanVoterReplacement(ctx, replacement, []types.NodeID{writer.cfg.Runtime.NodeID, members[survivor].ID, member.ID})
		if err != nil || plan == nil || plan.Sequence != operator.V1Alpha2RepairAddThenRemove {
			t.Fatalf("plan %s: %+v %v", uid, plan, err)
		}
		done := make(chan error, 1)
		go func() { done <- writer.ReplaceVoter(ctx, *plan) }()
		var handoff *operator.V1Alpha2RepairHandoff
		for handoff == nil {
			live, err := operator.LoadV1Alpha2Admission(ctx, store, ref)
			if err != nil {
				t.Fatal(err)
			}
			if r, ok := live.Repair(); ok && r.Plan.OperationID == plan.OperationID && r.PreparedHandoff != nil {
				handoff = r.PreparedHandoff
				break
			}
			select {
			case err := <-done:
				t.Fatalf("early replacement exit for %s: %v", uid, err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
		binding, err := operator.ValidateV1Alpha2RepairPodBinding(ctx, store, ref, *plan)
		if err != nil {
			t.Fatal(err)
		}
		cfg := configs[0]
		cfg.PodUID = uid
		cfg.Runtime = nodeCloneForTest(cfg.Runtime, member.ID, member.PeerURL[len("quic://"):], uid)
		cfg.Runtime.Learner = &member
		cfg.Runtime.DataDir = filepath.Join(t.TempDir(), "voter")
		prepareManagedEnrollment(t, ctx, &cfg, *handoff, binding)
		cfg.GuardedScalePrepared, cfg.Prepared = cfg.Prepared, nil
		h, err := f.open(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.closeHost(h) })
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		awaitPublicInternalReady(t, ctx, h)
		pods[next]["status"].(map[string]any)["containerStatuses"] = []any{map[string]any{
			"name": "app", "restartCount": 0, "state": map[string]any{"running": map[string]any{}},
		}}
		cfg.GuardedScalePrepared = nil
		return cfg, h
	}
	cfg, d := replace(hosts[0], 1, 2, 3)
	replace(hosts[0], 2, 3, 4)
	before, err := d.node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
	if err != nil || before.LocalWALIdentity == "" || before.Current.ConfigID != 5 {
		t.Fatalf("old voter did not observe latest configuration: %+v %v", before, err)
	}
	if err := f.closeHost(d); err != nil {
		t.Fatal(err)
	}
	restart := func(configID uint) *Host {
		t.Helper()
		h, err := f.open(ctx, cfg)
		if err != nil {
			t.Fatalf("retained voter restart at config %d: %v", configID, err)
		}
		t.Cleanup(func() { _ = f.closeHost(h) })
		awaitPublicInternalReady(t, ctx, h)
		after, err := h.node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
		if err != nil || after.LocalWALIdentity != before.LocalWALIdentity || after.Current.ConfigID != configID ||
			after.Current.MemberSet()[cfg.Runtime.NodeID].WALIdentity != before.LocalWALIdentity {
			t.Fatalf("restart changed WAL or configuration: %+v %v", after, err)
		}
		return h
	}
	restarted := restart(5)
	replace(restarted, 0, 4, 5)
	if err := f.closeHost(restarted); err != nil {
		t.Fatal(err)
	}
	reject := func(bad Config, want string) {
		t.Helper()
		host, err := f.open(ctx, bad)
		if host != nil {
			_ = f.closeHost(host)
		}
		if host != nil || err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("expected rejection containing %q, got %v", want, err)
		}
	}
	empty := cfg
	empty.Runtime.DataDir = filepath.Join(t.TempDir(), "missing-adoption")
	reject(empty, "prepared adoption is missing or invalid")
	changed := cfg
	changed.RepairOrigin = append(append([]byte(nil), cfg.RepairOrigin...), ' ')
	reject(changed, "prepared repair origin does not match durable adoption")
	pods[3]["metadata"].(map[string]any)["uid"] = "unrelated"
	reject(cfg, "verify current repair Pod owner chain")
	pods[3]["metadata"].(map[string]any)["uid"] = cfg.PodUID
	restarted = restart(7)
	if _, err := restarted.Execute(ctx, ExecuteRequest{RequestID: "after", SQL: "INSERT INTO rollout VALUES (1)"}); err != nil {
		t.Fatal(err)
	}
}
