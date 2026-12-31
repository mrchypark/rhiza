//go:build rhiza_local_testhooks

package managedsql

import (
	"context"
	"fmt"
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
	testGuardedRetainedVoter(t, 3, "")
}

func TestGuardedRetainedVoterAfterReplacementAndLeave(t *testing.T) {
	testGuardedRetainedVoter(t, 4, "")
}

func TestGuardedRetainedVoterDuringLaterRepair(t *testing.T) {
	for _, state := range []string{"Closed", "Aborted"} {
		t.Run(state, func(t *testing.T) { testGuardedRetainedVoter(t, 3, state) })
	}
}

func testGuardedRetainedVoter(t *testing.T, count int, state string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	configs, f := sqlClusterForProtocolVoters(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, count, true)
	for i := range configs {
		configs[i].ExperimentalGenerationGuard = true
		configs[i].GuardServiceName = "guard-service"
	}
	store, ref := configs[0].Store, configs[0].Ref
	members := append([]quepaxa.Member(nil), configs[0].Runtime.Members...)
	for i := count; i < count+3; i++ {
		uid := fmt.Sprintf("pod-%d", i)
		id := mustManagedIDForTest(t, uid)
		members = append(members, quepaxa.Member{ID: id, PeerURL: "quic://" + f.reservePeer(t, id),
			PublicKey: quepaxa.PublicKey(network.PeerPublicKey(configs[0].Runtime.ClusterID, id, uid))})
	}
	pods := replicaObservedPods(make([]Config, len(members)), members)
	for _, pod := range pods[count:] {
		pod["status"].(map[string]any)["containerStatuses"] = []any{map[string]any{
			"name": "app", "restartCount": 0, "state": map[string]any{"waiting": map[string]any{"reason": "ContainerCreating"}},
		}}
	}
	installReplicaObservation(t, store, ref, pods, count)
	installGuardServiceTransport(t, store, ref, nil)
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
		present := []types.NodeID{writer.cfg.Runtime.NodeID, members[survivor].ID, member.ID}
		if count == 4 {
			present = append(present, members[3].ID)
		}
		plan, err := writer.PlanVoterReplacement(ctx, replacement, present)
		if err != nil || plan == nil || plan.Sequence != operator.V1Alpha2RepairAddThenRemove {
			t.Fatalf("plan %s: %+v %v", uid, plan, err)
		}
		// Hold admission at the exact prepared cut, before the ADD is proposed.
		live, err := writer.live(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := writer.validateRepairStartState(ctx, *plan); err != nil {
			t.Fatal(err)
		}
		if _, result, err := operator.BeginV1Alpha2Repair(ctx, store, live, live.Authority(), *plan); err != nil || result != operator.V1Alpha2CASApplied {
			t.Fatalf("close repair %s: %v %v", uid, result, err)
		}
		handoff, err := writer.CaptureRepairHandoff(ctx, plan.OperationID)
		if err != nil {
			t.Fatal(err)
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
		prepareManagedEnrollment(t, ctx, &cfg, handoff, binding)
		cfg.GuardedScalePrepared, cfg.Prepared = cfg.Prepared, nil
		h, err := f.open(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.closeHost(h) })
		if err := h.Ready(ctx); err == nil {
			t.Fatal("learner was ready before consensus promotion")
		}
		if err := writer.Ready(ctx); err != nil {
			t.Fatalf("existing writer became unavailable during enrollment: %v", err)
		}
		if err := writer.ReplaceVoter(ctx, *plan); err != nil {
			t.Fatal(err)
		}
		awaitPublicInternalReady(t, ctx, h)
		pods[next]["status"].(map[string]any)["containerStatuses"] = []any{map[string]any{
			"name": "app", "restartCount": 0, "state": map[string]any{"running": map[string]any{}},
		}}
		cfg.GuardedScalePrepared = nil
		return cfg, h
	}
	cfg, d := replace(hosts[0], 1, 2, count)
	if state != "" {
		writer := hosts[0]
		if err := f.closeHost(hosts[2]); err != nil {
			t.Fatal(err)
		}
		member := members[4]
		candidate := operator.V1Alpha2RepairPodRequest{PodName: "pod-4", PodUID: "pod-4",
			NodeID: member.ID, PublicKey: member.PublicKey, PeerURL: member.PeerURL}
		plan, err := writer.PlanVoterReplacement(ctx, candidate, []types.NodeID{members[0].ID, members[3].ID, member.ID})
		if err != nil || plan == nil {
			t.Fatalf("plan subsequent replacement: %+v %v", plan, err)
		}
		if err := writer.validateRepairStartState(ctx, *plan); err != nil {
			t.Fatal(err)
		}
		live, err := writer.live(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, result, err := operator.BeginV1Alpha2Repair(ctx, store, live, live.Authority(), *plan); err != nil || result != operator.V1Alpha2CASApplied {
			t.Fatalf("close subsequent replacement: %v %v", result, err)
		}
		if state == "Aborted" {
			if _, err := writer.CaptureRepairHandoff(ctx, plan.OperationID); err != nil {
				t.Fatal(err)
			}
			pods[4]["metadata"].(map[string]any)["uid"] = "candidate-gone"
			if err := writer.ReplaceVoter(ctx, *plan); err != nil {
				t.Fatal(err)
			}
		}
		live, err = writer.live(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if r, ok := live.Repair(); !ok || r.State != state {
			t.Fatalf("expected later repair %s, got %s", state, r.State)
		}
		before, err := d.node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
		if err != nil || before.Current.ConfigID != 3 || before.LocalWALIdentity == "" {
			t.Fatalf("retained voter before restart: %+v %v", before, err)
		}
		if err := f.closeHost(d); err != nil {
			t.Fatal(err)
		}
		h, err := f.open(ctx, cfg)
		if err != nil {
			t.Fatalf("retained voter restart during %s: %v", state, err)
		}
		t.Cleanup(func() { _ = f.closeHost(h) })
		after, err := h.node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
		if err != nil || after.LocalWALIdentity != before.LocalWALIdentity || !sameReplicaSnapshot(before, after) {
			t.Fatalf("restart changed WAL or roster: %+v %v", after, err)
		}
		if state == "Closed" {
			if err := h.Ready(ctx); err == nil {
				t.Fatal("closed repair allowed new application admission")
			}
			if _, err := writer.CaptureRepairHandoff(ctx, plan.OperationID); err != nil {
				t.Fatalf("restarted voter failed to participate in quorum: %v", err)
			}
		} else {
			awaitPublicInternalReady(t, ctx, h)
		}
		return
	}
	if count == 4 {
		setManagedReplicas(t, f, 3)
		approveManagedStep(t, ctx, cfg, 4, 3, 3)
		live, err := hosts[0].live(ctx)
		if err != nil {
			t.Fatal(err)
		}
		record, err := hosts[0].beginLeave(ctx, live, LeaveVoterRequest{NodeID: members[3].ID}, 3)
		if err != nil {
			t.Fatal(err)
		}
		if err := hosts[0].resumeLeave(ctx, record); err != nil {
			t.Fatal(err)
		}
		live, err = hosts[0].live(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, result, err := operator.CommitV1Alpha2ReplicaStep(ctx, store, live, live.Authority(), nil); err != nil || result != operator.V1Alpha2CASApplied {
			t.Fatalf("clear down step: %v %v", result, err)
		}
	} else {
		replace(hosts[0], 2, 3, 4)
	}
	before, err := d.node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
	if err != nil || before.LocalWALIdentity == "" {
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
	if count == 4 {
		restart(4)
		return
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
