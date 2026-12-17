package operator

import (
	"context"
	"encoding/json"
	"net"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func guardRosterPod(uid, ip string) object {
	return object{
		"metadata": object{"uid": uid},
		"spec":     object{"containers": []any{object{"name": "app"}}},
		"status": object{
			"phase":             "Running",
			"podIP":             ip,
			"containerStatuses": []any{object{"name": "app", "state": object{"running": object{}}}},
		},
	}
}

func TestGuardVoterCheckRequiresOneCertifiedMembership(t *testing.T) {
	bootstrap := V1Alpha2BootstrapPlan{
		ClusterID: "cluster", Durability: types.ObjectStoreDurabilityBeforeAck,
		Members: []V1Alpha2BootstrapMember{
			{PodUID: "old-a", Member: quepaxa.Member{ID: "old-a", PeerURL: "quic://127.0.0.10:9090"}},
			{PodUID: "old-b", Member: quepaxa.Member{ID: "old-b", PeerURL: "quic://127.0.0.11:9090"}},
			{PodUID: "old-c", Member: quepaxa.Member{ID: "old-c", PeerURL: "quic://127.0.0.12:9090"}},
		},
	}
	uids := []string{"current-a", "current-b", "current-c", "current-d"}
	ipByUID := map[string]string{"current-a": "10.0.0.20", "current-b": "10.0.0.21", "current-c": "10.0.0.22", "current-d": "10.0.0.23"}
	var pods []object
	var expected []network.VoterRecoveryMember
	var voterIDs []types.NodeID
	for _, uid := range uids {
		pods = append(pods, guardRosterPod(uid, ipByUID[uid]))
		id, err := types.ManagedNodeID(uid)
		if err != nil {
			t.Fatal(err)
		}
		voterIDs = append(voterIDs, types.NodeID(id))
		expected = append(expected, network.VoterRecoveryMember{NodeID: string(id), PeerURL: "quic://" + net.JoinHostPort(ipByUID[uid], strconv.Itoa(9090))})
	}
	slices.SortFunc(expected, func(a, b network.VoterRecoveryMember) int {
		if a.NodeID < b.NodeID {
			return -1
		}
		if a.NodeID > b.NodeID {
			return 1
		}
		return 0
	})
	target := V1Alpha2BeforeAckTarget{Bootstrap: bootstrap, VoterIDs: voterIDs, StorageRoot: "root"}
	for _, pod := range pods {
		if !guardProbeRunning(pod) {
			t.Fatal("test pod is not running")
		}
	}
	probe := func(_ context.Context, _ object, _ types.ClusterID, nodeID quepaxa.NodeID, _ string) (network.VoterRecoveryStatus, bool) {
		return network.VoterRecoveryStatus{NodeID: string(nodeID), ClusterID: "cluster", Durability: "before-ack", Ready: true, Quorum: true, AppliedTip: 9, CertifiedTip: 9, ConfigID: 7, Members: slices.Clone(expected)}, true
	}
	if err := checkGuardVoters(t.Context(), pods, target, "token", 9, probe); err != nil {
		t.Fatalf("matching current membership rejected: %v", err)
	}
	badConfig := func(ctx context.Context, pod object, cluster types.ClusterID, id quepaxa.NodeID, token string) (network.VoterRecoveryStatus, bool) {
		status, ok := probe(ctx, pod, cluster, id, token)
		if str(nested(pod, "metadata", "uid")) == "current-a" {
			status.ConfigID++
		}
		return status, ok
	}
	if err := checkGuardVoters(t.Context(), pods, target, "token", 9, badConfig); err == nil {
		t.Fatal("mixed configured membership was accepted")
	}
	unknown := func(ctx context.Context, pod object, cluster types.ClusterID, id quepaxa.NodeID, token string) (network.VoterRecoveryStatus, bool) {
		status, ok := probe(ctx, pod, cluster, id, token)
		status.Members = append(status.Members[:len(status.Members)-1], network.VoterRecoveryMember{NodeID: "unexpected", PeerURL: "quic://127.0.0.99:9090"})
		slices.SortFunc(status.Members, func(a, b network.VoterRecoveryMember) int { return stringsCompare(a.NodeID, b.NodeID) })
		return status, ok
	}
	if err := checkGuardVoters(t.Context(), pods, target, "token", 9, unknown); err == nil {
		t.Fatal("unexpected member identity was accepted")
	}
}

func stringsCompare(a, b string) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func TestGuardReplicaPendingPausesRecoveryOnlyForActiveScale(t *testing.T) {
	applied := int32(3)
	ids := []string{"node-a", "node-b", "node-c"}
	object := replicaStatusWithVoterIDs(t, 4, nil, &applied, ids)
	snapshot, err := (&V1Alpha2StatusStore{}).snapshot(phase2Ref, object)
	if err != nil {
		t.Fatal(err)
	}
	target := int32(4)
	spec := V1Alpha2ClusterSpec{Replicas: &target}
	if pending, err := guardReplicaPending(snapshot, spec, false, true); err != nil || !pending {
		t.Fatalf("pending desired count did not pause guard recovery: pending=%t err=%v", pending, err)
	}
	if pending, err := guardReplicaPending(snapshot, spec, true, true); err != nil || pending {
		t.Fatalf("active recovery was blocked by an unapproved desired count: pending=%t err=%v", pending, err)
	}
	if _, err := guardReplicaPending(snapshot, spec, false, false); err == nil {
		t.Fatal("replica change without reconfiguration did not fail closed")
	}
	current := int32(3)
	spec.Replicas = &current
	if pending, err := guardReplicaPending(snapshot, spec, false, true); err != nil || pending {
		t.Fatalf("converged roster paused guard recovery: pending=%t err=%v", pending, err)
	}
	step := V1Alpha2ReplicaStep{Generation: 2, DeploymentUID: "deployment", DeploymentResourceVersion: "91", ConfigID: 4, From: 3, To: 4, ExpiresAt: time.Now().Add(time.Minute)}
	object = replicaStatusWithVoterIDs(t, 4, &step, nil, ids)
	snapshot, err = (&V1Alpha2StatusStore{}).snapshot(phase2Ref, object)
	if err != nil {
		t.Fatal(err)
	}
	if pending, err := guardReplicaPending(snapshot, spec, true, true); err != nil || !pending {
		t.Fatalf("active replica step was not isolated from guard recovery: pending=%t err=%v", pending, err)
	}
}

func TestGuardScaleRepairAuthorizationRequiresCurrentMemberOrStep(t *testing.T) {
	a := V1Alpha2AdmissionSnapshot{status: V1Alpha2StatusSnapshot{appliedVoterIDs: []types.NodeID{"node-a", "node-b", "node-c"}}}
	plan := V1Alpha2RepairPlan{Sequence: V1Alpha2RepairAdd, Replacement: V1Alpha2RepairMember{NodeID: "node-b"}, FinalVoterIDs: []types.NodeID{"node-a", "node-b", "node-c"}}
	if ok, err := GuardScaleRepairAuthorized(a, plan, "node-b"); err != nil || !ok {
		t.Fatalf("current guarded member restart denied: ok=%t err=%v", ok, err)
	}
	for name, bad := range map[string]V1Alpha2RepairPlan{
		"ordinary-replacement":   func() V1Alpha2RepairPlan { p := plan; p.Sequence = V1Alpha2RepairAddThenRemove; return p }(),
		"mismatched-replacement": func() V1Alpha2RepairPlan { p := plan; p.Replacement.NodeID = "node-c"; return p }(),
		"mismatched-pod":         func() V1Alpha2RepairPlan { p := plan; p.Replacement.PodUID = "other-pod"; return p }(),
		"not-in-final": func() V1Alpha2RepairPlan {
			p := plan
			p.FinalVoterIDs = []types.NodeID{"node-a", "node-c", "node-d"}
			return p
		}(),
	} {
		if ok, err := GuardScaleRepairAuthorized(a, bad, "node-b"); err != nil || ok {
			t.Fatalf("current-member invalid repair origin accepted (%s): ok=%t err=%v", name, ok, err)
		}
	}
	empty := V1Alpha2AdmissionSnapshot{status: V1Alpha2StatusSnapshot{object: map[string]json.RawMessage{
		"spec": mustManagedJSON(map[string]any{"logicalID": "logical", "replicas": 3}), "status": mustManagedJSON(map[string]any{}),
	}}}
	if ok, err := GuardScaleRepairAuthorized(empty, V1Alpha2RepairPlan{}, "node-new"); ok {
		t.Fatalf("unapproved guarded repair accepted: ok=%t err=%v", ok, err)
	}
}

func TestGuardScaleRepairAuthorizationMatchesExactUpscaleStep(t *testing.T) {
	plan := V1Alpha2RepairPlan{
		Sequence: V1Alpha2RepairAdd, OperationID: "enroll", Generation: 2, DeploymentUID: "deployment", StorageID: "storage",
		ExpectedConfigID: 4, OldNodeID: "node-a", Replacement: V1Alpha2RepairMember{NodeID: "node-d", PodUID: "pod-d", PodName: "pod-d", PeerURL: "quic://10.0.0.4:9090"},
		FinalVoterIDs: []types.NodeID{"node-a", "node-b", "node-c", "node-d"},
	}
	step := V1Alpha2ReplicaStep{Generation: 2, DeploymentUID: "deployment", ConfigID: 4, From: 3, To: 4}
	closed := V1Alpha2RepairRecord{Plan: plan, State: "Closed"}
	if !guardScaleRepairAuthorizedState([]types.NodeID{"node-a", "node-b", "node-c"}, step, true, closed, true, plan, "node-d") {
		t.Fatal("exact active guarded upscale enrollment rejected")
	}
	completed := closed
	completed.State = "Completed"
	completed.Completion = &V1Alpha2RepairCompletion{Kind: "Terminal", ConfigID: 5, FinalVoterIDs: plan.FinalVoterIDs}
	if !guardScaleRepairAuthorizedState([]types.NodeID{"node-a", "node-b", "node-c"}, step, true, completed, true, plan, "node-d") {
		t.Fatal("restart of a certified completed enrollment rejected")
	}
	for name, allowed := range map[string]bool{
		"not-active": guardScaleRepairAuthorizedState([]types.NodeID{"node-a", "node-b", "node-c"}, step, false, closed, true, plan, "node-d"),
		"down-step": func() bool {
			bad := step
			bad.From, bad.To = 4, 3
			return guardScaleRepairAuthorizedState([]types.NodeID{"node-a", "node-b", "node-c"}, bad, true, closed, true, plan, "node-d")
		}(),
		"aborted": func() bool {
			bad := closed
			bad.State = "Aborted"
			return guardScaleRepairAuthorizedState([]types.NodeID{"node-a", "node-b", "node-c"}, step, true, bad, true, plan, "node-d")
		}(),
		"mismatched-plan": func() bool {
			bad := plan
			bad.OperationID = "other"
			return guardScaleRepairAuthorizedState([]types.NodeID{"node-a", "node-b", "node-c"}, step, true, closed, true, bad, "node-d")
		}(),
	} {
		if allowed {
			t.Fatalf("unapproved guarded repair path accepted: %s", name)
		}
	}
	memberPlan := plan
	memberPlan.Replacement = V1Alpha2RepairMember{NodeID: "node-c"}
	if !guardScaleRepairAuthorizedState([]types.NodeID{"node-a", "node-b", "node-c"}, step, false, V1Alpha2RepairRecord{}, false, memberPlan, "node-c") {
		t.Fatal("restart of an applied current member was rejected")
	}
	if guardScaleRepairAuthorizedState([]types.NodeID{"node-a", "node-b", "node-c"}, step, false, V1Alpha2RepairRecord{}, false, plan, "node-c") {
		t.Fatal("mismatched replacement plan was accepted for applied current member")
	}
}
