package managedsql

import (
	"fmt"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/node"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestReplicaLeaveDiagnosticsPreserveOriginalError(t *testing.T) {
	previous := log.Writer()
	defer log.SetOutput(previous)
	for _, tc := range []struct{ prefix, stage string }{
		{"managed membership excluded-old read-index config=7", "leave_excluded_read_index"},
		{"membership begin config=7", "leave_begin"},
		{"membership finish config=7", "leave_finish"},
		{"membership terminal completion:", "leave_terminal_completion"},
		{"managed REMOVE terminal completion:", "leave_terminal_completion"},
		{"unclassified membership begin config=7", "leave_mutation"},
	} {
		var out repairDiagnosticCapture
		log.SetOutput(&out)
		err := fmt.Errorf("%s private-voter: %w", tc.prefix, quepaxa.ErrQuorumUnavailable)
		if replicaLeaveFailure(err) != err {
			t.Fatal("diagnostics replaced the original error")
		}
		line := out.String()
		if !strings.Contains(line, "stage="+tc.stage+" cause=quorum_unavailable") || strings.Contains(line, "private-voter") {
			t.Fatalf("invalid diagnostic for %s", tc.stage)
		}
	}
}

func TestClosedLeaveDeploymentWaitSurfacesExpiry(t *testing.T) {
	now := time.Date(2026, 12, 20, 15, 30, 0, 0, time.UTC)
	obs := operator.V1Alpha2ReplicaObservation{DesiredReplicas: 5, ObservedReplicas: 5, UpdatedReplicas: 5}

	activeStep := operator.V1Alpha2ReplicaStep{From: 5, To: 4, ConfigID: 5, ExpiresAt: now.Add(time.Minute)}
	if stage, err := closedLeaveDeploymentWait(activeStep, obs, now); stage != "waiting-deployment" || err != nil {
		t.Fatalf("unexpired wait = (%q, %v), want (waiting-deployment, nil)", stage, err)
	}

	expiredStep := operator.V1Alpha2ReplicaStep{From: 5, To: 4, ConfigID: 5, ExpiresAt: now.Add(-time.Minute)}
	stage, err := closedLeaveDeploymentWait(expiredStep, obs, now)
	if stage != "waiting-deployment-expired" || err == nil || !strings.Contains(err.Error(), "past replicaStep expiresAt=") {
		t.Fatalf("expired wait = (%q, %v), want (waiting-deployment-expired, expiry error)", stage, err)
	}
}

func TestFrozenReplicaLeaveRequiresExactRetainedTarget(t *testing.T) {
	fresh := func() (node.ManagedRepairSnapshot, operator.V1Alpha2RepairRecord) {
		members := []quepaxa.Member{replicaTestMember("a"), replicaTestMember("b"), replicaTestMember("c"), replicaTestMember("d")}
		members[3].WALIdentity = "old-wal"
		return node.ManagedRepairSnapshot{Current: quepaxa.Cluster{ConfigID: 8, Members: members}, Pending: quepaxa.Cluster{ConfigID: 9, Members: append([]quepaxa.Member(nil), members[:3]...)}, PendingOK: true, AbortSlot: 7}, operator.V1Alpha2RepairRecord{State: "Closed", Plan: operator.V1Alpha2RepairPlan{Sequence: operator.V1Alpha2RepairLeave, ExpectedConfigID: 8, ExpectedAbortSlot: 7, OldNodeID: "d", OldWALIdentity: "old-wal", FinalVoterIDs: []types.NodeID{"a", "b", "c"}}}
	}
	snapshot, record := fresh()
	if !frozenReplicaLeaveMatches(snapshot, record) {
		t.Fatal("exact frozen REMOVE was rejected")
	}
	for _, test := range []struct {
		name string
		edit func(*node.ManagedRepairSnapshot, *operator.V1Alpha2RepairRecord)
	}{
		{"not-frozen", func(s *node.ManagedRepairSnapshot, _ *operator.V1Alpha2RepairRecord) { s.PendingOK = false }},
		{"missing-pending-evidence", func(s *node.ManagedRepairSnapshot, _ *operator.V1Alpha2RepairRecord) { s.Pending = quepaxa.Cluster{} }},
		{"not-closed", func(_ *node.ManagedRepairSnapshot, r *operator.V1Alpha2RepairRecord) { r.State = "Completed" }},
		{"different-sequence", func(_ *node.ManagedRepairSnapshot, r *operator.V1Alpha2RepairRecord) {
			r.Plan.Sequence = operator.V1Alpha2RepairAdd
		}},
		{"source-config", func(s *node.ManagedRepairSnapshot, _ *operator.V1Alpha2RepairRecord) { s.Current.ConfigID++ }},
		{"abort-round", func(s *node.ManagedRepairSnapshot, _ *operator.V1Alpha2RepairRecord) { s.AbortSlot++ }},
		{"wrong-victim", func(_ *node.ManagedRepairSnapshot, r *operator.V1Alpha2RepairRecord) { r.Plan.OldNodeID = "c" }},
		{"old-wal", func(_ *node.ManagedRepairSnapshot, r *operator.V1Alpha2RepairRecord) { r.Plan.OldWALIdentity = "other" }},
		{"final-ids", func(_ *node.ManagedRepairSnapshot, r *operator.V1Alpha2RepairRecord) {
			r.Plan.FinalVoterIDs[0] = "other"
		}},
		{"pending-config", func(s *node.ManagedRepairSnapshot, _ *operator.V1Alpha2RepairRecord) { s.Pending.ConfigID++ }},
		{"pending-key", func(s *node.ManagedRepairSnapshot, _ *operator.V1Alpha2RepairRecord) {
			s.Pending.Members[0].PublicKey[0]++
		}},
		{"pending-endpoint", func(s *node.ManagedRepairSnapshot, _ *operator.V1Alpha2RepairRecord) {
			s.Pending.Members[0].PeerURL = "other"
		}},
		{"pending-wal", func(s *node.ManagedRepairSnapshot, _ *operator.V1Alpha2RepairRecord) {
			s.Pending.Members[0].WALIdentity = "other"
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			snapshot, record := fresh()
			test.edit(&snapshot, &record)
			if frozenReplicaLeaveMatches(snapshot, record) {
				t.Fatal("different or unowned freeze was accepted")
			}
		})
	}
}

func TestFrozenReplicaLeaveRequiresStepBinding(t *testing.T) {
	step := operator.V1Alpha2ReplicaStep{Generation: 2, DeploymentUID: "deployment", ConfigID: 8, From: 4, To: 3}
	plan := operator.V1Alpha2RepairPlan{Generation: 2, DeploymentUID: "deployment", ExpectedConfigID: 8, Sequence: operator.V1Alpha2RepairLeave, FinalVoterIDs: []types.NodeID{"a", "b", "c"}}
	if !replicaStepPlanMatches(step, plan) {
		t.Fatal("exact leave step rejected")
	}
	for _, change := range []func(*operator.V1Alpha2RepairPlan){
		func(p *operator.V1Alpha2RepairPlan) { p.Generation++ },
		func(p *operator.V1Alpha2RepairPlan) { p.DeploymentUID = "other" },
		func(p *operator.V1Alpha2RepairPlan) { p.ExpectedConfigID++ },
		func(p *operator.V1Alpha2RepairPlan) { p.Sequence = operator.V1Alpha2RepairAdd },
	} {
		other := plan
		change(&other)
		if replicaStepPlanMatches(step, other) {
			t.Fatal("unrelated leave plan accepted")
		}
	}
}

func replicaTestMember(id quepaxa.NodeID) quepaxa.Member {
	return quepaxa.Member{ID: id, PublicKey: quepaxa.PublicKey{byte(id[0])}, PeerURL: "quic://127.0.0.1:" + string(id)}
}

func replicaTestPod(member quepaxa.Member, candidate bool) operator.V1Alpha2ManagedPodObservation {
	return operator.V1Alpha2ManagedPodObservation{
		Member:    operator.V1Alpha2RepairPodRequest{PodName: "pod-" + string(member.ID), PodUID: string(member.ID), NodeID: member.ID, PublicKey: member.PublicKey, PeerURL: member.PeerURL},
		Candidate: candidate,
	}
}

func TestReplicaPodRosterMatchesExactCertifiedIdentity(t *testing.T) {
	cluster := quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{replicaTestMember("a"), replicaTestMember("b"), replicaTestMember("c")}}
	pods := []operator.V1Alpha2ManagedPodObservation{replicaTestPod(cluster.Members[2], false), replicaTestPod(cluster.Members[0], false), replicaTestPod(cluster.Members[1], false)}
	if err := replicaFullPods(cluster, pods); err != nil {
		t.Fatal(err)
	}

	changed := append([]operator.V1Alpha2ManagedPodObservation(nil), pods...)
	changed[0].Member.PublicKey = quepaxa.PublicKey{9}
	if err := replicaFullPods(cluster, changed); err == nil {
		t.Fatal("changed Pod public key was accepted")
	}
	notRunning := append([]operator.V1Alpha2ManagedPodObservation(nil), pods...)
	notRunning[0].Candidate = true
	if err := replicaFullPods(cluster, notRunning); err == nil {
		t.Fatal("not-yet-running current Pod was accepted as healthy")
	}
}

func TestReplicaUpAndDownSelectActualSinglePod(t *testing.T) {
	cluster := quepaxa.Cluster{ConfigID: 4, Members: []quepaxa.Member{replicaTestMember("a"), replicaTestMember("b"), replicaTestMember("c"), replicaTestMember("d")}}
	current := []operator.V1Alpha2ManagedPodObservation{
		replicaTestPod(cluster.Members[0], false), replicaTestPod(cluster.Members[1], false), replicaTestPod(cluster.Members[2], false), replicaTestPod(cluster.Members[3], false),
	}
	newMember := replicaTestMember("e")
	up, err := replicaUpReplacement(cluster, append(append([]operator.V1Alpha2ManagedPodObservation(nil), current...), replicaTestPod(newMember, true)))
	if err != nil || up.NodeID != newMember.ID {
		t.Fatalf("actual new Pod was not selected: %+v %v", up, err)
	}
	if _, err := replicaUpReplacement(cluster, append(current, replicaTestPod(newMember, false), replicaTestPod(replicaTestMember("f"), true))); err == nil {
		t.Fatal("ambiguous up-step Pod set was accepted")
	}

	downPods := []operator.V1Alpha2ManagedPodObservation{current[3], current[0], current[2]}
	missing, _, err := replicaDownRemoval(cluster, downPods)
	if err != nil || missing.ID != cluster.Members[1].ID {
		t.Fatalf("actual removed voter was not derived: %+v %v", missing, err)
	}
	if _, _, err := replicaDownRemoval(cluster, downPods[:2]); err == nil {
		t.Fatal("multi-voter disappearance was accepted as a down step")
	}
}

func TestStatefulReplicaStepOnlyChangesHighestOrdinal(t *testing.T) {
	cluster := quepaxa.Cluster{ConfigID: 4, Members: []quepaxa.Member{replicaTestMember("d"), replicaTestMember("b"), replicaTestMember("a"), replicaTestMember("c")}}
	var pods []operator.V1Alpha2ManagedPodObservation
	for i, member := range cluster.Members {
		pod := replicaTestPod(member, false)
		pod.StatefulSetName = "example-2"
		pod.Member.PodName = fmt.Sprintf("example-2-%d", i)
		pods = append(pods, pod)
	}
	if err := replicaFullPods(cluster, pods); err != nil {
		t.Fatal(err)
	}
	missing, _, err := replicaDownRemoval(cluster, []operator.V1Alpha2ManagedPodObservation{pods[2], pods[0], pods[1]})
	if err != nil || missing.ID != cluster.Members[3].ID {
		t.Fatalf("highest ordinal removal: %v, %v", missing, err)
	}
	if _, _, err := replicaDownRemoval(cluster, pods[1:]); err == nil {
		t.Fatal("missing lower ordinal accepted as a downscale")
	}
	joining := replicaTestPod(replicaTestMember("e"), true)
	joining.StatefulSetName, joining.Member.PodName = "example-2", "example-2-4"
	pods = append(pods, joining)
	if member, err := replicaUpReplacement(cluster, pods); err != nil || member != joining.Member {
		t.Fatalf("highest ordinal addition: %v, %v", member, err)
	}
	pods[4].Member.PodName, pods[1].Member.PodName = pods[1].Member.PodName, pods[4].Member.PodName
	if _, err := replicaUpReplacement(cluster, pods); err == nil {
		t.Fatal("lower ordinal replacement accepted as a scale-up")
	}
}

func TestReplicaDeploymentStableRequiresObservedUpdatedReadyCounts(t *testing.T) {
	stable := operator.V1Alpha2ReplicaObservation{DesiredReplicas: 4, ObservedReplicas: 4, UpdatedReplicas: 4, ReadyReplicas: 4, DeploymentGeneration: 7, ObservedDeploymentGeneration: 7}
	if !replicaDeploymentStable(stable, 4) {
		t.Fatal("stable Deployment status was rejected")
	}
	for _, change := range []func(*operator.V1Alpha2ReplicaObservation){
		func(o *operator.V1Alpha2ReplicaObservation) { o.ObservedDeploymentGeneration-- },
		func(o *operator.V1Alpha2ReplicaObservation) { o.ObservedReplicas-- },
		func(o *operator.V1Alpha2ReplicaObservation) { o.UpdatedReplicas-- },
		func(o *operator.V1Alpha2ReplicaObservation) { o.ReadyReplicas-- },
	} {
		candidate := stable
		change(&candidate)
		if replicaDeploymentStable(candidate, 4) {
			t.Fatalf("unstable Deployment status was accepted: %+v", candidate)
		}
	}
}

func TestReplicaChallengeUsesCurrentDeploymentRevisionAndBoundsDeadline(t *testing.T) {
	now := time.Now()
	step := operator.V1Alpha2ReplicaStep{Generation: 2, DeploymentUID: "deployment", DeploymentResourceVersion: "old", ConfigID: 7, From: 5, To: 4}
	observation := operator.V1Alpha2ReplicaObservation{DesiredReplicas: 5, ObservedReplicas: 5, UpdatedReplicas: 5, ReadyReplicas: 5, DeploymentGeneration: 3, ObservedDeploymentGeneration: 3, DeploymentResourceVersion: "current"}
	check := operator.V1Alpha2ReplicaCheck{ID: "check", DeploymentResourceVersion: "current", ExpiresAt: now.Add(2 * time.Second)}
	if err := validateReplicaChallenge(check, observation, step.From, now); err != nil {
		t.Fatalf("fresh challenge was rejected because the durable step RV was old: %v", err)
	}
	if deadline := replicaProofDeadline(check, now); !deadline.Equal(check.ExpiresAt) {
		t.Fatalf("proof deadline %s exceeded challenge %s", deadline, check.ExpiresAt)
	}
	changed := observation
	changed.DeploymentResourceVersion = "different"
	if err := validateReplicaChallenge(check, changed, step.From, now); err == nil {
		t.Fatal("challenge for another Deployment revision was accepted")
	}
	expired := check
	expired.ExpiresAt = now
	if err := validateReplicaChallenge(expired, observation, step.From, now); err == nil {
		t.Fatal("expired challenge was accepted")
	}
	proven := step
	proven.CheckID = check.ID
	proven.DeploymentResourceVersion = check.DeploymentResourceVersion
	if sameReplicaStep(step, proven) {
		t.Fatal("proof-bearing step was treated as unproven")
	}
}
