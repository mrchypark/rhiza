//go:build rhiza_local_testhooks

package managedsql

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func replicaObservedPods(configs []Config, members []quepaxa.Member) []map[string]any {
	pods := make([]map[string]any, 0, len(configs))
	for i := range configs {
		endpoint, _ := url.Parse(members[i].PeerURL)
		message, _ := json.Marshal(map[string]any{"version": 1, "publicKey": members[i].PublicKey})
		pods = append(pods, map[string]any{
			"apiVersion": "v1", "kind": "Pod",
			"metadata": map[string]any{"name": fmt.Sprintf("pod-%d", i), "namespace": "ns", "uid": fmt.Sprintf("pod-%d", i), "resourceVersion": "1", "ownerReferences": []any{map[string]any{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "rs", "uid": "rsuid", "controller": true}}},
			"status": map[string]any{
				"podIP":                 net.ParseIP(endpoint.Hostname()).String(),
				"initContainerStatuses": []any{map[string]any{"name": operator.V1Alpha2PrepareIdentityContainer, "state": map[string]any{"terminated": map[string]any{"exitCode": 0, "message": string(message)}}}},
				"containerStatuses":     []any{map[string]any{"restartCount": 0, "state": map[string]any{"running": map[string]any{}}}},
			},
		})
	}
	return pods
}

func installReplicaObservation(t *testing.T, store *operator.V1Alpha2StatusStore, ref operator.V1Alpha2ClusterRef, pods []map[string]any, replicas int) {
	t.Helper()
	installReplicaObservationWithReady(t, store, ref, pods, replicas, replicas)
}

func installReplicaObservationWithReady(t *testing.T, store *operator.V1Alpha2StatusStore, ref operator.V1Alpha2ClusterRef, pods []map[string]any, replicas, ready int) {
	t.Helper()
	kube := *store.Kube
	client := *kube.Client
	base := client.Transport
	depName, err := operator.V1Alpha2GenesisDeploymentName(ref.UID)
	if err != nil {
		t.Fatal(err)
	}
	labels := map[string]any{"rhiza.mrchypark.dev/cluster-uid": ref.UID, "rhiza.mrchypark.dev/generation": "0"}
	client.Transport = repairGateTransport(func(r *http.Request) (*http.Response, error) {
		switch {
		case strings.Contains(r.URL.Path, "/pods") && r.URL.Query().Get("labelSelector") != "":
			return repairGateJSON(map[string]any{"apiVersion": "v1", "kind": "PodList", "metadata": map[string]any{"resourceVersion": "1", "continue": ""}, "items": pods}), nil
		case strings.Contains(r.URL.Path, "/pods/"):
			name := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			for _, pod := range pods {
				if pod["metadata"].(map[string]any)["name"] == name {
					return repairGateJSON(pod), nil
				}
			}
			return &http.Response{StatusCode: http.StatusNotFound, Header: make(http.Header), Body: http.NoBody}, nil
		case strings.Contains(r.URL.Path, "/replicasets/"):
			return repairGateJSON(map[string]any{"apiVersion": "apps/v1", "kind": "ReplicaSet", "metadata": map[string]any{"name": "rs", "namespace": ref.Namespace, "uid": "rsuid", "resourceVersion": "1", "ownerReferences": []any{map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "name": depName, "uid": "deployment", "controller": true}}}}), nil
		case strings.Contains(r.URL.Path, "/deployments/") && strings.HasSuffix(r.URL.Path, "/scale"):
			return repairGateJSON(map[string]any{"apiVersion": "autoscaling/v1", "kind": "Scale", "metadata": map[string]any{"name": depName, "namespace": ref.Namespace, "uid": "deployment", "resourceVersion": "1"}, "spec": map[string]any{"replicas": replicas}, "status": map[string]any{"replicas": replicas}}), nil
		case strings.Contains(r.URL.Path, "/deployments/"):
			return repairGateJSON(map[string]any{
				"apiVersion": "apps/v1", "kind": "Deployment",
				"metadata": map[string]any{"name": depName, "namespace": ref.Namespace, "uid": "deployment", "resourceVersion": "1", "generation": 1, "labels": labels, "ownerReferences": []any{map[string]any{"apiVersion": operator.V1Alpha2APIVersion, "kind": "RhizaCluster", "name": ref.Name, "uid": ref.UID, "controller": true}}},
				"spec":     map[string]any{"replicas": replicas, "selector": map[string]any{"matchLabels": labels}, "template": map[string]any{"metadata": map[string]any{"labels": labels}}},
				"status":   map[string]any{"replicas": replicas, "readyReplicas": ready, "updatedReplicas": replicas, "observedGeneration": 1},
			}), nil
		default:
			return base.RoundTrip(r)
		}
	})
	kube.Client = &client
	store.Kube = &kube
}

func setManagedReplicas(t *testing.T, fixture *sqlStatusFixture, replicas int) {
	t.Helper()
	fixture.mu.Lock()
	defer fixture.mu.Unlock()
	var spec map[string]json.RawMessage
	if json.Unmarshal(fixture.obj["spec"], &spec) != nil {
		t.Fatal("invalid fixture spec")
	}
	spec["replicas"], _ = json.Marshal(replicas)
	fixture.obj["spec"], _ = json.Marshal(spec)
}

func TestManagedExternalDownStepGatesPublicLeaveAndOrdinaryReplacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	configs, fixture, hosts := managedLeaveFixture(t)
	setManagedReplicas(t, fixture, 3)
	a, err := operator.LoadV1Alpha2Admission(ctx, configs[0].Store, configs[0].Ref)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := hosts[0].node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
	if err != nil {
		t.Fatal(err)
	}
	step := &operator.V1Alpha2ReplicaStep{
		Generation: a.Authority().Generation, DeploymentUID: a.Authority().Binding.DeploymentUID,
		DeploymentResourceVersion: "host-test-rv", ConfigID: uint64(snapshot.Current.ConfigID),
		From: 4, To: 3, ExpiresAt: time.Now().Add(time.Minute),
	}
	if _, outcome, err := operator.CommitV1Alpha2ReplicaStep(ctx, configs[0].Store, a, a.Authority(), step); err != nil || outcome != operator.V1Alpha2CASApplied {
		t.Fatalf("commit down step: outcome=%s err=%v", outcome, err)
	}
	if err := hosts[0].LeaveVoter(ctx, LeaveVoterRequest{NodeID: configs[3].Runtime.NodeID}); err == nil || !strings.Contains(err.Error(), "fresh Host certification") {
		t.Fatalf("public leave accepted external mode: %v", err)
	}
	if _, err := hosts[0].PlanVoterReplacement(ctx, operator.V1Alpha2RepairPodRequest{}, nil); err == nil || !strings.Contains(err.Error(), "fenced") {
		t.Fatalf("ordinary replacement was not fenced during down step: %v", err)
	}
	after, err := operator.LoadV1Alpha2Admission(ctx, configs[0].Store, configs[0].Ref)
	if err != nil {
		t.Fatal(err)
	}
	current, present, err := after.ReplicaStep()
	if err != nil || !present || current.Generation != step.Generation || current.DeploymentUID != step.DeploymentUID || current.DeploymentResourceVersion != step.DeploymentResourceVersion || current.ConfigID != step.ConfigID || current.From != step.From || current.To != step.To || !current.ExpiresAt.Equal(step.ExpiresAt) {
		t.Fatalf("gate changed approved step: %+v present=%t err=%v", current, present, err)
	}
	proof := replicaLeaveProof{Step: current, Cluster: snapshot.Current, Missing: configs[3].Runtime.NodeID}
	for _, member := range snapshot.Current.Members {
		if member.ID != configs[3].Runtime.NodeID {
			proof.Survivors = append(proof.Survivors, member.ID)
		}
	}
	if err := validateReplicaLeaveProof(after, LeaveVoterRequest{NodeID: configs[3].Runtime.NodeID}, proof); err != nil {
		t.Fatalf("actual missing voter proof failed: %v", err)
	}
	proof.Missing = configs[2].Runtime.NodeID
	if err := validateReplicaLeaveProof(after, LeaveVoterRequest{NodeID: configs[2].Runtime.NodeID}, proof); err == nil {
		t.Fatal("predicted or changed victim proof was accepted")
	}
	if err := validateReplicaRepairEntry(after, operator.V1Alpha2RepairAdd); err == nil {
		t.Fatal("ADD was accepted during a down step")
	}
	if err := validateReplicaRepairEntry(after, operator.V1Alpha2RepairAddThenRemove); err == nil {
		t.Fatal("ordinary replacement was accepted during a down step")
	}
}

func TestManagedExternalNoStepHealthFailurePreservesOrdinaryRepair(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	configs, fixture, hosts := managedLeaveFixture(t)
	setManagedReplicas(t, fixture, 5)

	store := configs[0].Store
	kube := *store.Kube
	client := *kube.Client
	base := client.Transport
	pods := replicaObservedPods(configs[:3], configs[0].Runtime.Members)
	depName, _ := operator.V1Alpha2GenesisDeploymentName(configs[0].Ref.UID)
	client.Transport = repairGateTransport(func(r *http.Request) (*http.Response, error) {
		switch {
		case strings.Contains(r.URL.Path, "/pods") && r.URL.Query().Get("labelSelector") != "":
			return repairGateJSON(map[string]any{"apiVersion": "v1", "kind": "PodList", "metadata": map[string]any{"resourceVersion": "1", "continue": ""}, "items": pods}), nil
		case strings.Contains(r.URL.Path, "/pods/"):
			name := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			for _, pod := range pods {
				if pod["metadata"].(map[string]any)["name"] == name {
					return repairGateJSON(pod), nil
				}
			}
			return &http.Response{StatusCode: http.StatusNotFound, Header: make(http.Header), Body: http.NoBody}, nil
		case strings.Contains(r.URL.Path, "/replicasets/"):
			return repairGateJSON(map[string]any{"apiVersion": "apps/v1", "kind": "ReplicaSet", "metadata": map[string]any{"name": "rs", "namespace": "ns", "uid": "rsuid", "resourceVersion": "1", "ownerReferences": []any{map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "name": depName, "uid": "deployment", "controller": true}}}}), nil
		default:
			return base.RoundTrip(r)
		}
	})
	kube.Client = &client
	store.Kube = &kube

	stage, err := hosts[0].ReconcileExternalReplicas(ctx)
	if err != nil || stage != "ordinary-repair" {
		t.Fatalf("missing-voter scale preflight did not preserve ordinary repair: stage=%s err=%v", stage, err)
	}
}

func TestManagedExternalDownStepWithoutChallengeRefreshesOnlyBookkeeping(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	configs, fixture, hosts := managedLeaveFixture(t)
	setManagedReplicas(t, fixture, 3)
	a, err := operator.LoadV1Alpha2Admission(ctx, configs[0].Store, configs[0].Ref)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := hosts[0].node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
	if err != nil {
		t.Fatal(err)
	}
	step := &operator.V1Alpha2ReplicaStep{
		Generation: a.Authority().Generation, DeploymentUID: a.Authority().Binding.DeploymentUID,
		DeploymentResourceVersion: "old-rv", ConfigID: uint64(snapshot.Current.ConfigID),
		From: 4, To: 3, ExpiresAt: time.Now().Add(150 * time.Millisecond),
	}
	if _, outcome, err := operator.CommitV1Alpha2ReplicaStep(ctx, configs[0].Store, a, a.Authority(), step); err != nil || outcome != operator.V1Alpha2CASApplied {
		t.Fatalf("commit expiring down step: outcome=%s err=%v", outcome, err)
	}
	time.Sleep(200 * time.Millisecond)
	installReplicaObservation(t, configs[0].Store, configs[0].Ref, replicaObservedPods(configs, configs[0].Runtime.Members), 4)
	stage, err := hosts[0].ReconcileExternalReplicas(ctx)
	if err != nil || stage != "refreshed-unproven" {
		t.Fatalf("unextended down step was not refreshed as bookkeeping only: stage=%s err=%v", stage, err)
	}
	after, err := operator.LoadV1Alpha2Admission(ctx, configs[0].Store, configs[0].Ref)
	if err != nil {
		t.Fatal(err)
	}
	current, present, err := after.ReplicaStep()
	if err != nil || !present || current.CheckID != "" || current.DeploymentResourceVersion != "1" || !current.ExpiresAt.After(time.Now()) {
		t.Fatalf("bookkeeping refresh authorized or failed to renew step: %+v present=%t err=%v", current, present, err)
	}
	if record, ok := after.Repair(); ok {
		t.Fatalf("unproven refresh started repair: %+v", record)
	}
}

func TestManagedExternalClosedLeaveResumeRequiresActualRecordedVictim(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	configs, fixture, hosts := managedLeaveFixture(t)
	setManagedReplicas(t, fixture, 3)
	a, err := operator.LoadV1Alpha2Admission(ctx, configs[0].Store, configs[0].Ref)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := hosts[0].node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
	if err != nil {
		t.Fatal(err)
	}
	step := &operator.V1Alpha2ReplicaStep{
		Generation: a.Authority().Generation, DeploymentUID: a.Authority().Binding.DeploymentUID,
		DeploymentResourceVersion: "host-test-rv", ConfigID: uint64(snapshot.Current.ConfigID),
		From: 4, To: 3, ExpiresAt: time.Now().Add(time.Minute),
	}
	if _, outcome, err := operator.CommitV1Alpha2ReplicaStep(ctx, configs[0].Store, a, a.Authority(), step); err != nil || outcome != operator.V1Alpha2CASApplied {
		t.Fatalf("commit down step: outcome=%s err=%v", outcome, err)
	}
	a, err = operator.LoadV1Alpha2Admission(ctx, configs[0].Store, configs[0].Ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := hosts[0].beginLeave(ctx, a, LeaveVoterRequest{NodeID: configs[2].Runtime.NodeID}, 3); err != nil {
		t.Fatal(err)
	}
	installReplicaObservation(t, configs[0].Store, configs[0].Ref, replicaObservedPods(configs[:3], configs[0].Runtime.Members), 3)
	var diagnostic repairDiagnosticCapture
	previousWriter := log.Writer()
	log.SetOutput(&diagnostic)
	t.Cleanup(func() { log.SetOutput(previousWriter) })
	if stage, err := hosts[0].ReconcileExternalReplicas(ctx); err == nil || !strings.Contains(err.Error(), "single actual removed voter") {
		t.Fatalf("wrong actual victim resumed closed intent: stage=%s err=%v", stage, err)
	}
	diagnosticSnapshot := diagnostic.String()
	if !strings.Contains(diagnosticSnapshot, "MANAGED_REPAIR_RESUME_FAILURE stage=leave_victim cause=other") || strings.Contains(diagnosticSnapshot, string(configs[2].Runtime.NodeID)) {
		t.Fatalf("closed leave failure lacks safe exact-stage diagnostic: %q", diagnosticSnapshot)
	}
	after, err := operator.LoadV1Alpha2Admission(ctx, configs[0].Store, configs[0].Ref)
	if err != nil {
		t.Fatal(err)
	}
	record, ok := after.Repair()
	if !ok || record.State != "Closed" || record.Plan.OldNodeID != configs[2].Runtime.NodeID {
		t.Fatalf("closed leave was retargeted or mutated: %+v", record)
	}
	current, err := hosts[0].node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
	if err != nil || current.Current.ConfigID != snapshot.Current.ConfigID {
		t.Fatalf("wrong-victim resume changed membership: %+v err=%v", current.Current, err)
	}
}

func TestReplicaFiveToFourClosedLeaveWithOfflineFirstVoter(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	configs, fixture := sqlClusterForProtocolVoters(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, 5, true)
	hosts := openManagedLeaveHosts(t, configs, fixture)
	setManagedReplicas(t, fixture, 4)
	approveManagedStep(t, ctx, configs[1], 5, 4, 1)
	if err := fixture.closeHost(hosts[0]); err != nil {
		t.Fatal(err)
	}
	a, err := operator.LoadV1Alpha2Admission(ctx, configs[1].Store, configs[1].Ref)
	if err != nil {
		t.Fatal(err)
	}
	retired := configs[0].Runtime.NodeID
	record, err := hosts[1].beginLeave(ctx, a, LeaveVoterRequest{NodeID: retired}, 4)
	if err != nil {
		t.Fatal(err)
	}
	// A different survivor resumes the already closed intent. This covers
	// membership consensus, not Kubernetes Pod observation.
	if err := hosts[2].resumeLeave(ctx, record); err != nil {
		t.Fatal(err)
	}
	for i, host := range hosts[1:] {
		s, err := host.node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
		if err != nil || s.PendingOK || s.Current.ConfigID != 2 || len(s.Current.Members) != 4 {
			t.Fatalf("survivor %d: expected four voters and a completed transition, err=%v", i+1, err)
		}
		for _, m := range s.Current.Members {
			if m.ID == retired {
				t.Fatal("retired voter still present")
			}
		}
	}
}

func TestManagedExternalClosedLeaveResumesFrozenRemoval(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux loopback aliases for authenticated common-port Pod endpoints")
	}
	for _, scenario := range []string{"resume", "without-old-quorum", "without-journal"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			configs, fixture, hosts, original := frozenExternalLeaveFixture(t, ctx)
			if scenario == "resume" {
				if stage, err := hosts[0].ReconcileExternalReplicas(ctx); err != nil || stage != "completed" {
					t.Fatalf("resume exact frozen leave: stage=%s err=%v", stage, err)
				}
				return
			}
			if scenario == "without-old-quorum" {
				for _, i := range []int{1, 2} {
					if err := fixture.closeHost(hosts[i]); err != nil {
						t.Fatal(err)
					}
				}
			} else {
				fixture.source.hideMembership.Store(true)
			}
			attempt, stop := context.WithTimeout(ctx, time.Second)
			defer stop()
			if stage, err := hosts[0].ReconcileExternalReplicas(attempt); err == nil {
				t.Fatalf("incomplete proof completed frozen leave: stage=%s", stage)
			}
			latest, err := operator.LoadV1Alpha2Admission(ctx, configs[0].Store, configs[0].Ref)
			if err != nil {
				t.Fatal(err)
			}
			record, ok := latest.Repair()
			if !ok || record.State != "Closed" || record.Completion != nil || record.Plan.OperationID != original.Plan.OperationID {
				t.Fatalf("failed continuation changed the closed repair: %+v", record)
			}
			snapshot, err := hosts[0].node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
			if err != nil || snapshot.Current.ConfigID != 1 || !snapshot.PendingOK {
				t.Fatalf("failed continuation changed certified membership: config=%d pending=%t err=%v", snapshot.Current.ConfigID, snapshot.PendingOK, err)
			}
		})
	}
}

func frozenExternalLeaveFixture(t *testing.T, ctx context.Context) ([]Config, *sqlStatusFixture, []*Host, operator.V1Alpha2RepairRecord) {
	return frozenExternalLeaveFixtureSize(t, ctx, 4)
}

func TestManagedExternalTenVoterClosedLeaveResumesFrozenRemoval(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux loopback aliases for authenticated common-port Pod endpoints")
	}
	// This bounds the removal/reconciliation calls below, not fixture opening:
	// openManagedLeaveHosts uses its existing per-host readiness deadlines.
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	configs, _, hosts, _ := frozenExternalLeaveFixtureSize(t, ctx, 10)
	if stage, err := hosts[0].ReconcileExternalReplicas(ctx); err != nil || stage != "completed" {
		t.Fatalf("resume exact ten-to-nine frozen leave: stage=%s err=%v", stage, err)
	}
	latest, err := operator.LoadV1Alpha2Admission(ctx, configs[0].Store, configs[0].Ref)
	if err != nil {
		t.Fatal(err)
	}
	record, ok := latest.Repair()
	if !ok || record.State != "Completed" || record.Completion == nil || len(record.Completion.FinalVoterIDs) != 9 {
		t.Fatal("ten-to-nine leave lacks exact completed nine-voter evidence")
	}
}

func frozenExternalLeaveFixtureSize(t *testing.T, ctx context.Context, count int) ([]Config, *sqlStatusFixture, []*Host, operator.V1Alpha2RepairRecord) {
	t.Helper()
	port := "0"
	configs, fixture := sqlClusterWithPeerReservation(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, count, true, func(f *sqlStatusFixture, id types.NodeID, i int) string {
		addr := f.reservePeerAt(t, id, net.JoinHostPort(fmt.Sprintf("127.0.0.%d", i+1), port))
		_, port, _ = net.SplitHostPort(addr)
		return addr
	})
	hosts := openManagedLeaveHosts(t, configs, fixture)
	setManagedReplicas(t, fixture, count-1)
	store := configs[0].Store
	a, err := operator.LoadV1Alpha2Admission(ctx, store, configs[0].Ref)
	if err != nil {
		t.Fatal(err)
	}
	step := &operator.V1Alpha2ReplicaStep{Generation: a.Authority().Generation, DeploymentUID: a.Authority().Binding.DeploymentUID, DeploymentResourceVersion: "host-test-rv", ConfigID: 1, From: int32(count), To: int32(count - 1), ExpiresAt: time.Now().Add(time.Minute)}
	if _, _, err := operator.CommitV1Alpha2ReplicaStep(ctx, store, a, a.Authority(), step); err != nil {
		t.Fatal(err)
	}
	a, err = operator.LoadV1Alpha2Admission(ctx, store, configs[0].Ref)
	if err != nil {
		t.Fatal(err)
	}
	record, err := hosts[0].beginLeave(ctx, a, LeaveVoterRequest{NodeID: configs[count-1].Runtime.NodeID}, count-1)
	if err != nil {
		t.Fatal(err)
	}
	if err := fixture.closeHost(hosts[count-1]); err != nil {
		t.Fatal(err)
	}
	installReplicaObservation(t, store, configs[0].Ref, replicaObservedPods(configs[:count-1], configs[0].Runtime.Members), count-1)
	interrupted, interrupt := context.WithCancel(ctx)
	defer interrupt()
	kube := *store.Kube
	client := *kube.Client
	base := client.Transport
	client.Transport = repairGateTransport(func(r *http.Request) (*http.Response, error) {
		if interrupted.Err() == nil {
			snapshot, err := hosts[0].node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
			if err == nil && snapshot.PendingOK {
				interrupt()
			}
		}
		return base.RoundTrip(r)
	})
	kube.Client, store.Kube = &client, &kube
	if err := hosts[0].RemoveRepairVoter(interrupted, record.Plan.OperationID); err == nil || interrupted.Err() == nil {
		t.Fatalf("removal was not interrupted after freeze: %v", err)
	}
	snapshot, err := hosts[0].node.ManagedRepairSnapshot(ctx, "", quepaxa.PublicKey{})
	if err != nil || !snapshot.PendingOK || snapshot.Current.ConfigID != 1 {
		t.Fatalf("expected retained frozen source: config=%d pending=%t err=%v", snapshot.Current.ConfigID, snapshot.PendingOK, err)
	}
	return configs, fixture, hosts, record
}
