package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	thanosobjstore "github.com/thanos-io/objstore"
)

func operatorRepairStateFixture(t *testing.T, state string) (*repairFixture, V1Alpha2AdmissionSnapshot) {
	t.Helper()
	ctx := t.Context()
	f, old := repairTestSetup(t)
	f.plan.Sequence = V1Alpha2RepairAddThenRemove
	closed, obs, err := BeginV1Alpha2Repair(ctx, f.store, old, old.Authority(), f.plan)
	if err != nil || obs != V1Alpha2CASApplied {
		t.Fatalf("begin repair: %s %v", obs, err)
	}
	switch state {
	case "Closed":
		return f, closed
	case "Aborted":
		aborted, obs, err := FinishV1Alpha2Repair(ctx, f.store, closed, closed.Authority(), repairCompletion(f.plan, "Abort"))
		if err != nil || obs != V1Alpha2CASApplied {
			t.Fatalf("abort repair: %s %v", obs, err)
		}
		return f, aborted
	case "Completed":
		handoff := addFirstHandoff(t, f, closed)
		captured, obs, err := CaptureV1Alpha2RepairHandoff(ctx, f.store, closed, closed.Authority(), handoff)
		if err != nil || obs != V1Alpha2CASApplied {
			t.Fatalf("capture repair handoff: %s %v", obs, err)
		}
		added, obs, err := RecordV1Alpha2RepairAddition(ctx, f.store, captured, captured.Authority(), addFirstCompletion(f.plan, handoff))
		if err != nil || obs != V1Alpha2CASApplied {
			t.Fatalf("record repair addition: %s %v", obs, err)
		}
		completed, obs, err := FinishV1Alpha2Repair(ctx, f.store, added, added.Authority(), repairCompletion(f.plan, "Terminal"))
		if err != nil || obs != V1Alpha2CASApplied {
			t.Fatalf("finish repair: %s %v", obs, err)
		}
		return f, completed
	default:
		t.Fatalf("unknown repair state %q", state)
		return nil, V1Alpha2AdmissionSnapshot{}
	}
}

func patchOperatorReplicaStatus(t *testing.T, f *repairFixture, replicas int, count int32, ids []types.NodeID, step *V1Alpha2ReplicaStep) {
	t.Helper()
	var spec map[string]json.RawMessage
	if err := json.Unmarshal(f.cluster["spec"], &spec); err != nil {
		t.Fatal(err)
	}
	spec["replicas"] = mustManagedJSON(replicas)
	f.cluster["spec"] = mustManagedJSON(spec)
	var status map[string]json.RawMessage
	if err := json.Unmarshal(f.cluster["status"], &status); err != nil {
		t.Fatal(err)
	}
	status["appliedVoterCount"] = mustManagedJSON(count)
	status["appliedVoterIDs"] = mustManagedJSON(ids)
	delete(status, "replicaCheck")
	if step != nil {
		status["replicaStep"] = mustManagedJSON(*step)
	} else {
		delete(status, "replicaStep")
	}
	f.cluster["status"] = mustManagedJSON(status)
}

func TestRecoveryRepairBusyOnlyForOpenRepair(t *testing.T) {
	for _, state := range []string{"Closed", "Completed", "Aborted"} {
		t.Run(state, func(t *testing.T) {
			f, snapshot := operatorRepairStateFixture(t, state)
			busy, err := v1alpha2RecoveryMutationBusy(snapshot)
			if err != nil {
				t.Fatal(err)
			}
			if busy != (state == "Closed") {
				t.Fatalf("mutation busy=%t for %s", busy, state)
			}

			bucket := thanosobjstore.NewInMemBucket()
			request := V1Alpha2BeforeAckRequest{Source: phase2Ref, SourcePrefix: "source-prefix", RequestID: "repair-state"}
			_, executeErr := executeBeforeAckRecovery(t.Context(), f.store, bucket, request, nil)
			if state == "Closed" {
				if executeErr == nil || !strings.Contains(executeErr.Error(), "managed authority is busy") {
					t.Fatalf("closed repair did not block before-ack recovery: %v", executeErr)
				}
			} else if !errors.Is(executeErr, ErrV1Alpha2RestoreUnsupported) {
				t.Fatalf("%s repair history blocked before-ack recovery: %v", state, executeErr)
			}

			_, wholeErr := PrepareV1Alpha2WholeGenerationRecovery(t.Context(), f.store, phase2Ref, "recovery-op", AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}, bucket, "source-prefix", sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, &stubV1Alpha2Fencer{})
			if state == "Closed" {
				if wholeErr == nil || !strings.Contains(wholeErr.Error(), "repair is active") {
					t.Fatalf("closed repair did not block whole-generation recovery: %v", wholeErr)
				}
			} else if wholeErr != nil && strings.Contains(wholeErr.Error(), "repair is active") {
				t.Fatalf("%s repair history blocked whole-generation recovery: %v", state, wholeErr)
			}

			// Verify shares the same active-repair rule. A Closed repair cannot
			// coexist with a transition, so only history states carry the synthetic
			// reservation needed to keep the transition branch from masking them.
			if state != "Closed" {
				var status map[string]json.RawMessage
				if err := json.Unmarshal(f.cluster["status"], &status); err != nil {
					t.Fatal(err)
				}
				var authority map[string]json.RawMessage
				if err := json.Unmarshal(status["authority"], &authority); err != nil {
					t.Fatal(err)
				}
				authority["transition"] = mustManagedJSON(map[string]any{"reserved": true})
				status["authority"] = mustManagedJSON(authority)
				f.cluster["status"] = mustManagedJSON(status)
			}
			verifyReq := V1Alpha2BeforeAckRequest{Source: phase2Ref, SourcePrefix: "source-prefix", Guards: testBeforeAckGuards(func(context.Context, V1Alpha2GuardScope) error { return nil })}
			verifyResult := V1Alpha2BeforeAckResult{AnchorHash: [32]byte{1}}
			verifyErr := VerifyV1Alpha2BeforeAckTarget(t.Context(), f.store, bucket, verifyReq, verifyResult)
			if state == "Closed" {
				if verifyErr == nil || !strings.Contains(verifyErr.Error(), "missing or conflicting recovery reservation") {
					t.Fatalf("closed repair did not block target verification: %v", verifyErr)
				}
			} else if verifyErr != nil && strings.Contains(verifyErr.Error(), "missing or conflicting recovery reservation") {
				t.Fatalf("%s repair history blocked target verification: %v", state, verifyErr)
			}
		})
	}
}

func guardedRecoveryTarget(t *testing.T, sourceBootstrap V1Alpha2BootstrapPlan, sourceRef V1Alpha2ClusterRef, count int) V1Alpha2BeforeAckTarget {
	t.Helper()
	ref := V1Alpha2ClusterRef{Name: guardTargetPrefix + "next", Namespace: sourceRef.Namespace, UID: "guarded-next-uid"}
	cluster, err := types.ManagedClusterID(ref.UID, 0)
	if err != nil {
		t.Fatal(err)
	}
	physical := hashJSON("guarded-target-storage")
	boot := sourceBootstrap
	boot.ClusterID = cluster
	boot.PhysicalBinding = physical
	boot.Members = nil
	members := make([]quepaxa.Member, 0, count)
	for i := 0; i < count; i++ {
		podUID := fmt.Sprintf("guarded-next-pod-%d", i)
		id, err := types.ManagedNodeID(podUID)
		if err != nil {
			t.Fatal(err)
		}
		token := fmt.Sprintf("guarded-next-token-%d", i)
		member := quepaxa.Member{ID: id, PeerURL: fmt.Sprintf("quic://127.0.1.%d:19000", i+1), PublicKey: quepaxa.PublicKey(network.PeerPublicKey(cluster, id, token))}
		members = append(members, member)
		boot.Members = append(boot.Members, V1Alpha2BootstrapMember{PodUID: podUID, Member: member})
	}
	digest, err := types.ManagedBootstrapPlanDigestForProtocol(string(cluster), members, physical, boot.EvidenceFormat, boot.Durability, boot.Reconfiguration, boot.EvidenceFormat)
	if err != nil {
		t.Fatal(err)
	}
	assignment, err := NewV1Alpha2ApplicationInitPlan(ref, "logical", "guarded-next-deployment", "guarded-next-assignment", physical, digest, boot.EvidenceFormat)
	if err != nil {
		t.Fatal(err)
	}
	assignment.ApplicationProtocol = boot.EvidenceFormat
	ids := make([]types.NodeID, 0, len(members))
	for _, member := range members {
		ids = append(ids, types.NodeID(member.ID))
	}
	slices.Sort(ids)
	return V1Alpha2BeforeAckTarget{Ref: ref, Assignment: assignment, Bootstrap: boot, VoterIDs: ids}
}

func TestGuardedRecoveryBindingUsesCertifiedRosterAfterScale(t *testing.T) {
	ctx := t.Context()
	f, _ := operatorRepairStateFixture(t, "Completed")
	init, err := LoadV1Alpha2ApplicationInit(ctx, f.store, phase2Ref)
	if err != nil {
		t.Fatal(err)
	}
	base, err := LoadV1Alpha2Admission(ctx, f.store, phase2Ref)
	if err != nil {
		t.Fatal(err)
	}
	bootstrap, err := base.status.BootstrapPlan()
	if err != nil {
		t.Fatal(err)
	}
	if len(bootstrap.Members) != 3 {
		t.Fatalf("fixture bootstrap members=%d", len(bootstrap.Members))
	}
	_, prefix, err := objectstore.ManagedNamespacePrefixes("", phase2Ref.UID, base.Authority().Generation, init.Assignment().Plan.AssignmentID, string(bootstrap.ClusterID))
	if err != nil {
		t.Fatal(err)
	}

	current := make([]types.NodeID, 0, 4)
	for _, member := range bootstrap.Members {
		current = append(current, types.NodeID(member.Member.ID))
	}
	extra, err := types.ManagedNodeID("scaled-member-pod")
	if err != nil {
		t.Fatal(err)
	}
	current = append(current, extra)
	slices.Sort(current)
	patchOperatorReplicaStatus(t, f, 4, 4, current, nil)
	a, err := LoadV1Alpha2Admission(ctx, f.store, phase2Ref)
	if err != nil {
		t.Fatal(err)
	}

	target := guardedRecoveryTarget(t, bootstrap, phase2Ref, 4)
	request, err := bindGuardedTarget(a, "request-1", prefix, "", target, guardVersionFor(bootstrap.Durability))
	if err != nil {
		t.Fatalf("bind recovery after 3->4: %v", err)
	}
	if !reflect.DeepEqual(request.SourceBootstrap, bootstrap) || !slices.Equal(request.SourceVoterIDs, current) || len(request.TargetBootstrap.Members) != 4 {
		t.Fatalf("recovery binding changed source history or roster: source=%d current=%d target=%d", len(request.SourceBootstrap.Members), len(request.SourceVoterIDs), len(request.TargetBootstrap.Members))
	}
	owner, err := request.operationID()
	if err != nil {
		t.Fatal(err)
	}
	changed := request
	changed.SourceVoterIDs = slices.Clone(request.SourceVoterIDs)
	changed.SourceVoterIDs[0] = types.NodeID("0000000000000000000000000000000000000000000000000000000000000000")
	slices.Sort(changed.SourceVoterIDs)
	if other, err := changed.operationID(); err != nil || other == owner {
		t.Fatalf("source voter roster not bound in operation identity: %v", err)
	}

	if _, err := bindGuardedTarget(a, "request-1", prefix, "", guardedRecoveryTarget(t, bootstrap, phase2Ref, 3), guardVersionFor(bootstrap.Durability)); err == nil || !strings.Contains(err.Error(), "unsupported changed voter target") {
		t.Fatalf("target count mismatch accepted: %v", err)
	}

	step := &V1Alpha2ReplicaStep{Generation: a.Authority().Generation, DeploymentUID: a.Authority().Binding.DeploymentUID, DeploymentResourceVersion: "91", ConfigID: 1, From: 4, To: 5, ExpiresAt: time.Now().Add(time.Minute)}
	patchOperatorReplicaStatus(t, f, 4, 4, current, step)
	a, err = LoadV1Alpha2Admission(ctx, f.store, phase2Ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bindGuardedTarget(a, "request-1", prefix, "", target, guardVersionFor(bootstrap.Durability)); err == nil || !strings.Contains(err.Error(), "active replica step blocks") {
		t.Fatalf("active replica step did not block recovery: %v", err)
	}

	patchOperatorReplicaStatus(t, f, 3, 4, current, nil)
	a, err = LoadV1Alpha2Admission(ctx, f.store, phase2Ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bindGuardedTarget(a, "request-1", prefix, "", target, guardVersionFor(bootstrap.Durability)); err != nil {
		t.Fatalf("unapplied replica proposal blocked guarded recovery at the certified roster: %v", err)
	}
	if _, err := bindGuardedTarget(a, "request-1", prefix, "", guardedRecoveryTarget(t, bootstrap, phase2Ref, 3), guardVersionFor(bootstrap.Durability)); err == nil || !strings.Contains(err.Error(), "unsupported changed voter target") {
		t.Fatalf("pending proposal let a mismatched target count through: %v", err)
	}

	// Returning to three voters with a different roster must still bind, while
	// preserving the original immutable bootstrap history.
	returned := []types.NodeID{current[0], current[1], current[3]}
	slices.Sort(returned)
	patchOperatorReplicaStatus(t, f, 3, 3, returned, nil)
	a, err = LoadV1Alpha2Admission(ctx, f.store, phase2Ref)
	if err != nil {
		t.Fatal(err)
	}
	returnedRequest, err := bindGuardedTarget(a, "request-1", prefix, "", guardedRecoveryTarget(t, bootstrap, phase2Ref, 3), guardVersionFor(bootstrap.Durability))
	if err != nil {
		t.Fatalf("bind recovery after 3->4->3: %v", err)
	}
	if !slices.Equal(returnedRequest.SourceVoterIDs, returned) || !reflect.DeepEqual(returnedRequest.SourceBootstrap, bootstrap) {
		t.Fatal("3->4->3 binding lost the certified roster or genesis bootstrap")
	}
}
