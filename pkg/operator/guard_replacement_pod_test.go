package operator

import (
	"context"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func initGatedReplacementPod(uid string) object {
	return object{
		"metadata": object{
			"uid":    uid,
			"labels": object{guardClusterLabel: "c1", guardGenerationLabel: "0"},
			"ownerReferences": []any{
				object{"kind": "ReplicaSet", "uid": "rs-1", "controller": true},
			},
		},
		"status": object{
			"phase": "Pending",
			"initContainerStatuses": []any{
				object{"name": "init-bootstrap", "ready": true},
				object{"name": "init-await", "ready": false, "state": object{"waiting": object{"reason": "PodInitializing"}}},
			},
			"containerStatuses": []any{
				object{"name": "app", "ready": false, "started": false, "state": object{"waiting": object{"reason": "PodInitializing"}}},
			},
		},
	}
}

func TestGuardMainContainerStartedAndProbeSubset(t *testing.T) {
	initPod := initGatedReplacementPod("replacement-uid")
	if guardMainContainerStarted(initPod) {
		t.Fatal("init-gated replacement Pod must not be treated as started")
	}
	startedPod := runningGuardTestPod("replacement-uid")
	if !guardMainContainerStarted(startedPod) {
		t.Fatal("running replacement Pod must be treated as started")
	}

	// When 2 of 3 certified voters were deleted and replaced by Init:1/2 Pods,
	// verifySourceWriters captures the 1 surviving voter in both sourcePods and live,
	// so guardProbeDestinations must allow probing that 1 surviving voter.
	verified := []object{runningGuardTestPod("1")}
	live := []object{verified[0]}
	dst, err := guardProbeDestinations(verified, live)
	if err != nil {
		t.Fatalf("expected surviving subset to probe cleanly, got %v", err)
	}
	if len(dst) != 1 || nested(dst[0], "metadata", "uid") != "1" {
		t.Fatalf("unexpected surviving probe destinations: %v", dst)
	}

	// Arming still requires all bootstrap members to be present and ready.
	target := V1Alpha2BeforeAckTarget{
		Bootstrap: V1Alpha2BootstrapPlan{
			Durability: types.ObjectStoreDurabilityBeforeAck,
			Members:    make([]V1Alpha2BootstrapMember, 3),
		},
	}
	probe := func(context.Context, object, types.ClusterID, quepaxa.NodeID, string) (network.VoterRecoveryStatus, bool) {
		return network.VoterRecoveryStatus{}, true
	}
	if err := checkGuardVoters(t.Context(), live, target, "admin", 0, probe); err == nil {
		t.Fatal("arming/checkGuardVoters must still reject incomplete voter count")
	}
}
