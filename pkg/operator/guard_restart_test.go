package operator

import (
	"context"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func restartingGuardPod(uid string, waiting bool) object {
	pod := runningGuardTestPod(uid)
	c := asObject(list(nested(pod, "status", "containerStatuses"))[0])
	c["ready"] = false
	exit := object{"terminated": object{"containerID": "containerd://" + uid}}
	c["state"] = exit
	if waiting {
		c["state"] = object{"waiting": object{"reason": "CrashLoopBackOff"}}
		c["lastState"] = exit
	}
	return pod
}

func TestGuardRestartDestinations(t *testing.T) {
	verified := []object{runningGuardTestPod("1"), runningGuardTestPod("2"), runningGuardTestPod("3")}
	live := []object{restartingGuardPod("1", true), verified[1], restartingGuardPod("3", false)}
	target := V1Alpha2BeforeAckTarget{Bootstrap: V1Alpha2BootstrapPlan{Durability: types.ObjectStoreDurabilityBeforeAck, Members: make([]V1Alpha2BootstrapMember, 3)}}
	probe := func(context.Context, object, types.ClusterID, quepaxa.NodeID, string) (network.VoterRecoveryStatus, bool) {
		t.Fatal("sent credentials while arming or activating with incomplete readiness")
		return network.VoterRecoveryStatus{}, false
	}
	if armEmbeddedGuard(t.Context(), object{}, "stamp", live, target, "admin", probe) == nil ||
		checkGuardTargetReady(t.Context(), live, target, "admin", 1, probe) == nil {
		t.Fatal("accepted a restarting voter for arming or cutover")
	}
	for _, stale := range []object{restartingGuardPod("4", true), restartingGuardPod("1", false), restartingGuardPod("1", true)} {
		if nested(stale, "metadata", "uid") == "1" {
			asObject(stale["status"])["podIP"] = "10.0.1.2"
		}
		if dst, err := guardProbeDestinations(verified, []object{stale, verified[1], verified[2]}); err == nil || len(dst) != 0 {
			t.Fatal("changed inventory supplied probe destinations")
		}
	}
	dst, err := guardProbeDestinations(verified, live)
	if err != nil || len(dst) != 1 || nested(dst[0], "metadata", "uid") != "2" {
		t.Fatalf("unexpected destinations: %v %v", dst, err)
	}
}

func TestGuardLossContradiction(t *testing.T) {
	results := []v1alpha2ProbeResult{{status: network.VoterRecoveryStatus{Quorum: true}}}
	if err := guardLossEvidence(results); err != nil {
		t.Fatal("unauthenticated claim accepted")
	}
	results[0].ok = true
	if guardLossEvidence(results) == nil {
		t.Fatal("one verified ReadIndex must interrupt loss without granting admission")
	}
}
