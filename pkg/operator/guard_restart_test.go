package operator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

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
	if err := guardLossEvidence(results); !errors.Is(err, errGuardProbeContradictsLoss) {
		t.Fatalf("one verified ReadIndex must return errGuardProbeContradictsLoss, got %v", err)
	}
}

func TestGuardProbeContradictsLossResetsSuspectClock(t *testing.T) {
	ref := V1Alpha2ClusterRef{Name: "cluster", Namespace: "ns", UID: "source-uid"}
	since := time.Now().UTC().Add(-20 * time.Second)
	sinceStr := since.Format(time.RFC3339Nano)
	policy := AutoPolicy{FailureGraceSeconds: 60, CooldownSeconds: 600, MaxRecoveriesPerDay: 1}

	// 1. When quorum-lost-since is set and one voter returns a signed Quorum=true
	// probe (errGuardProbeContradictsLoss), handleGuardQuorumAssessment must clear
	// the suspect clock on the Service so normal single-Pod HA replacement can
	// resume instead of letting the grace timer expire into DR.
	puts := make(chan object, 1)
	k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			var updated object
			if err := json.NewDecoder(r.Body).Decode(&updated); err != nil {
				t.Error(err)
			}
			puts <- updated
			return
		}
		live := incidentService(ref.UID, object{guardSource: ref.UID, guardSuspect: sinceStr, "other": "preserved"})
		asObject(live["metadata"])["resourceVersion"] = "9"
		_ = json.NewEncoder(w).Encode(live)
	})
	svc := incidentService(ref.UID, object{guardSource: ref.UID, guardSuspect: sinceStr})
	ann := asObject(nested(svc, "metadata", "annotations"))
	proceed, _, err := handleGuardQuorumAssessment(t.Context(), k, ref, incidentPath, svc, ann, policy, "profile", time.Now().UTC(), since, V1Alpha2QuorumHealth{}, errGuardProbeContradictsLoss)
	if err != nil || proceed {
		t.Fatalf("expected suspect clock reset without proceeding to DR: proceed=%v err=%v", proceed, err)
	}
	select {
	case updated := <-puts:
		gotAnn := asObject(nested(updated, "metadata", "annotations"))
		if gotAnn[guardSuspect] != nil || gotAnn[guardSource] != nil || gotAnn["other"] != "preserved" {
			t.Fatalf("expected quorum-lost-since and recovery-source cleared while preserving other annotations, got %v", gotAnn)
		}
	default:
		t.Fatal("expected Service PUT clearing quorum-lost-since")
	}

	// 2. When quorum-lost-since is NOT set, errGuardProbeContradictsLoss must be
	// returned without starting a suspect clock or writing the Service.
	noWriteK := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
		t.Fatalf("unexpected Kubernetes request %s %s when no suspect clock is set", r.Method, r.URL.Path)
	})
	cleanSvc := incidentService(ref.UID, object{})
	cleanAnn := asObject(nested(cleanSvc, "metadata", "annotations"))
	proceed, _, err = handleGuardQuorumAssessment(t.Context(), noWriteK, ref, incidentPath, cleanSvc, cleanAnn, policy, "profile", time.Now().UTC(), time.Time{}, V1Alpha2QuorumHealth{}, errGuardProbeContradictsLoss)
	if proceed || !errors.Is(err, errGuardProbeContradictsLoss) {
		t.Fatalf("expected errGuardProbeContradictsLoss without write: proceed=%v err=%v", proceed, err)
	}

	// 3. When clearGuardClock fails with HTTP 409 Conflict, return a joined error
	// containing errGuardProbeContradictsLoss and schedule an immediate requeue.
	v1alpha2NextRequeueNS.Store(0)
	failK := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
	})
	proceed, _, err = handleGuardQuorumAssessment(t.Context(), failK, ref, incidentPath, svc, ann, policy, "profile", time.Now().UTC(), since, V1Alpha2QuorumHealth{Voters: 3, Reachable: 1}, errGuardProbeContradictsLoss)
	if proceed || !errors.Is(err, errGuardProbeContradictsLoss) {
		t.Fatalf("expected joined error on clearGuardClock failure: proceed=%v err=%v", proceed, err)
	}
	if v1alpha2NextRequeueNS.Swap(0) == 0 {
		t.Fatal("expected immediate requeue to be scheduled on HTTP 409 conflict")
	}
}
