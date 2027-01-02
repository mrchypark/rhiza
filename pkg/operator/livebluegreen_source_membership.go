package operator

import (
	"context"
	"fmt"
	"reflect"
	"slices"

	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
)

// checkLiveBlueGreenMembership is an internal building block, not an approval.
// The caller must supply destinations obtained from verified source writers.
// Explicitly set VoterIDs even for genesis: checkGuardVoters otherwise skips
// membership and config checks for its legacy bootstrap-roster path.
func checkLiveBlueGreenMembership(ctx context.Context, pods []object, target V1Alpha2BeforeAckTarget, ids []opcontract.NodeID, token string, probe V1Alpha2ProbeFunc) error {
	if ctx.Err() != nil || token == "" || probe == nil || !validGuardVoterIDs(ids) || !slices.Equal(ids, guardExpectedVoterIDs(target)) {
		return fmt.Errorf("live blue-green membership unavailable")
	}
	target.VoterIDs = slices.Clone(ids)
	if err := checkGuardVoters(ctx, pods, target, token, 0, probe); err != nil || ctx.Err() != nil {
		return fmt.Errorf("live blue-green membership unavailable")
	}
	return nil
}

// verifyLiveBlueGreenSourceMembership must only be used as one step of a
// provenance-bound snapshot. It is not a public proof or authorization.
// Source writer identity and destination addresses are rechecked immediately
// before the authenticated probe and again afterward. These checks are not an
// atomic lock on Kubernetes state or network routing.
func verifyLiveBlueGreenSourceMembership(ctx context.Context, w *guardWriters, snapshot V1Alpha2StatusSnapshot) error {
	return verifyLiveBlueGreenSourceMembershipWithProbe(ctx, w, snapshot, defaultV1Alpha2RecoveryProbe(guardHTTPClient()))
}

// The injected probe is package-private for isolated tests only. Production
// must use verifyLiveBlueGreenSourceMembership's nonce/HMAC verifier.
func verifyLiveBlueGreenSourceMembershipWithProbe(ctx context.Context, w *guardWriters, snapshot V1Alpha2StatusSnapshot, probe V1Alpha2ProbeFunc) error {
	if w == nil {
		return fmt.Errorf("live blue-green source unavailable")
	}
	return verifyLiveBlueGreenSourceMembershipAtRevision(ctx, w, snapshot, w.source.Spec, probe)
}

func verifyLiveBlueGreenSourceMembershipAtRevision(ctx context.Context, w *guardWriters, snapshot V1Alpha2StatusSnapshot, expectedSpec V1Alpha2ClusterSpec, probe V1Alpha2ProbeFunc) error {
	if w == nil || w.kube == nil || w.source.Target.Ref != snapshot.Ref() || snapshot.ResourceVersion() == "" || snapshot.Authority().Owner.UID != snapshot.Ref().UID {
		return fmt.Errorf("live blue-green source unavailable")
	}
	ids, err := snapshot.AppliedVoterIDs()
	if err != nil || !validGuardVoterIDs(ids) || !slices.Equal(ids, guardExpectedVoterIDs(w.source.Target)) {
		return fmt.Errorf("live blue-green source roster unavailable")
	}
	// Re-read through the exact same trusted client before and after probe. The
	// caller-supplied snapshot alone is not proof of the live CR or its roster.
	recheck := func() error {
		current, err := (&V1Alpha2StatusStore{Kube: w.kube}).Load(ctx, snapshot.Ref())
		if err != nil {
			return fmt.Errorf("live blue-green source unavailable")
		}
		return validateLiveBlueGreenSourceStageAtRevision(current, snapshot, w, ids, expectedSpec)
	}
	if err := recheck(); err != nil {
		return err
	}
	before, err := w.verifySourceWriters(ctx, w.source)
	if err != nil {
		return fmt.Errorf("live blue-green source unavailable")
	}
	live, err := w.verifySourceWriters(ctx, w.source)
	if err != nil {
		return fmt.Errorf("live blue-green source unavailable")
	}
	destinations, err := guardProbeDestinations(before, live)
	if err != nil || !liveBlueGreenSameIncarnations(before, live) {
		return fmt.Errorf("live blue-green source unavailable")
	}
	token := w.profile.Storage.AdminToken
	if w.sourceProfile != nil {
		token = w.sourceProfile.Storage.AdminToken
	}
	if err := checkLiveBlueGreenMembership(ctx, destinations, w.source.Target, ids, token, probe); err != nil {
		return err
	}
	after, err := w.verifySourceWriters(ctx, w.source)
	if err != nil {
		return fmt.Errorf("live blue-green source unavailable")
	}
	if _, err := guardProbeDestinations(before, after); err != nil || !liveBlueGreenSameIncarnations(before, after) {
		return fmt.Errorf("live blue-green source unavailable")
	}
	return recheck()
}

func validateLiveBlueGreenSourceStage(current, snapshot V1Alpha2StatusSnapshot, w *guardWriters, ids []opcontract.NodeID) error {
	if w == nil {
		return fmt.Errorf("live blue-green source unavailable")
	}
	return validateLiveBlueGreenSourceStageAtRevision(current, snapshot, w, ids, w.source.Spec)
}

func validateLiveBlueGreenSourceStageAtRevision(current, snapshot V1Alpha2StatusSnapshot, w *guardWriters, ids []opcontract.NodeID, expectedSpec V1Alpha2ClusterSpec) error {
	if w == nil || current.Ref() != snapshot.Ref() || current.ResourceVersion() != snapshot.ResourceVersion() || current.Authority() != snapshot.Authority() ||
		!sameJSON(current.object["spec"], snapshot.object["spec"]) || !sameJSON(current.object["status"], snapshot.object["status"]) ||
		!sameJSON(current.object["spec"], mustMarshal(expectedSpec)) {
		return fmt.Errorf("live blue-green source unavailable")
	}
	currentIDs, err := current.AppliedVoterIDs()
	if err != nil || !slices.Equal(currentIDs, ids) {
		return fmt.Errorf("live blue-green source unavailable")
	}
	admission, err := parseV1Alpha2Admission(current)
	if err != nil || hasV1Alpha2Transition(admission.Transition()) || current.repair != nil || current.replicaStep != nil || current.replicaCheck != nil {
		return fmt.Errorf("live blue-green source unavailable")
	}
	if _, pending := admission.Pending(); pending {
		return fmt.Errorf("live blue-green source unavailable")
	}
	profile := w.profile
	if w.sourceProfile != nil {
		profile = *w.sourceProfile
	}
	stage, err := guardSourceStage(current, w.source.Spec, profile)
	if err != nil || !reflect.DeepEqual(stage.Target, w.source.Target) || stage.Deployment != w.source.Deployment ||
		!reflect.DeepEqual(stage.scale, w.source.scale) || !reflect.DeepEqual(stage.repairPreemption, w.source.repairPreemption) ||
		current.Authority().Generation != 0 || current.Authority().Binding.DeploymentUID != stage.Target.Assignment.DeploymentUID || current.Authority().Binding.StorageID != stage.Target.Assignment.StorageID {
		return fmt.Errorf("live blue-green source unavailable")
	}
	return nil
}

// Kubernetes status is sampled: this detects observed restarts/replacements,
// but cannot exclude a restart or routing change between samples.
func liveBlueGreenSameIncarnations(before, after []object) bool {
	if len(before) != len(after) {
		return false
	}
	type incarnation struct {
		id, started string
		restarts    int64
	}
	observed := make(map[string]incarnation, len(before))
	read := func(pod object) (string, incarnation, bool) {
		uid := str(nested(pod, "metadata", "uid"))
		status, state := guardProbeContainer(pod)
		id := str(status["containerID"])
		started := str(nested(state, "running", "startedAt"))
		raw, validCount := status["restartCount"].(float64)
		validCount = validCount && raw >= 0 && raw <= 2147483647 && raw == float64(int64(raw))
		return uid, incarnation{id, started, int64(raw)}, uid != "" && id != "" && started != "" && validCount && guardProbeRunning(pod)
	}
	for _, pod := range before {
		uid, v, ok := read(pod)
		if !ok {
			return false
		}
		if _, duplicate := observed[uid]; duplicate {
			return false
		}
		observed[uid] = v
	}
	for _, pod := range after {
		uid, v, ok := read(pod)
		old, exists := observed[uid]
		if !ok || !exists || old != v {
			return false
		}
		delete(observed, uid)
	}
	return len(observed) == 0
}
