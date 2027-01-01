package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// A workload owner explicitly attests that old and new voters can run the
// same protocol and application schema during this upgrade.
const guardUpgradeStrategy = "rhiza.mrchypark.dev/upgrade-strategy"
const guardRolling = "Rolling"

var errGuardRollingUnavailable = errors.New("rolling deployment waiting for a healthy voter cohort")
var errGuardRollingCapacity = errors.New("ADD-first rolling requires at most 63 voters; scale down first or select BlueGreen")

func guardDrainHook() object {
	return object{"preStop": object{"sleep": object{"seconds": 5}}}
}

// Return only the one directly preceding, approved ReplicaSet separately.
// All other sets still go through activeGuardReplicaSet, including the
// single-current-revision and no-other-active-sets checks.
func separateRollingReplicaSet(items []object, uid string, rev int, previous object) ([]object, string, error) {
	if previous == nil {
		return items, "", nil
	}
	var previousUID string
	current := make([]object, 0, len(items))
	for _, rs := range items {
		revision, ok := parseGuardRevision(str(nested(rs, "metadata", "annotations", "deployment.kubernetes.io/revision")))
		if !ok || revision != rev-1 || checkGuardPod(asObject(nested(rs, "spec", "template", "spec")), previous) != nil {
			current = append(current, rs)
			continue
		}
		owner := str(nested(rs, "metadata", "uid"))
		if previousUID != "" || owner == "" || !guardOwner(rs, "Deployment", uid) || nested(rs, "spec", "replicas") == nil {
			return nil, "", fmt.Errorf("ambiguous previous writer revision")
		}
		previousUID = owner
	}
	return current, previousUID, nil
}

// Only digests enter the status CAS. The immutable target profile retains
// the exact revision even if another spec edit arrives during Pod replacement.
type guardRollout struct {
	committed string
	pending   string
}

func readGuardRollout(s V1Alpha2StatusSnapshot) (guardRollout, error) {
	var state guardRollout
	if len(s.authorityRaw) == 0 {
		return state, nil
	}
	auth, err := jsonObject(s.authorityRaw)
	if err != nil {
		return state, err
	}
	for key, dst := range map[string]*string{"guardRollout": &state.committed, "guardRolloutPending": &state.pending} {
		if raw, ok := auth[key]; ok && (json.Unmarshal(raw, dst) != nil || !validInitDigest(*dst)) {
			return state, fmt.Errorf("invalid guarded rollout digest")
		}
	}
	return state, nil
}

func guardRolloutPending(s V1Alpha2StatusSnapshot) bool {
	state, err := readGuardRollout(s)
	return err != nil || state.pending != ""
}

func guardDeploymentStrategy(s V1Alpha2StatusSnapshot) (string, error) {
	var meta struct{ Annotations map[string]string }
	if len(s.object["metadata"]) != 0 && json.Unmarshal(s.object["metadata"], &meta) != nil {
		return "", fmt.Errorf("invalid upgrade annotations")
	}
	switch strategy := meta.Annotations[guardUpgradeStrategy]; strategy {
	case "":
		return "BlueGreen", nil
	case "BlueGreen", guardRolling, guardLiveBlueGreen:
		return strategy, nil
	default:
		return "", fmt.Errorf("unknown guarded upgrade strategy")
	}
}

func (s V1Alpha2StatusSnapshot) rolloutDigest(tpl V1Alpha2PodTemplate) string {
	return hashJSON([]any{"guard-rolling-v1", s.Authority(), noPVCBlueGreenDigest(tpl)})
}

// Return the render profile only. The original profile still controls the
// projected Secret and the cryptographic assignment of every running voter.
func loadRollingTemplate(ctx context.Context, k *Kubernetes, s V1Alpha2StatusSnapshot, p V1Alpha2RuntimeProfile, spec V1Alpha2ClusterSpec, digest string) (V1Alpha2RuntimeProfile, error) {
	if digest == "" {
		return p, nil
	}
	name := noPVCTargetSecretName(digest)
	spec.RuntimeProfileRef = &V1Alpha2RuntimeProfileRef{Name: name, Key: runtimeProfileKey(spec.RuntimeProfileRef)}
	next, err := resolveGuardSuccessorProfile(ctx, k, s.ref, p, spec)
	if err != nil {
		return p, err
	}
	tpl := next.CommittedPodTemplate
	if next.ProfileSecretName != name || tpl == nil || len(tpl.Spec.Containers) == 0 || tpl.Spec.Containers[0].Image != next.WriterImage || s.rolloutDigest(*tpl) != digest {
		return p, fmt.Errorf("rolling profile differs from committed workload")
	}
	next.ProfileSecretName = p.ProfileSecretName
	return next, nil
}

// Keep the Deployment's server-side resourceVersion for the write. In
// particular, a concurrent scale or change of Pod template invalidates it.
func stableRollingDeployment(dep object, s V1Alpha2StatusSnapshot, voters int) bool {
	meta, spec, status := asObject(dep["metadata"]), asObject(dep["spec"]), asObject(dep["status"])
	want := int64(voters)
	name, err := V1Alpha2GenesisDeploymentName(s.ref.UID)
	return err == nil && voters >= 3 && voters < 64 && guardOwner(dep, "RhizaCluster", s.ref.UID) &&
		dep["kind"] == "Deployment" && dep["apiVersion"] == "apps/v1" && meta["namespace"] == s.ref.Namespace && meta["name"] == name &&
		meta["uid"] == s.Authority().Binding.DeploymentUID && str(meta["resourceVersion"]) != "" &&
		number(meta["generation"]) > 0 && number(status["observedGeneration"]) == number(meta["generation"]) &&
		spec["paused"] != true && managedRolloutStrategyMatches(mustMarshal(spec["strategy"])) &&
		number(spec["replicas"]) == want && number(status["replicas"]) == want &&
		number(status["updatedReplicas"]) == want && number(status["availableReplicas"]) == want &&
		number(status["readyReplicas"]) == want && number(status["terminatingReplicas"]) == 0
}

func verifyRollingVoters(ctx context.Context, k *Kubernetes, stage guardStage, p V1Alpha2RuntimeProfile) error {
	w := guardWriters{kube: k, profile: p, source: stage}
	pods, err := w.verifySourceWriters(ctx, stage)
	if err != nil {
		return err
	}
	if !embeddedGuardPodsReady(pods) {
		return ErrV1Alpha2BootstrapPending
	}
	for _, pod := range pods {
		containers := list(nested(pod, "spec", "containers"))
		if len(containers) == 0 || !sameJSON(mustMarshal(asObject(containers[0])["lifecycle"]), mustMarshal(guardDrainHook())) {
			return fmt.Errorf("rolling requires the managed drain hook on every voter; use BlueGreen first")
		}
	}
	if !stage.Target.Bootstrap.Reconfiguration {
		return fmt.Errorf("rolling requires membership reconfiguration")
	}
	// Even a genesis roster must prove actual current membership, not just
	// readiness of independently running processes.
	stage.Target.VoterIDs = guardExpectedVoterIDs(stage.Target)
	return checkGuardVoters(ctx, pods, stage.Target, p.Storage.AdminToken, 0, defaultV1Alpha2RecoveryProbe(guardHTTPClient()))
}

// A successful reservation is not an application transition. Writes and
// replacement repairs remain enabled. An emergency can still preempt the
// rollout using the two verified templates; scaling must wait.
func reconcileGuardRollout(ctx context.Context, k *Kubernetes, a V1Alpha2AdmissionSnapshot, installed, current V1Alpha2RuntimeProfile, spec V1Alpha2ClusterSpec, state guardRollout, svc object) error {
	s := a.status
	if _, pending := a.Pending(); pending || s.replicaStep != nil || s.replicaCheck != nil || hasV1Alpha2Transition(a.Transition()) || a.SQLReservationsClosed() {
		return errGuardRollingUnavailable
	}
	// ADD-first temporarily certifies one extra voter. Both the repair
	// handoff and addCompletion.finalVoterIDs are bounded to 64. Check the
	// actual roster, not an unapproved /scale proposal, before any writes.
	ids, err := s.AppliedVoterIDs()
	if err != nil {
		return err
	}
	if len(ids) >= 64 {
		return errGuardRollingCapacity
	}
	stage, err := guardSourceStage(s, spec, installed)
	if err != nil {
		return err
	}
	stage.installedProfile = &installed
	path := "/apis/apps/v1/namespaces/" + s.ref.Namespace + "/deployments/" + stage.Deployment
	var dep object
	if err := k.Get(ctx, path, &dep); err != nil {
		return err
	}
	voters := len(guardExpectedVoterIDs(stage.Target))
	if !stableRollingDeployment(dep, s, voters) {
		scheduleV1Alpha2Requeue(time.Second)
		return errGuardRollingUnavailable
	}
	if state.pending != "" {
		if len(spec.Workload.PodTemplate.Spec.Containers) == 0 || s.rolloutDigest(spec.Workload.PodTemplate) != state.pending {
			return fmt.Errorf("guarded rolling revision changed")
		}
		next := current
		next.WriterImage = spec.Workload.PodTemplate.Spec.Containers[0].Image
		next.CommittedPodTemplate = &spec.Workload.PodTemplate
		var live managedDeploymentTemplate
		if json.Unmarshal(mustMarshal(nested(dep, "spec", "template")), &live) != nil {
			return fmt.Errorf("invalid rolling Deployment template")
		}
		changed, err := managedPodTemplateChanged(live, spec.Workload.PodTemplate, next, true, true, true)
		if err != nil {
			return err
		}
		if !changed {
			stage.Spec = spec
			if err := verifyRollingVoters(ctx, k, stage, next); err != nil {
				if errors.Is(err, ErrV1Alpha2BootstrapPending) {
					return errGuardRollingUnavailable
				}
				return err
			}
			_, _, err = updateV1Alpha2Admission(ctx, s.store, a, func(auth map[string]json.RawMessage) {
				auth["guardRollout"] = mustMarshal(state.pending)
				delete(auth, "guardRolloutPending")
			})
			return err
		}
	}
	changed, old, err := detectNoPVCBlueGreenUpgrade(ctx, k, s.ref, current, s, spec)
	if err != nil {
		return err
	}
	if !changed || !guardWriterDeploymentMatches(spec.Replicas, voters, int64(voters)) || managedHTTPPort(old.Workload.PodTemplate.Spec.Containers[0]) != managedHTTPPort(spec.Workload.PodTemplate.Spec.Containers[0]) {
		return fmt.Errorf("rolling requires an unchanged client port and a compatible workload change")
	}
	stage.Spec = old
	if err := verifyRollingVoters(ctx, k, stage, current); err != nil {
		if errors.Is(err, ErrV1Alpha2BootstrapPending) {
			return errGuardRollingUnavailable
		}
		return err
	}
	digest := s.rolloutDigest(spec.Workload.PodTemplate)
	_, next, _, err := plannedNoPVCBlueGreenTarget(old, spec, current, digest)
	if err != nil {
		return err
	}
	if state.pending == "" {
		key := runtimeProfileKey(spec.RuntimeProfileRef)
		// Genesis has no retained template. Persist its independently verified
		// baseline before a mixed ReplicaSet can obscure the old revision.
		if current.CommittedPodTemplate == nil {
			state.committed = s.rolloutDigest(old.Workload.PodTemplate)
			_, baseline, _, err := plannedNoPVCBlueGreenTarget(old, old, current, state.committed)
			if err != nil {
				return err
			}
			if err := ensureNoPVCTargetProfileSecret(ctx, k, s.ref, key, baseline); err != nil {
				return err
			}
		}
		if err := ensureNoPVCTargetProfileSecret(ctx, k, s.ref, key, next); err != nil {
			return err
		}
		_, _, err = updateV1Alpha2Admission(ctx, s.store, a, func(auth map[string]json.RawMessage) {
			if state.committed != "" {
				auth["guardRollout"] = mustMarshal(state.committed)
			}
			auth["guardRolloutPending"] = mustMarshal(digest)
		})
		if err == nil {
			scheduleV1Alpha2Requeue(v1alpha2ImmediateRequeueDelay)
			return ErrV1Alpha2BootstrapPending
		}
		return err
	}
	// Check that selection and intent are still the ones we inspected.
	live, err := guardedService(ctx, k, "/api/v1/namespaces/"+s.ref.Namespace+"/services/"+installed.Service)
	if err != nil {
		return err
	}
	if nested(live, "metadata", "uid") != nested(svc, "metadata", "uid") || nested(live, "metadata", "resourceVersion") != nested(svc, "metadata", "resourceVersion") || !guardSelector(live, s.ref.UID) {
		return fmt.Errorf("Service changed before rolling deployment")
	}
	latest, err := s.store.Load(ctx, s.ref)
	if err != nil {
		return err
	}
	if latest.ResourceVersion() != s.ResourceVersion() {
		return ErrV1Alpha2StatusConflict
	}
	next.ProfileSecretName = installed.ProfileSecretName
	workload := asObject(dep["spec"])
	if err := setManagedUpgradeTemplate(s.ref, next, spec, workload); err != nil {
		return err
	}
	workload["minReadySeconds"] = 5
	delete(dep, "status")
	delete(asObject(dep["metadata"]), "managedFields")
	scheduleV1Alpha2Requeue(time.Second)
	return k.Put(ctx, path, dep, nil)
}
