package operator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/mrchypark/rhiza/pkg/network"
	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
)

type guardStage struct {
	// A compatible rollout changes the expected Pod image, not the original
	// Secret or the assignment that voters already opened.
	installedProfile         *V1Alpha2RuntimeProfile
	rollingTarget            *V1Alpha2RuntimeProfile
	scale                    *guardScale
	repairPreemption         *guardRepairPreemption
	Target                   V1Alpha2BeforeAckTarget
	Spec                     V1Alpha2ClusterSpec
	Deployment, DeploymentRV string
	DeploymentGen            int64
}

func (stage guardStage) isClosedAddThenRemove() bool {
	return stage.repairPreemption != nil && stage.repairPreemption.sequence == V1Alpha2RepairAddThenRemove
}

type guardWriters struct {
	kube           *Kubernetes
	profile        V1Alpha2RuntimeProfile
	sourceProfile  *V1Alpha2RuntimeProfile
	source, target guardStage
}

func parseGuardRevision(raw string) (int, bool) {
	if raw == "" {
		return 0, false
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || strconv.Itoa(n) != raw {
		return 0, false
	}
	return n, true
}

// activeGuardReplicaSet selects the single ReplicaSet matching the Deployment's
// current revision while permitting retired zero-replica ReplicaSets left behind
// by kubectl rollout restart.
func activeGuardReplicaSet(items []object, deploymentUID, depRevision string, depRev int) (object, string, error) {
	var active object
	var activeUID string
	for _, item := range items {
		if !guardOwner(item, "Deployment", deploymentUID) {
			return nil, "", fmt.Errorf("ambiguous writer ReplicaSet")
		}
		revRaw := str(nested(item, "metadata", "annotations", "deployment.kubernetes.io/revision"))
		rev, ok := parseGuardRevision(revRaw)
		if !ok || rev > depRev {
			return nil, "", fmt.Errorf("invalid writer revision")
		}
		if revRaw == depRevision {
			if activeUID != "" {
				return nil, "", fmt.Errorf("ambiguous writer ReplicaSet")
			}
			uid := str(nested(item, "metadata", "uid"))
			if uid == "" {
				return nil, "", fmt.Errorf("invalid writer revision")
			}
			active = item
			activeUID = uid
			continue
		}
		if rawSpec, rawStatus := nested(item, "spec", "replicas"), nested(item, "status", "replicas"); rawSpec == nil || number(rawSpec) != 0 || (rawStatus != nil && number(rawStatus) != 0) {
			return nil, "", fmt.Errorf("ambiguous writer ReplicaSet")
		}
	}
	if activeUID == "" {
		return nil, "", fmt.Errorf("invalid writer revision")
	}
	return active, activeUID, nil
}

func guardBootstrapVoterIDs(boot V1Alpha2BootstrapPlan) []opcontract.NodeID {
	ids := make([]opcontract.NodeID, 0, len(boot.Members))
	for _, member := range boot.Members {
		ids = append(ids, opcontract.NodeID(member.Member.ID))
	}
	slices.Sort(ids)
	return ids
}

func validGuardVoterIDs(ids []opcontract.NodeID) bool {
	if len(ids) < 3 || len(ids) > 64 {
		return false
	}
	for i, id := range ids {
		if !validRepairText(string(id), 256) || i > 0 && ids[i-1] >= id {
			return false
		}
	}
	return true
}

func guardExpectedVoterIDs(t V1Alpha2BeforeAckTarget) []opcontract.NodeID {
	if len(t.VoterIDs) != 0 {
		ids := slices.Clone(t.VoterIDs)
		slices.Sort(ids)
		return ids
	}
	return guardBootstrapVoterIDs(t.Bootstrap)
}

// Revalidate the entire inventory before fan-out. Never send a bearer to
// a second, label-only list or treat an unknown destination as a failed vote.
func (g *guardIntent) verifiedProbePods(ctx context.Context, s V1Alpha2StatusSnapshot, boot V1Alpha2BootstrapPlan) ([]object, error) {
	w, ok := g.guardChecks.(*guardWriters)
	if !ok || s.ref != w.source.Target.Ref || s.Authority() != g.sourceAuthority || !reflect.DeepEqual(boot, w.source.Target.Bootstrap) {
		return nil, fmt.Errorf("guard probe authority changed")
	}
	current, err := s.AppliedVoterIDs()
	if err != nil || !slices.Equal(current, guardExpectedVoterIDs(w.source.Target)) || !w.source.scale.matches(s) || !w.source.repairPreemption.matches(s) {
		return nil, errors.Join(fmt.Errorf("guard probe roster changed"), err)
	}
	live, err := w.verifySourceWriters(ctx, w.source)
	if err != nil {
		return nil, err
	}
	return guardProbeDestinations(g.sourcePods, live)
}

// A terminal Pod can retain its old IP. Check current process state only at
// probe boundaries: staged targets are init-gated and a sealed source need
// not be running or Ready to resume its reserved transition.
func guardProbeRunning(pod object) bool {
	_, state := guardProbeContainer(pod)
	return asObject(state["running"]) != nil
}

func guardProbeContainer(pod object) (status, state object) {
	if nested(pod, "metadata", "deletionTimestamp") != nil || nested(pod, "status", "phase") != "Running" {
		return nil, nil
	}
	main := list(nested(pod, "spec", "containers"))
	statuses := list(nested(pod, "status", "containerStatuses"))
	if len(main) == 0 || len(statuses) != len(main) {
		return nil, nil
	}
	name := str(asObject(main[0])["name"])
	if name == "" {
		return nil, nil
	}
	for _, entry := range statuses {
		cand := asObject(entry)
		if cand["name"] != name {
			continue
		}
		state = asObject(cand["state"])
		if len(state) != 1 {
			return nil, nil
		}
		return cand, state
	}
	return nil, nil
}

// Only source loss observations reach this path, after writer verification
// and (for embedded apps) arming. A restart is not proof of fencing. Keep the
// voter in the certified denominator but never send its retained IP a bearer.
func guardProbeDestinations(verified, live []object) ([]object, error) {
	if err := matchGuardProbePods(verified, live); err != nil {
		return nil, err
	}
	return slices.DeleteFunc(live, func(pod object) bool { return !guardProbeRunning(pod) }), nil
}

func guardProbeRestarting(pod object) bool {
	status, state := guardProbeContainer(pod)
	if status["ready"] != false {
		return false
	}
	// A first-start wait or an incomplete status is not a restart.
	if asObject(state["waiting"]) != nil {
		return str(nested(status, "lastState", "terminated", "containerID")) != ""
	}
	return str(nested(state, "terminated", "containerID")) != ""
}

var errGuardProbeInventoryChanged = errors.New("guard probe inventory changed")

func matchGuardProbePods(verified, live []object) error {
	invalid := errGuardProbeInventoryChanged
	if len(live) != len(verified) {
		return invalid
	}
	expected := map[string]object{}
	for _, pod := range verified {
		expected[str(nested(pod, "metadata", "uid"))] = pod
	}
	for _, pod := range live {
		uid := str(nested(pod, "metadata", "uid"))
		old := expected[uid]
		if uid == "" || old == nil || (!guardProbeRunning(pod) && !guardProbeRestarting(pod)) ||
			nested(old, "status", "podIP") != nested(pod, "status", "podIP") || podRecoveryProbePort(old) != podRecoveryProbePort(pod) ||
			!reflect.DeepEqual(nested(old, "metadata", "ownerReferences"), nested(pod, "metadata", "ownerReferences")) {
			return invalid
		}
		delete(expected, uid)
	}
	return nil
}

func (g *guardWriters) VerifyBeforeAckGuards(ctx context.Context, s V1Alpha2GuardScope) error {
	if s.Source.Owner.UID != g.source.Target.Ref.UID || s.Source.Binding.DeploymentUID != g.source.Target.Assignment.DeploymentUID ||
		s.SourceBinding != g.source.Target.Assignment.PhysicalBinding || s.Target != g.target.Target.Ref || s.TargetAssignment != g.target.Target.Assignment {
		return fmt.Errorf("writer scope differs from recovery request")
	}
	if _, err := g.verifySourceWriters(ctx, g.source); err != nil {
		return err
	}
	if _, err := g.verifyWriters(ctx, g.target); err != nil {
		return err
	}
	return nil
}

func (g *guardWriters) verifyWriters(ctx context.Context, stage guardStage) ([]object, error) {
	return g.verifyWritersMode(ctx, stage, false)
}

func (g *guardWriters) verifySourceWriters(ctx context.Context, stage guardStage) ([]object, error) {
	return g.verifyWritersMode(ctx, stage, true)
}

// Guarded assignments keep the immutable image/template/profile and an active
// ReplicaSet matching the Deployment revision (zero-replica retired
// ReplicaSets from kubectl rollout restart are permitted). Target verification
// requires the exact certified roster; source verification also tolerates
// deleted voters and unstarted Init-gated Deployment replacement Pods so
// scaling and GuardOnly DR remain live.
func (g *guardWriters) verifyWritersMode(ctx context.Context, stage guardStage, allowSourceReplacements bool) ([]object, error) {
	k, p := g.kube, g.profile
	if allowSourceReplacements && g.sourceProfile != nil {
		p = *g.sourceProfile
	}
	t := stage.Target
	ref := t.Ref
	if err := validateGuardWorkload(stage.Spec, p); err != nil {
		return nil, err
	}
	expectedIDs := guardExpectedVoterIDs(t)
	if !guardWriterSpecReplicasValid(stage.Spec.Replicas) || len(expectedIDs) < 3 || len(expectedIDs) > 64 || len(t.Bootstrap.Members) < 3 {
		return nil, fmt.Errorf("writer count differs from certified roster")
	}
	for i, id := range expectedIDs {
		if !validRepairText(string(id), 256) || i > 0 && expectedIDs[i-1] >= id {
			return nil, fmt.Errorf("invalid certified voter roster")
		}
	}
	installedProfile := p
	if allowSourceReplacements && stage.installedProfile != nil {
		installedProfile = *stage.installedProfile
	}
	plan, boot, err := buildV1Alpha2RuntimePlan(ref, stage.Spec.LogicalID, t.Assignment.DeploymentUID, installedProfile, t.Bootstrap.Members, stage.Spec.SeedSource != nil)
	if err != nil || plan != t.Assignment || !reflect.DeepEqual(boot, t.Bootstrap) {
		return nil, fmt.Errorf("unverified guard genesis")
	}
	var secret struct {
		Immutable bool
		Metadata  v1alpha2BootstrapMetadata
		Data      map[string][]byte
	}
	if err := k.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/secrets/"+p.ProfileSecretName, &secret); err != nil {
		return nil, err
	}
	installed, err := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(secret.Data[runtimeProfileKey(stage.Spec.RuntimeProfileRef)]))
	if err != nil || !secret.Immutable || secret.Metadata.Name != p.ProfileSecretName || secret.Metadata.Namespace != ref.Namespace || secret.Metadata.UID == "" || secret.Metadata.DeletionTimestamp != nil || !reflect.DeepEqual(installed, installedProfile) {
		return nil, fmt.Errorf("writer profile Secret changed")
	}
	var dep object
	base := "/apis/apps/v1/namespaces/" + ref.Namespace
	if err := k.Get(ctx, base+"/deployments/"+stage.Deployment, &dep); err != nil {
		return nil, err
	}
	rawReplicas := nested(dep, "spec", "replicas")
	depReplicas := number(rawReplicas)
	replicasOK := stage.matchesDeployment(len(expectedIDs), depReplicas) ||
		(allowSourceReplacements && rawReplicas != nil && (depReplicas == 0 || (stage.isClosedAddThenRemove() && depReplicas == int64(len(expectedIDs)+1))))
	depRevision := str(nested(dep, "metadata", "annotations", "deployment.kubernetes.io/revision"))
	depRev, depRevOK := parseGuardRevision(depRevision)
	if !guardOwner(dep, "RhizaCluster", ref.UID) || str(nested(dep, "metadata", "uid")) != plan.DeploymentUID || number(nested(dep, "metadata", "generation")) < 1 ||
		!depRevOK || !replicasOK {
		return nil, fmt.Errorf("unverified writer deployment history")
	}
	template, err := guardWriterTemplate(ref, p, stage.Spec)
	if err != nil {
		return nil, err
	}
	var previous object
	if allowSourceReplacements && stage.rollingTarget != nil {
		next := stage.Spec
		next.Workload.PodTemplate = *stage.rollingTarget.CommittedPodTemplate
		candidate, err := guardWriterTemplate(ref, *stage.rollingTarget, next)
		if err != nil {
			return nil, err
		}
		// During an authorized rollout the current revision may already
		// contain the new application. A second active ReplicaSet must
		// still match the previously committed revision, never a third.
		if checkGuardPod(asObject(nested(dep, "spec", "template", "spec")), candidate) == nil {
			previous, template = template, candidate
		}
	}
	if err := checkGuardPod(asObject(nested(dep, "spec", "template", "spec")), template); err != nil {
		return nil, err
	}
	selector := "?labelSelector=" + url.QueryEscape(guardClusterLabel+"="+ref.UID)
	var sets struct {
		Metadata struct{ Continue string }
		Items    []object
	}
	if err := k.Get(ctx, base+"/replicasets"+selector, &sets); err != nil {
		return nil, err
	}
	if sets.Metadata.Continue != "" || len(sets.Items) == 0 {
		return nil, fmt.Errorf("ambiguous writer ReplicaSet")
	}
	items, previousUID, err := separateRollingReplicaSet(sets.Items, plan.DeploymentUID, depRev, previous)
	if err != nil {
		return nil, err
	}
	rs, rsUID, err := activeGuardReplicaSet(items, plan.DeploymentUID, depRevision, depRev)
	if err != nil {
		return nil, err
	}
	if err := checkGuardPod(asObject(nested(rs, "spec", "template", "spec")), template); err != nil {
		return nil, err
	}
	var pods struct {
		Metadata struct{ Continue string }
		Items    []object
	}
	if err := k.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/pods"+selector, &pods); err != nil {
		return nil, err
	}
	learnerID, hasLearner := stage.scale.enrolledLearner(expectedIDs)
	maxPods := len(expectedIDs)
	if hasLearner || (allowSourceReplacements && (stage.isClosedAddThenRemove() || (stage.scale != nil && stage.scale.step.To > stage.scale.step.From))) {
		maxPods++
	}
	if pods.Metadata.Continue != "" || (!allowSourceReplacements && len(pods.Items) != maxPods) {
		return nil, fmt.Errorf("writer inventory incomplete")
	}
	roster := make(map[opcontract.NodeID]bool, len(expectedIDs))
	for _, id := range expectedIDs {
		roster[id] = true
	}
	voters := make([]object, 0, len(expectedIDs))
	seenLearner := false
	livePods := 0
	for _, pod := range pods.Items {
		expectedOwner, expectedTemplate := rsUID, template
		if previousUID != "" && guardOwnerRefsOnly(pod, "ReplicaSet", previousUID) {
			expectedOwner, expectedTemplate = previousUID, previous
		}
		uid := str(nested(pod, "metadata", "uid"))
		ip := net.ParseIP(str(nested(pod, "status", "podIP")))
		nodeID, idErr := opcontract.ManagedNodeID(uid)
		id := opcontract.NodeID(nodeID)
		isVoter := roster[id]
		isLearner := hasLearner && id == learnerID && !seenLearner
		labelsOK := str(nested(pod, "metadata", "labels", guardGenerationLabel)) == "0" && str(nested(pod, "metadata", "labels", guardClusterLabel)) == ref.UID
		ownerRefsOK := guardOwnerRefsOnly(pod, "ReplicaSet", expectedOwner) && labelsOK
		ownerOK := guardOwner(pod, "ReplicaSet", expectedOwner) && labelsOK
		isClosedReplacement := stage.repairPreemption != nil && idErr == nil && uid == stage.repairPreemption.replacementUID && id == stage.repairPreemption.replacementNode
		phase := str(nested(pod, "status", "phase"))
		terminatingOrTerminal := nested(pod, "metadata", "deletionTimestamp") != nil || phase == "Failed" || phase == "Succeeded"
		if allowSourceReplacements && idErr == nil && ownerRefsOK && terminatingOrTerminal && (isVoter || isLearner || isClosedReplacement || !guardMainContainerStarted(pod)) {
			if err := checkGuardPod(asObject(pod["spec"]), expectedTemplate); err != nil {
				return nil, err
			}
			if isVoter {
				delete(roster, id)
			} else if isLearner {
				seenLearner = true
			}
			continue
		}
		livePods++
		if allowSourceReplacements && livePods > maxPods {
			return nil, fmt.Errorf("writer inventory incomplete")
		}
		if allowSourceReplacements && idErr == nil && ownerRefsOK && isVoter && phase == "Unknown" {
			if err := checkGuardPod(asObject(pod["spec"]), expectedTemplate); err != nil {
				return nil, err
			}
			delete(roster, id)
			continue
		}
		if allowSourceReplacements && idErr == nil && ownerOK && ((!isVoter && !isLearner && (!guardMainContainerStarted(pod) || isClosedReplacement)) || isLearner) {
			if err := checkGuardPod(asObject(pod["spec"]), expectedTemplate); err != nil {
				return nil, err
			}
			if isLearner {
				seenLearner = true
			}
			if (isClosedReplacement || isLearner) && ip != nil && ip.IsGlobalUnicast() && (guardProbeRunning(pod) || guardProbeRestarting(pod)) {
				voters = append(voters, pod)
			}
			continue
		}
		if idErr != nil || ip == nil || !ip.IsGlobalUnicast() || (!isVoter && !isLearner) || !ownerOK {
			return nil, fmt.Errorf("unknown or replaced writer")
		}
		if err := checkGuardPod(asObject(pod["spec"]), expectedTemplate); err != nil {
			return nil, err
		}
		if isVoter {
			delete(roster, id)
			voters = append(voters, pod)
		} else {
			seenLearner = true
		}
	}
	if !allowSourceReplacements && len(roster) != 0 {
		return nil, fmt.Errorf("certified writer inventory incomplete")
	}
	return voters, nil
}

func guardWriterTemplate(ref V1Alpha2ClusterRef, p V1Alpha2RuntimeProfile, spec V1Alpha2ClusterSpec) (object, error) {
	expected, err := V1Alpha2ManagedSQLPodSpec(ref, p, spec.Workload.PodTemplate.Spec.Containers, runtimeProfileKey(spec.RuntimeProfileRef))
	if err != nil {
		return nil, err
	}
	if err := ApplyV1Alpha2PodTemplate(expected, spec.Workload.PodTemplate); err != nil {
		return nil, err
	}
	var template object
	if err := decodeV1Alpha2(mustMarshal(expected), &template); err != nil {
		return nil, err
	}
	return template, nil
}

func guardMainContainerStarted(pod object) bool {
	phase := str(nested(pod, "status", "phase"))
	if phase != "Pending" && phase != "Failed" {
		return true
	}
	for _, raw := range list(nested(pod, "status", "containerStatuses")) {
		cs := asObject(raw)
		if started, _ := cs["started"].(bool); started {
			return true
		}
		state := asObject(cs["state"])
		if asObject(state["running"]) != nil || asObject(state["terminated"]) != nil || str(nested(cs, "lastState", "terminated", "containerID")) != "" {
			return true
		}
	}
	return false
}

// A pending CR /scale proposal is not certified membership. Recovery follows
// the certified roster and the actual Deployment replica count instead.
func guardWriterSpecReplicasValid(specReplicas *int32) bool {
	return specReplicas != nil && *specReplicas >= 3 && *specReplicas <= 64
}

func guardWriterDeploymentMatches(specReplicas *int32, certified int, deploymentReplicas int64) bool {
	return guardWriterSpecReplicasValid(specReplicas) && certified >= 3 && certified <= 64 && deploymentReplicas == int64(certified)
}

func guardOwnerRefsOnly(obj object, kind, uid string) bool {
	refs := list(nested(obj, "metadata", "ownerReferences"))
	if len(refs) != 1 || uid == "" {
		return false
	}
	ref := asObject(refs[0])
	return ref["kind"] == kind && ref["uid"] == uid && ref["controller"] == true
}

func guardOwner(obj object, kind, uid string) bool {
	return nested(obj, "metadata", "deletionTimestamp") == nil && guardOwnerRefsOnly(obj, kind, uid)
}

func checkGuardPod(live, expected object) error {
	if live["serviceAccountName"] != V1Alpha2ManagedHostServiceAccount || len(list(live["ephemeralContainers"])) != 0 {
		return fmt.Errorf("unsupported writer pod")
	}
	for _, expectedVolume := range list(expected["volumes"]) {
		want := asObject(expectedVolume)
		if want["name"] != V1Alpha2ManagedRuntimeProfileVolume {
			continue
		}
		found := false
		for _, entry := range list(live["volumes"]) {
			volume := asObject(entry)
			if volume["name"] == want["name"] {
				if found || !sameJSON(mustMarshal(volume), mustMarshal(want)) {
					return fmt.Errorf("writer Secret projection differs")
				}
				found = true
			}
		}
		if !found {
			return fmt.Errorf("writer Secret projection missing")
		}
	}
	for _, key := range []string{"initContainers", "containers"} {
		got, want := list(live[key]), list(expected[key])
		if len(got) != len(want) || len(want) == 0 {
			return fmt.Errorf("mixed writer containers")
		}
		for i, entry := range got {
			c, w := asObject(entry), asObject(want[i])
			// Legacy writers without a hook remain eligible for DR, never a
			// rolling upgrade. No application-defined hook is accepted.
			if len(list(c["envFrom"])) != 0 || c["workingDir"] != nil || c["lifecycle"] != nil &&
				(key != "containers" || i != 0 || w["lifecycle"] == nil || !sameJSON(mustMarshal(c["lifecycle"]), mustMarshal(guardDrainHook()))) {
				return fmt.Errorf("unverified writer environment")
			}
			var mounts []any
			for _, entry := range list(c["volumeMounts"]) {
				mount := asObject(entry)
				if strings.HasPrefix(str(mount["name"]), "kube-api-access-") && mount["mountPath"] == "/var/run/secrets/kubernetes.io/serviceaccount" && mount["readOnly"] == true {
					continue
				}
				mounts = append(mounts, entry)
			}
			if !sameJSON(mustMarshal(mounts), mustMarshal(w["volumeMounts"])) {
				return fmt.Errorf("writer mounts changed")
			}
			if key == "containers" && !sameJSON(mustMarshal(c["ports"]), mustMarshal(w["ports"])) {
				return fmt.Errorf("writer ports changed")
			}
			if key == "containers" && nested(w, "readinessProbe", "httpGet") != nil {
				if !embeddedReadinessJSONEqual(mustMarshal(c["readinessProbe"]), mustMarshal(w["readinessProbe"])) {
					return fmt.Errorf("writer application probe changed")
				}
			}
			for _, field := range []string{"name", "image", "args", "command", "env"} {
				if field == "env" && key == "containers" && embeddedEnvironmentJSONEqual(mustMarshal(c[field]), mustMarshal(w[field])) {
					continue
				}
				if !sameJSON(mustMarshal(c[field]), mustMarshal(w[field])) {
					return fmt.Errorf("writer %s changed", field)
				}
			}
		}
	}
	return nil
}

func guardTargetReady(ctx context.Context, pods []object, t V1Alpha2BeforeAckTarget, token string, tip uint64) error {
	return checkGuardTargetReady(ctx, pods, t, token, tip, defaultV1Alpha2RecoveryProbe(guardHTTPClient()))
}

func checkGuardTargetReady(ctx context.Context, pods []object, t V1Alpha2BeforeAckTarget, token string, tip uint64, probe V1Alpha2ProbeFunc) error {
	if tip == 0 {
		return ErrV1Alpha2BootstrapPending
	}
	return checkGuardVoters(ctx, pods, t, token, tip, probe)
}

func checkGuardVoters(ctx context.Context, pods []object, t V1Alpha2BeforeAckTarget, token string, tip uint64, probe V1Alpha2ProbeFunc) error {
	expectedIDs := guardExpectedVoterIDs(t)
	if guardVersionFor(t.Bootstrap.Durability) == "" || len(pods) < 3 || len(pods) != len(expectedIDs) {
		return ErrV1Alpha2BootstrapPending
	}
	requireMembership := len(t.VoterIDs) != 0
	var peerPort int
	if requireMembership {
		if len(t.Bootstrap.Members) == 0 {
			return ErrV1Alpha2BootstrapPending
		}
		u, err := url.Parse(t.Bootstrap.Members[0].Member.PeerURL)
		if err != nil {
			return ErrV1Alpha2BootstrapPending
		}
		_, port, err := net.SplitHostPort(u.Host)
		if err != nil {
			return ErrV1Alpha2BootstrapPending
		}
		peerPort, err = strconv.Atoi(port)
		if err != nil {
			return ErrV1Alpha2BootstrapPending
		}
	}
	for _, pod := range pods {
		if !guardProbeRunning(pod) {
			return ErrV1Alpha2BootstrapPending
		}
	}
	podURLs := make(map[string]string, len(pods))
	for _, pod := range pods {
		id, err := opcontract.ManagedNodeID(str(nested(pod, "metadata", "uid")))
		if err != nil {
			return err
		}
		ip := net.ParseIP(str(nested(pod, "status", "podIP")))
		if requireMembership && (ip == nil || !ip.IsGlobalUnicast()) {
			return ErrV1Alpha2BootstrapPending
		}
		podURLs[string(id)] = "quic://" + net.JoinHostPort(ip.String(), strconv.Itoa(peerPort))
	}
	type voterProbeResult struct {
		status network.VoterRecoveryStatus
		ok     bool
	}
	results := make([]voterProbeResult, len(pods))
	var wg sync.WaitGroup
	for i, pod := range pods {
		wg.Add(1)
		go func(idx int, p object) {
			defer wg.Done()
			id, _ := opcontract.ManagedNodeID(str(nested(p, "metadata", "uid")))
			st, ok := probe(ctx, p, t.Bootstrap.ClusterID, id, token)
			results[idx] = voterProbeResult{status: st, ok: ok}
		}(i, pod)
	}
	wg.Wait()
	var confirmedConfig uint64
	var confirmedMembers []network.VoterRecoveryMember
	for _, r := range results {
		status, ok := r.status, r.ok
		if !ok || !status.Ready || !status.Quorum || status.Durability != string(t.Bootstrap.Durability) || status.AppliedTip < tip || status.CertifiedTip < tip {
			return ErrV1Alpha2BootstrapPending
		}
		if requireMembership {
			if status.ConfigID == 0 || len(status.Members) != len(expectedIDs) || confirmedConfig != 0 && status.ConfigID != confirmedConfig || confirmedMembers != nil && !reflect.DeepEqual(status.Members, confirmedMembers) {
				return ErrV1Alpha2BootstrapPending
			}
			confirmedConfig, confirmedMembers = status.ConfigID, status.Members
		}
	}
	if requireMembership {
		expected := make(map[string]bool, len(expectedIDs))
		for _, id := range expectedIDs {
			expected[string(id)] = true
		}
		seen := make(map[string]bool, len(confirmedMembers))
		for _, member := range confirmedMembers {
			if !expected[member.NodeID] || seen[member.NodeID] || podURLs[member.NodeID] == "" || podURLs[member.NodeID] != member.PeerURL {
				return ErrV1Alpha2BootstrapPending
			}
			seen[member.NodeID] = true
		}
		if len(seen) != len(expected) {
			return ErrV1Alpha2BootstrapPending
		}
	}
	return nil
}
