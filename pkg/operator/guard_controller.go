package operator

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"time"

	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
)

const (
	guardArmed         = "rhiza.mrchypark.dev/embedded-guard-armed"
	guardSuspect       = "rhiza.mrchypark.dev/quorum-lost-since"
	guardSource        = "rhiza.mrchypark.dev/recovery-source"
	guardManualRecover = "rhiza.mrchypark.dev/recover-source-uid"
)

// Direct Pod requests carry a bearer; never delegate routing to HTTP_PROXY.
var guardTransport = &http.Transport{
	MaxIdleConns:        64,
	MaxIdleConnsPerHost: 4,
	IdleConnTimeout:     30 * time.Second,
}

func guardHTTPClient() *http.Client {
	return &http.Client{Timeout: operatorTimeouts().HTTPTimeout, Transport: guardTransport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func guardBucket(ctx context.Context, p V1Alpha2RuntimeProfile) (*opcontract.MeteredBucket, error) {
	c := p.Storage
	return opcontract.NewBucketWithoutProvisioning(ctx, opcontract.Config{
		Provider: opcontract.Provider(c.ObjStoreProvider), Endpoint: c.ObjStoreEndpoint, Bucket: c.ObjStoreBucket, Region: c.ObjStoreRegion,
		Insecure: c.ObjStoreInsecure, MaxRetries: c.ObjStoreRetries, AccessKey: c.ObjStoreAccessKey, SecretKey: c.ObjStoreSecretKey, SessionToken: c.ObjStoreSessionToken,
		ServiceAccount: c.ObjStoreServiceAccount, AzureTenantID: c.ObjStoreAzureTenantID, AzureClientID: c.ObjStoreAzureClientID,
		AzureClientSecret: c.ObjStoreAzureClientSecret, AzureStorageAccount: c.ObjStoreAzureStorageAccount, AzureStorageAccountKey: c.ObjStoreAzureStorageAccountKey,
		AzureConnectionString: c.ObjStoreAzureConnectionString, AzureUserAssignedID: c.ObjStoreAzureUserAssignedID})
}

func guardedService(ctx context.Context, k *Kubernetes, path string) (object, error) {
	var svc object
	if err := k.Get(ctx, path, &svc); err != nil {
		return nil, err
	}
	if svc["kind"] != "Service" || svc["apiVersion"] != "v1" || nested(svc, "metadata", "deletionTimestamp") != nil ||
		str(nested(svc, "metadata", "namespace")) != k.Namespace || str(nested(svc, "metadata", "uid")) == "" || str(nested(svc, "metadata", "resourceVersion")) == "" ||
		nested(svc, "spec", "publishNotReadyAddresses") == true || nested(svc, "spec", "type") == "ExternalName" || len(list(nested(svc, "metadata", "ownerReferences"))) != 0 {
		return nil, fmt.Errorf("recovery requires a stable independent Service")
	}
	return svc, nil
}

func guardSelector(svc object, uid string) bool {
	sel := asObject(nested(svc, "spec", "selector"))
	return len(sel) == 2 && sel[guardClusterLabel] == uid && sel[guardGenerationLabel] == "0"
}

// Only the selector is changed at cutover. Verify the existing Service
// routes to the application's HTTP listener, not a peer or management port.
func validateGuardService(svc object, name string, app V1Alpha2Container, peerPort int) error {
	ports := list(nested(svc, "spec", "ports"))
	if nested(svc, "metadata", "name") != name || len(ports) == 0 {
		return fmt.Errorf("invalid guarded application Service")
	}
	want := managedHTTPPort(app)
	matched := false
	for _, raw := range ports {
		port := asObject(raw)
		if proto := port["protocol"]; proto != nil && proto != "TCP" {
			return fmt.Errorf("guarded application Service must use TCP")
		}
		svcPort, ok := port["port"].(float64)
		if !ok || svcPort != float64(int(svcPort)) || svcPort < 1 || svcPort > 65535 {
			return fmt.Errorf("invalid guarded application Service port")
		}
		target := port["targetPort"]
		if target == nil {
			target = svcPort
		}
		if target == "peer-quic" || (peerPort > 0 && target == float64(peerPort)) {
			return fmt.Errorf("guarded Service must not target peer port")
		}
		if targetName, ok := target.(string); ok && peerPort > 0 {
			for _, p := range app.Ports {
				if p.Name == targetName && int(p.ContainerPort) == peerPort {
					return fmt.Errorf("guarded Service must not target peer port")
				}
			}
		}
		if target == float64(want) {
			matched = true
			continue
		}
		if target == "http" {
			for _, p := range app.Ports {
				if p.Name == "http" && p.ContainerPort == want {
					matched = true
					break
				}
			}
		}
	}
	if !matched {
		return fmt.Errorf("guarded Service does not target application HTTP")
	}
	return nil
}

func embeddedGuardPodsReady(pods []object) bool {
	for _, pod := range pods {
		ready := false
		for _, entry := range list(nested(pod, "status", "conditions")) {
			condition := asObject(entry)
			if condition["type"] == "Ready" {
				if ready || condition["status"] != "True" {
					return false
				}
				ready = true
			}
		}
		if !ready {
			return false
		}
	}
	return len(pods) > 0
}

func armEmbeddedGuard(ctx context.Context, ann object, stamp string, pods []object, t V1Alpha2BeforeAckTarget, token string, probe V1Alpha2ProbeFunc) error {
	if !embeddedGuardPodsReady(pods) {
		return ErrV1Alpha2BootstrapPending
	}
	if err := checkGuardVoters(ctx, pods, t, token, 0, probe); err != nil {
		return err
	}
	delete(ann, guardSource)
	delete(ann, guardSuspect)
	ann[guardArmed] = stamp
	return nil
}

func sameBootstrapRoster(members []V1Alpha2BootstrapMember, applied []opcontract.NodeID) bool {
	if len(members) != len(applied) {
		return false
	}
	want := make([]opcontract.NodeID, len(members))
	for i, m := range members {
		want[i] = m.Member.ID
	}
	slices.Sort(want)
	return slices.Equal(want, applied)
}

func guardSourceStage(s V1Alpha2StatusSnapshot, spec V1Alpha2ClusterSpec, p V1Alpha2RuntimeProfile) (guardStage, error) {
	init, err := parseV1Alpha2ApplicationInit(s)
	if err != nil {
		return guardStage{}, err
	}
	boot, err := s.BootstrapPlan()
	if err != nil {
		return guardStage{}, err
	}
	var voterIDs []opcontract.NodeID
	if s.ScaledVoterRoster() {
		voterIDs, err = s.AppliedVoterIDs()
		if err != nil {
			return guardStage{}, err
		}
	} else if applied, appliedErr := s.AppliedVoterIDs(); appliedErr == nil && len(applied) >= 3 && !sameBootstrapRoster(boot.Members, applied) {
		voterIDs = applied
	}
	name, err := V1Alpha2GenesisDeploymentName(s.ref.UID)
	if err != nil {
		return guardStage{}, err
	}
	scale, err := guardScaleState(s)
	if err != nil {
		return guardStage{}, err
	}
	repairPreemption, err := guardRepairPreemptionState(s)
	if err != nil {
		return guardStage{}, err
	}
	return guardStage{
		scale:            scale,
		repairPreemption: repairPreemption,
		Target:           V1Alpha2BeforeAckTarget{Ref: s.ref, Assignment: init.Plan, Bootstrap: boot, StorageRoot: p.Storage.ObjStorePrefix, VoterIDs: voterIDs},
		Spec:             spec,
		Deployment:       name,
	}, nil
}

// GuardServiceRecoveryActive reads the guarded Service intent without
// admitting a scale proposal. The Host has only this read permission; a
// missing/unreadable Service fails closed.
func GuardServiceRecoveryActive(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, service string) (bool, error) {
	if service == "" {
		return false, nil
	}
	if kube == nil || kube.Namespace != ref.Namespace || !validNamespace(ref.Namespace) {
		return false, fmt.Errorf("guard recovery Service client unavailable")
	}
	path := "/api/v1/namespaces/" + ref.Namespace + "/services/" + url.PathEscape(service)
	var svc object
	if err := kube.Get(ctx, path, &svc); err != nil {
		return false, err
	}
	if svc["apiVersion"] != "v1" || svc["kind"] != "Service" || str(nested(svc, "metadata", "name")) != service || str(nested(svc, "metadata", "namespace")) != ref.Namespace || str(nested(svc, "metadata", "uid")) == "" || nested(svc, "metadata", "deletionTimestamp") != nil {
		return false, fmt.Errorf("guard recovery Service identity changed")
	}
	annotations := asObject(nested(svc, "metadata", "annotations"))
	return !guardSelector(svc, ref.UID) || annotations[guardSuspect] != nil, nil
}

func guardRecoveryActive(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, p V1Alpha2RuntimeProfile) (bool, error) {
	if !p.HasGuardProfile() {
		return false, nil
	}
	svc, err := guardedService(ctx, k, "/api/v1/namespaces/"+ref.Namespace+"/services/"+p.Service)
	if err != nil {
		return false, err
	}
	annotations := asObject(nested(svc, "metadata", "annotations"))
	return annotations[guardSuspect] != nil, nil
}

type guardChecks interface {
	V1Alpha2GuardVerifier
	verifyActivationAccess(context.Context) error
	verifyTargetHostLiveAccess(context.Context) error
}

// The reservation retains the original Service identity across reconciliation.
// A replacement may explicitly adopt a verified seal, never initiate that seal.
type guardIntent struct {
	rollout      guardRollout
	graphIndexes []opcontract.GraphNodePropertyIndex
	archiveCodec string
	sourcePods   []object
	guardChecks
	version                    string
	upgradeDigest              string
	liveUpgrade                bool
	manualRecover              bool
	kube                       *Kubernetes
	reservedTarget             string
	path, uid, rv, originalUID string
	sourceSpec                 json.RawMessage
	sourceAuthority            V1Alpha2AuthorityView
}

func (g *guardIntent) bind(svc object, ref V1Alpha2ClusterRef, transition json.RawMessage) error {
	g.uid = str(nested(svc, "metadata", "uid"))
	g.rv = str(nested(svc, "metadata", "resourceVersion"))
	g.originalUID = g.uid
	if hasV1Alpha2Transition(transition) {
		var saved struct {
			GuardVersion                string
			Durability                  string
			AcceptedUnpublishedTailLoss bool
			ServiceUID                  string
			TargetClusterUID            string
		}
		if json.Unmarshal(transition, &saved) != nil || saved.ServiceUID == "" || saved.TargetClusterUID == "" {
			return fmt.Errorf("missing guarded Service reservation")
		}
		if g.version == AsyncVersion {
			if saved.GuardVersion != g.version || saved.Durability != "async" || !saved.AcceptedUnpublishedTailLoss {
				return fmt.Errorf("missing Async loss acceptance or guard binding")
			}
		} else if saved.GuardVersion != "" || saved.Durability != "" || saved.AcceptedUnpublishedTailLoss {
			return fmt.Errorf("reserved guard version mismatch")
		}
		if saved.ServiceUID != g.uid {
			if str(nested(svc, "metadata", "annotations", guardManualRecover)) != ref.UID {
				return fmt.Errorf("recovery Service changed before completion")
			}
		}
		g.originalUID = saved.ServiceUID
		g.reservedTarget = saved.TargetClusterUID
	}
	return nil
}

func (g *guardIntent) requestID(ref V1Alpha2ClusterRef) string {
	if g.liveUpgrade {
		return hashJSON([]string{g.version, g.originalUID, ref.UID, guardLiveBlueGreen, g.upgradeDigest})
	}
	if g.upgradeDigest != "" {
		return hashJSON([]string{g.version, g.originalUID, ref.UID, "bluegreen", g.upgradeDigest})
	}
	return hashJSON([]string{g.version, g.originalUID, ref.UID})
}

// These are point-in-time checks. Service, status and archive CAS operations
// do not form one transaction. Never erase a reservation on a failed check.
func (g *guardIntent) check(ctx context.Context, a V1Alpha2AdmissionSnapshot) error {
	if g.upgradeDigest != "" {
		strategy, err := guardDeploymentStrategy(a.status)
		if err != nil || strategy == guardRolling || (strategy == guardLiveBlueGreen) != g.liveUpgrade {
			return fmt.Errorf("upgrade strategy changed before seal")
		}
	}
	rollout, err := readGuardRollout(a.status)
	if err != nil || rollout != g.rollout || g.uid != g.originalUID || g.sourceAuthority != a.Authority() || !sameJSON(g.sourceSpec, a.status.object["spec"]) {
		return fmt.Errorf("source or Service replaced before seal")
	}
	live, err := guardedService(ctx, g.kube, g.path)
	if err != nil {
		return err
	}
	if str(nested(live, "metadata", "uid")) != g.uid || str(nested(live, "metadata", "resourceVersion")) != g.rv ||
		!guardSelector(live, a.status.ref.UID) {
		return fmt.Errorf("recovery Service or intent changed before seal")
	}
	return nil
}

func clearGuardClock(ctx context.Context, k *Kubernetes, path string, svc object) error {
	annotations := asObject(nested(svc, "metadata", "annotations"))
	if annotations[guardSuspect] == nil {
		return nil
	}
	// Refresh the resourceVersion after a potentially long rehearsal. Preserve
	// concurrent edits and never clear a newer incident or a replacement.
	live, err := guardedService(ctx, k, path)
	if err != nil {
		return err
	}
	current := asObject(nested(live, "metadata", "annotations"))
	if nested(live, "metadata", "uid") != nested(svc, "metadata", "uid") ||
		current[guardSuspect] != annotations[guardSuspect] || current[guardSource] != annotations[guardSource] {
		return fmt.Errorf("recovery incident changed")
	}
	delete(current, guardSuspect)
	delete(current, guardSource)
	return k.Put(ctx, path, live, nil)
}

// clearGuardClockWhenDisabled removes any leftover quorum-lost-since annotation
// when automaticRecovery is OFF so switching from A/B to OFF cannot leave a
// stale clock blocking replacement Pods on closed-candidate-blocked.
func clearGuardClockWhenDisabled(ctx context.Context, k *Kubernetes, path string, svc object) (bool, error) {
	if asObject(nested(svc, "metadata", "annotations"))[guardSuspect] == nil {
		return false, nil
	}
	if err := clearGuardClock(ctx, k, path, svc); err != nil {
		return false, err
	}
	return true, nil
}

func handleGuardQuorumAssessment(
	ctx context.Context,
	k *Kubernetes,
	ref V1Alpha2ClusterRef,
	path string,
	svc object,
	annotations object,
	policy AutoPolicy,
	graceSource string,
	now, since time.Time,
	h V1Alpha2QuorumHealth,
	assessErr error,
) (bool, time.Time, error) {
	if assessErr != nil {
		if errors.Is(assessErr, errGuardProbeContradictsLoss) && annotations[guardSuspect] != nil {
			prev := str(annotations[guardSuspect])
			if clearErr := clearGuardClock(ctx, k, path, svc); clearErr != nil {
				if isAPIConflict(clearErr) {
					scheduleV1Alpha2Requeue(v1alpha2ImmediateRequeueDelay)
				}
				return false, time.Time{}, errors.Join(assessErr, clearErr)
			}
			logGuardPhase("quorum_suspect_reset", ref, "", "previous_since=%s voters=%d reachable=%d quorum=%t reason=probe_contradicts_loss",
				prev, h.Voters, h.Reachable, h.QuorumVerified)
			return false, time.Time{}, nil
		}
		return false, time.Time{}, assessErr
	}
	if h.Decision != AutoRecover {
		if h.Decision == AutoSuspect && (since.IsZero() || since.After(now)) {
			deadline := now.Add(time.Duration(policy.FailureGraceSeconds) * time.Second)
			annotations[guardSuspect] = now.Format(time.RFC3339Nano)
			annotations[guardSource] = ref.UID
			if err := k.Put(ctx, path, svc, nil); err != nil {
				return false, time.Time{}, err
			}
			logGuardPhase("quorum_suspect_started", ref, "", "since=%s grace_seconds=%d grace_source=%s deadline=%s voters=%d reachable=%d quorum=%t reason=%s",
				now.Format(time.RFC3339Nano), policy.FailureGraceSeconds, graceSource, deadline.Format(time.RFC3339Nano), h.Voters, h.Reachable, h.QuorumVerified, h.Reason)
			scheduleV1Alpha2Requeue(time.Until(deadline))
			return false, time.Time{}, nil
		} else if h.Decision != AutoSuspect && annotations[guardSuspect] != nil {
			prev := str(annotations[guardSuspect])
			if err := clearGuardClock(ctx, k, path, svc); err != nil {
				if isAPIConflict(err) {
					scheduleV1Alpha2Requeue(v1alpha2ImmediateRequeueDelay)
				}
				return false, time.Time{}, err
			}
			logGuardPhase("quorum_suspect_reset", ref, "", "previous_since=%s voters=%d reachable=%d quorum=%t reason=%s",
				prev, h.Voters, h.Reachable, h.QuorumVerified, h.Reason)
			return false, time.Time{}, nil
		} else {
			if h.Decision == AutoSuspect && !since.IsZero() {
				deadline := since.Add(time.Duration(policy.FailureGraceSeconds) * time.Second)
				scheduleV1Alpha2Requeue(time.Until(deadline))
			}
			return false, time.Time{}, nil
		}
	}
	if since.IsZero() {
		since = now
	}
	logGuardPhase("grace_expired", ref, "", "since=%s grace_seconds=%d grace_source=%s elapsed_ms=%d voters=%d reachable=%d quorum=%t reason=%s",
		since.Format(time.RFC3339Nano), policy.FailureGraceSeconds, graceSource, now.Sub(since).Milliseconds(), h.Voters, h.Reachable, h.QuorumVerified, h.Reason)
	return true, since, nil
}

func reconcileGuardSourceDeploymentReplicas(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, stage guardStage) (bool, error) {
	expectedIDs := guardExpectedVoterIDs(stage.Target)
	if len(expectedIDs) < 3 || len(expectedIDs) > 64 {
		return false, nil
	}
	depPath := "/apis/apps/v1/namespaces/" + ref.Namespace + "/deployments/" + stage.Deployment
	var dep object
	if err := k.Get(ctx, depPath, &dep); err != nil {
		return false, err
	}
	if !guardOwner(dep, "RhizaCluster", ref.UID) ||
		str(nested(dep, "metadata", "uid")) != stage.Target.Assignment.DeploymentUID ||
		nested(dep, "metadata", "deletionTimestamp") != nil ||
		number(nested(dep, "metadata", "generation")) < 1 {
		return false, nil
	}
	if _, ok := parseGuardRevision(str(nested(dep, "metadata", "annotations", "deployment.kubernetes.io/revision"))); !ok {
		return false, nil
	}
	rawReplicas := nested(dep, "spec", "replicas")
	depReplicas := number(rawReplicas)
	if rawReplicas == nil || depReplicas <= 0 || stage.matchesDeployment(len(expectedIDs), depReplicas) {
		return false, nil
	}
	if _, hasLearner := stage.scale.enrolledLearner(expectedIDs); hasLearner {
		return false, nil
	}
	wantReplicas := int64(len(expectedIDs))
	scalePath := depPath + "/scale"
	scaleObj := object{
		"apiVersion": "autoscaling/v1",
		"kind":       "Scale",
		"metadata": object{
			"name":            stage.Deployment,
			"namespace":       ref.Namespace,
			"uid":             stage.Target.Assignment.DeploymentUID,
			"resourceVersion": str(nested(dep, "metadata", "resourceVersion")),
		},
		"spec": object{"replicas": wantReplicas},
	}
	if err := k.Put(ctx, scalePath, scaleObj, nil); err != nil {
		return false, err
	}
	return true, nil
}

// The stable Service owns the incident clock. Its UID and original source
// determine one destination even if an automatic attempt is resumed manually.
func reconcileGuardOnly(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, p V1Alpha2RuntimeProfile, s V1Alpha2StatusSnapshot, spec V1Alpha2ClusterSpec) (resultErr error) {
	installed := p
	if len(spec.Workload.PodTemplate.Spec.Containers) == 0 {
		return fmt.Errorf("missing guarded application container")
	}
	rollout, err := readGuardRollout(s)
	if err != nil {
		return err
	}
	p, err = loadRollingTemplate(ctx, k, s, installed, spec, rollout.committed)
	if err != nil {
		return err
	}
	path := "/api/v1/namespaces/" + ref.Namespace + "/services/" + p.Service
	svc, err := guardedService(ctx, k, path)
	if err != nil {
		return err
	}
	if !guardSelector(svc, ref.UID) {
		return fmt.Errorf("unexpected recovery Service selector")
	}
	history, err := guardHistory(s)
	if err != nil {
		return err
	}
	annotations := asObject(nested(svc, "metadata", "annotations"))
	admission, err := parseV1Alpha2Admission(s)
	if err != nil {
		return err
	}
	var rollingTarget *V1Alpha2RuntimeProfile
	strategy, err := guardDeploymentStrategy(s)
	rolling := strategy == guardRolling
	if rollout.pending != "" {
		target, loadErr := loadRollingTemplate(ctx, k, s, installed, spec, rollout.pending)
		if loadErr != nil {
			return loadErr
		}
		if p.CommittedPodTemplate == nil || s.rolloutDigest(*p.CommittedPodTemplate) == rollout.pending {
			return fmt.Errorf("missing or ambiguous rolling source template")
		}
		// A later CR edit is a separate request, not a replacement for the
		// revision already admitted by CAS.
		rollingTarget = &target
		spec.Workload.PodTemplate = *target.CommittedPodTemplate
		rolling = true
	} else if err != nil {
		return err
	}
	if err := validateGuardService(svc, p.Service, spec.Workload.PodTemplate.Spec.Containers[0], p.PeerPort); err != nil {
		return err
	}
	upgrade, sourceSpec, err := detectNoPVCBlueGreenUpgrade(ctx, k, ref, p, s, spec)
	if err != nil {
		return err
	}
	if !upgrade {
		if err := validateGuardWorkload(spec, p); err != nil {
			return err
		}
	}
	closedReplacement := s.replicaStep == nil && s.repair != nil && s.repair.State == "Closed" &&
		(repairSequence(s.repair.Plan) == V1Alpha2RepairAddThenRemove || repairSequence(s.repair.Plan) == V1Alpha2RepairRemoveThenAdd)
	deferBlueGreen := closedReplacement || s.replicaStep != nil
	manualRecover := str(annotations[guardManualRecover]) == ref.UID
	activeSuspect := annotations[guardSuspect] != nil && (spec.AutomaticRecovery == "A" || spec.AutomaticRecovery == "B")
	if !hasV1Alpha2Transition(admission.Transition()) && (manualRecover || activeSuspect) {
		deferBlueGreen = true
	} else if upgrade && !deferBlueGreen && hasV1Alpha2Transition(admission.Transition()) {
		var tr struct {
			TargetClusterUID string `json:"targetClusterUID"`
			ServiceUID       string `json:"serviceUID"`
		}
		if json.Unmarshal(admission.Transition(), &tr) == nil && tr.TargetClusterUID != "" {
			origUID := tr.ServiceUID
			if origUID == "" {
				origUID = str(nested(svc, "metadata", "uid"))
			}
			drIntent := &guardIntent{originalUID: origUID, version: p.GuardVersion()}
			drName := guardTargetPrefix + drIntent.requestID(ref)[:40]
			var drTarget struct {
				Metadata v1alpha2BootstrapMetadata
			}
			err := k.Get(ctx, "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/"+ref.Namespace+"/rhizaclusters/"+drName, &drTarget)
			if err == nil && drTarget.Metadata.UID != "" && drTarget.Metadata.UID == tr.TargetClusterUID {
				deferBlueGreen = true
			} else if err != nil && !apiNotFound(err) {
				return err
			}
		}
	}
	if upgrade && rolling {
		if !deferBlueGreen && !hasV1Alpha2Transition(admission.Transition()) && !manualRecover && annotations[guardSuspect] == nil {
			err := reconcileGuardRollout(ctx, k, admission, installed, p, spec, rollout, svc)
			switch {
			case errors.Is(err, errGuardRollingCapacity):
				// Refuse this rollout, but keep DR and an explicit scale-down live.
				log.Printf("guarded rollout blocked for %s/%s: %v", ref.Namespace, ref.Name, err)
			case !errors.Is(err, errGuardRollingUnavailable):
				return err
			case spec.AutomaticRecovery != "A" && spec.AutomaticRecovery != "B":
				return ErrV1Alpha2BootstrapPending
			}
		}
		// Continue the in-flight recovery or membership action on the
		// committed source. Never turn a rolling request into a DR request.
		deferBlueGreen = true
	}
	if !hasV1Alpha2Transition(admission.Transition()) && !manualRecover && spec.AutomaticRecovery != "A" && spec.AutomaticRecovery != "B" {
		cleared, err := clearGuardClockWhenDisabled(ctx, k, path, svc)
		if err != nil {
			return err
		}
		if closedReplacement {
			return nil
		}
		if cleared {
			svc, err = guardedService(ctx, k, path)
			if err != nil {
				return err
			}
			annotations = asObject(nested(svc, "metadata", "annotations"))
		}
	}
	if upgrade && !deferBlueGreen {
		return reconcileNoPVCBlueGreen(ctx, k, ref, p, installed, s, spec, sourceSpec, svc)
	}
	if upgrade && deferBlueGreen {
		if err := validateV1Alpha2PodTemplate(sourceSpec.Workload.PodTemplate); err != nil {
			return err
		}
		if err := validateGuardWorkload(sourceSpec, p); err != nil {
			return err
		}
	}
	store := &V1Alpha2StatusStore{Kube: k}
	source, err := guardSourceStage(s, sourceSpec, p)
	if err != nil {
		return err
	}
	source.installedProfile = &installed
	source.rollingTarget = rollingTarget
	if !hasV1Alpha2Transition(admission.Transition()) && !source.isClosedAddThenRemove() {
		if corrected, err := reconcileGuardSourceDeploymentReplicas(ctx, k, ref, source); err != nil {
			return err
		} else if corrected {
			return nil
		}
	}
	writers := &guardWriters{kube: k, profile: p, source: source}
	sourcePods, err := writers.verifySourceWriters(ctx, source)
	if err != nil {
		return err
	}
	// Capture only the original CR, after independent writer verification.
	// A later generation cannot distinguish a desired edit from live drift.
	if !upgrade && p.CommittedPodTemplate == nil {
		var initial struct{ Generation int64 }
		status, err := jsonObject(s.object["status"])
		if err != nil {
			return err
		}
		if _, exists := status["guardSourceIdentity"]; !exists && json.Unmarshal(s.object["metadata"], &initial) == nil && initial.Generation == 1 {
			_, _, err := updateV1Alpha2AdmissionStatus(ctx, s.store, admission, func(status, _ map[string]json.RawMessage) {
				status["guardSourceIdentity"] = mustMarshal(guardSourceIdentity(sourceSpec.Workload.PodTemplate.Spec.Containers))
			})
			return err
		}
	}
	meta := asObject(svc["metadata"])
	annotations = asObject(meta["annotations"])
	if annotations == nil {
		annotations = object{}
		meta["annotations"] = annotations
	}
	var auto *V1Alpha2AutomaticAttempt
	intent := &guardIntent{sourcePods: sourcePods, version: p.GuardVersion(), manualRecover: manualRecover, guardChecks: writers, kube: k, path: path, sourceSpec: s.object["spec"], sourceAuthority: s.Authority()}
	intent.rollout = rollout
	intent.graphIndexes = p.Storage.LocalGraphNodePropertyIndexes
	intent.archiveCodec = guardArchiveCodec(p)
	if err := intent.bind(svc, ref, admission.Transition()); err != nil {
		return err
	}
	requestID := intent.requestID(ref)
	name := guardTargetPrefix + requestID[:40]
	// An existing reservation closes normal admission. The common executor
	// checks the exact operation, source and target before resuming.
	if !hasV1Alpha2Transition(admission.Transition()) && manualRecover {
		logGuardPhase("manual_recovery_requested", ref, name, "source_uid=%s", ref.UID)
	} else if !hasV1Alpha2Transition(admission.Transition()) {
		if spec.AutomaticRecovery != "A" && spec.AutomaticRecovery != "B" {
			if len(sourcePods) == 0 {
				return fmt.Errorf("no source writer pods present while automaticRecovery is OFF")
			}
			return nil
		}
		// A Service replacement, assignment change or new application template
		// must demonstrate a healthy source before any failure clock can start.
		// Arming attests a specific Service and immutable application, not
		// a desired count. The roster is revalidated on every probe.
		stamp := hashJSON([]any{intent.uid, source.Target.Assignment, source.Target.Bootstrap, sourceSpec.Workload})
		if annotations[guardArmed] != stamp && !(upgrade && deferBlueGreen && str(annotations[guardArmed]) != "") {
			if source.repairPreemption != nil && annotations[guardSuspect] == nil {
				return nil
			}
			armStart := time.Now().UTC()
			if err := armEmbeddedGuard(ctx, annotations, stamp, sourcePods, source.Target, p.Storage.AdminToken, defaultV1Alpha2RecoveryProbe(guardHTTPClient())); err != nil {
				return err
			}
			if err := k.Put(ctx, path, svc, nil); err != nil {
				if isAPIConflict(err) {
					logGuardPhase("armed", ref, "", "outcome=cas_conflict elapsed_ms=%d", time.Since(armStart).Milliseconds())
					scheduleV1Alpha2Requeue(v1alpha2ImmediateRequeueDelay)
				}
				return err
			}
			logGuardPhase("armed", ref, "", "outcome=ok elapsed_ms=%d", time.Since(armStart).Milliseconds())
			return nil
		}
		now := time.Now().UTC()
		var since time.Time
		if str(annotations[guardSource]) == ref.UID {
			if parsed, parseErr := time.Parse(time.RFC3339Nano, str(annotations[guardSuspect])); parseErr == nil {
				since = parsed
			}
		}
		completed := history.completions()
		policy := guardHistoryPolicy(p.Policy)
		graceSource := "profile"
		if spec.FailureGraceSeconds != nil {
			policy.FailureGraceSeconds = *spec.FailureGraceSeconds
			graceSource = "cr"
		}
		h, err := assessV1Alpha2Quorum(ctx, store, ref, p.Storage.AdminToken, policy, true, now, since, completed, defaultV1Alpha2RecoveryProbe(guardHTTPClient()), intent)
		proceed, effectiveSince, err := handleGuardQuorumAssessment(ctx, k, ref, path, svc, annotations, policy, graceSource, now, since, h, err)
		if err != nil {
			return err
		}
		if !proceed {
			return nil
		}
		auto = &V1Alpha2AutomaticAttempt{Authority: s.Authority(), AdminToken: p.Storage.AdminToken, Policy: policy, SuspectedSince: effectiveSince, Completed: completed}
	}
	stageStart := time.Now()
	stageInput := source
	if rollout.committed != "" {
		// A new generation must bind its own genesis to the rolled writer,
		// not the initial image still pinned by the old generation's voters.
		sourceProfile := p
		writers.sourceProfile = &sourceProfile
		p.ProfileSecretName = noPVCTargetSecretName(rollout.committed)
		stageInput.Spec.RuntimeProfileRef = &V1Alpha2RuntimeProfileRef{Name: p.ProfileSecretName, Key: runtimeProfileKey(source.Spec.RuntimeProfileRef)}
		writers.profile = p
	}
	stage, err := stageGuardTarget(ctx, k, stageInput, p, name, requestID, intent.reservedTarget)
	if err != nil {
		logGuardCohort(ref, name, "stage_target", stageStart, err)
		return err
	}
	writers.target = stage
	t := stage.Target
	_, prefix, err := opcontract.ManagedNamespacePrefixes(source.Target.StorageRoot, ref.UID, 0, source.Target.Assignment.AssignmentID, string(source.Target.Bootstrap.ClusterID))
	if err != nil {
		return err
	}
	req := V1Alpha2BeforeAckRequest{Source: ref, SourceRoot: source.Target.StorageRoot, SourcePrefix: prefix, RequestID: requestID, Target: t, Guards: intent, Automatic: auto}
	bucket, err := guardBucket(ctx, p)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, bucket.Close()) }()
	var result V1Alpha2BeforeAckResult
	resumed := false
	if stage.DeploymentRV == "" {
		result, resumed, err = resumeVerifiedBeforeAckCut(ctx, store, bucket, req)
		if err != nil {
			return err
		}
	}
	if !resumed {
		execStart := time.Now().UTC()
		result, err = executeBeforeAckRecovery(ctx, store, bucket, req, nil)
		if auto != nil && errors.Is(err, errGuardObservationReset) {
			logGuardPhase("quorum_suspect_reset", ref, name, "previous_since=%s reason=observation_reset", auto.SuspectedSince.Format(time.RFC3339Nano))
			return errors.Join(err, clearGuardClock(ctx, k, path, svc))
		}
		if err != nil {
			return fmt.Errorf("guard recovery execute: %w", err)
		}
		logGuardPhase("fenced", ref, name, "outcome=ok operation_id=%s anchor=%s tip=%d elapsed_ms=%d",
			result.OperationID, hex.EncodeToString(result.AnchorHash[:]), result.Cut.Tip, time.Since(execStart).Milliseconds())
	}
	if err := installGuardPin(ctx, k, p, t, result.AnchorHash); err != nil {
		return err
	}
	if stage.DeploymentRV != "" {
		// Release only the same still-gated original candidate. A Pod replacement
		// between rehearsal and bootstrap must never inherit the old plan.
		members, err := CollectV1Alpha2BootstrapMembers(ctx, k, t.Ref, stage.Deployment, t.Assignment.DeploymentUID, p.InitImage, len(t.Bootstrap.Members), p.PeerPort, p)
		if err != nil || !reflect.DeepEqual(members, t.Bootstrap.Members) {
			return fmt.Errorf("guarded candidate changed before activation")
		}
		deploymentRV, err := refreshGuardCandidateRV(ctx, k, t.Ref, stage.Deployment, t.Assignment.DeploymentUID, stage.DeploymentGen, stage.DeploymentRV)
		if err != nil {
			return err
		}
		_, err = InitializeV1Alpha2AuthorityWithExpectedBootstrap(ctx, store, t.Ref, stage.Deployment, stage.Spec, t.Assignment.DeploymentUID, deploymentRV, t.Assignment, t.Bootstrap)
		if err == nil {
			logGuardPhase("candidate_activated", ref, t.Ref.Name, "outcome=ok tip=%d", result.Cut.Tip)
			scheduleV1Alpha2Requeue(v1alpha2ActiveTransitionDelay)
		}
		return err
	}
	cohortStart := time.Now()
	if err := ReconcileV1Alpha2ManagedProduction(ctx, k, t.Ref); err != nil {
		logGuardCohort(ref, t.Ref.Name, "managed_production", cohortStart, err)
		return err
	}
	pods, err := writers.verifyWriters(ctx, stage)
	if err != nil {
		logGuardCohort(ref, t.Ref.Name, "writer_verification", cohortStart, err)
		scheduleV1Alpha2Requeue(v1alpha2ActiveTransitionDelay)
		return err
	}
	if !embeddedGuardPodsReady(pods) {
		logGuardCohort(ref, t.Ref.Name, "pod_readiness", cohortStart, ErrV1Alpha2BootstrapPending)
		scheduleV1Alpha2Requeue(v1alpha2ActiveTransitionDelay)
		return ErrV1Alpha2BootstrapPending
	}
	logGuardCohort(ref, t.Ref.Name, "ready", cohortStart, nil)
	readyStart := time.Now().UTC()
	if err := guardTargetReady(ctx, pods, t, p.Storage.AdminToken, result.Cut.Tip); err != nil {
		logGuardPhase("target_ready", ref, t.Ref.Name, "outcome=error tip=%d elapsed_ms=%d", result.Cut.Tip, time.Since(readyStart).Milliseconds())
		scheduleV1Alpha2Requeue(v1alpha2ActiveTransitionDelay)
		return err
	}
	logGuardPhase("target_ready", ref, t.Ref.Name, "outcome=ok tip=%d elapsed_ms=%d", result.Cut.Tip, time.Since(readyStart).Milliseconds())
	target, err := LoadV1Alpha2Admission(ctx, store, t.Ref)
	if err != nil {
		return err
	}
	var evidence struct{ Anchor string }
	if json.Unmarshal(target.Evidence(), &evidence) != nil || evidence.Anchor != hex.EncodeToString(result.AnchorHash[:]) || hasV1Alpha2Transition(target.Transition()) || target.Authority().Binding.DeploymentUID != t.Assignment.DeploymentUID || target.Authority().Binding.StorageID != t.Assignment.StorageID || target.Authority().Generation != 0 {
		logGuardPhase("evidence_check", ref, t.Ref.Name, "outcome=error reason=mismatch")
		return fmt.Errorf("target has not consumed verified recovery evidence")
	}
	logGuardPhase("evidence_check", ref, t.Ref.Name, "outcome=ok anchor=%s", evidence.Anchor)
	reserved, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		return err
	}
	reverifyStart := time.Now().UTC()
	if err := verifyBeforeAckCutoverReady(ctx, store, bucket, req, result); err != nil {
		logGuardPhase("target_reverify", ref, t.Ref.Name, "outcome=error elapsed_ms=%d", time.Since(reverifyStart).Milliseconds())
		return fmt.Errorf("guard recovery re-verify target before cutover: %w", err)
	}
	logGuardPhase("target_reverify", ref, t.Ref.Name, "outcome=ok elapsed_ms=%d", time.Since(reverifyStart).Milliseconds())
	// Retain the original Service resourceVersion: a concurrent edit must win.
	cutoverStart := time.Now().UTC()
	if err := stageGuardHandoff(ctx, k, reserved, t.Ref, history); err != nil {
		return err
	}
	applyGuardCutover(svc, reserved, t.Ref, result, history)
	if err := k.Put(ctx, path, svc, nil); err != nil {
		if isAPIConflict(err) {
			logGuardPhase("cutover", ref, t.Ref.Name, "outcome=cas_conflict operation_id=%s anchor=%s elapsed_ms=%d",
				result.OperationID, hex.EncodeToString(result.AnchorHash[:]), time.Since(cutoverStart).Milliseconds())
			scheduleV1Alpha2Requeue(v1alpha2ImmediateRequeueDelay)
		} else {
			logGuardPhase("cutover", ref, t.Ref.Name, "outcome=error operation_id=%s anchor=%s elapsed_ms=%d",
				result.OperationID, hex.EncodeToString(result.AnchorHash[:]), time.Since(cutoverStart).Milliseconds())
		}
		return err
	}
	logGuardPhase("cutover", ref, t.Ref.Name, "outcome=ok operation_id=%s anchor=%s elapsed_ms=%d",
		result.OperationID, hex.EncodeToString(result.AnchorHash[:]), time.Since(cutoverStart).Milliseconds())
	return nil
}

func isAPIConflict(err error) bool {
	var api *APIError
	return errors.As(err, &api) && api.StatusCode == http.StatusConflict
}

// refreshGuardCandidateRV refreshes the candidate Deployment's resourceVersion
// when only status fields changed (e.g. ProgressDeadlineExceeded) while UID,
// generation, and deletionTimestamp remain identical. Any spec change
// increments metadata.generation and fails closed.
func refreshGuardCandidateRV(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, deploymentName, expectedUID string, expectedGen int64, fallbackRV string) (string, error) {
	if expectedGen <= 0 || k == nil {
		return fallbackRV, nil
	}
	var dep struct {
		Metadata v1alpha2BootstrapMetadata `json:"metadata"`
	}
	if err := k.Get(ctx, "/apis/apps/v1/namespaces/"+ref.Namespace+"/deployments/"+deploymentName, &dep); err != nil {
		return "", err
	}
	if dep.Metadata.UID != expectedUID || dep.Metadata.Generation != expectedGen || dep.Metadata.DeletionTimestamp != nil || dep.Metadata.ResourceVersion == "" {
		return "", fmt.Errorf("candidate changed")
	}
	return dep.Metadata.ResourceVersion, nil
}

// elapsed_ms covers one attempt, not time across requeues. Correlate timestamps
// by target to separate waiting for Pods from target_ready's voter probes.
func logGuardCohort(ref V1Alpha2ClusterRef, target, reason string, start time.Time, err error) {
	outcome := "ok"
	if errors.Is(err, ErrV1Alpha2BootstrapPending) || errors.Is(err, ErrV1Alpha2ApplicationInitPending) {
		outcome = "pending"
	} else if err != nil {
		outcome = "error"
	}
	logGuardPhase("target_cohort", ref, target, "outcome=%s reason=%s elapsed_ms=%d", outcome, reason, time.Since(start).Milliseconds())
}

func logGuardPhase(phase string, ref V1Alpha2ClusterRef, target, format string, args ...any) {
	prefix := fmt.Sprintf("GUARD_RECOVERY_PHASE ts=%s phase=%s namespace=%s cluster=%s uid=%s",
		time.Now().UTC().Format(time.RFC3339Nano), phase, ref.Namespace, ref.Name, ref.UID)
	if target != "" {
		prefix += " target=" + target
	}
	if format == "" {
		log.Print(prefix)
		return
	}
	log.Printf(prefix+" "+format, args...)
}

func applyGuardCutover(svc object, source V1Alpha2AdmissionSnapshot, target V1Alpha2ClusterRef, result V1Alpha2BeforeAckResult, history guardLineage) {
	meta := asObject(svc["metadata"])
	annotations := asObject(meta["annotations"])
	if annotations == nil {
		annotations = object{}
		meta["annotations"] = annotations
	}
	asObject(svc["spec"])["selector"] = object{guardClusterLabel: target.UID, guardGenerationLabel: "0"}
	delete(annotations, guardArmed)
	delete(annotations, guardSuspect)
	delete(annotations, guardManualRecover)
	annotations[guardSource] = source.status.ref.UID
	annotations[guardCutover] = guardCutoverDigest(svc, source, target.UID, result.OperationID, hex.EncodeToString(result.AnchorHash[:]), history)
}

func stageGuardTarget(ctx context.Context, k *Kubernetes, source guardStage, p V1Alpha2RuntimeProfile, name, id, reservedTarget string) (guardStage, error) {
	var stage guardStage
	ref := source.Target.Ref
	base := "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/" + ref.Namespace + "/rhizaclusters"
	spec := source.Spec
	if spec.SeedSource != nil || (spec.GenesisIntent != nil && *spec.GenesisIntent == "Seed") {
		create := "Create"
		spec.GenesisIntent = &create
		spec.SeedSource = nil
	}
	// The target is a recovery generation at the currently certified roster
	// size, not a pending /scale proposal that was never approved for a step.
	if count := len(guardExpectedVoterIDs(source.Target)); count >= 3 && count <= 64 {
		replicas := int32(count)
		spec.Replicas = &replicas
	}
	desired := object{"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster", "metadata": object{"name": name, "namespace": ref.Namespace, "annotations": object{guardSource: id, guardParent: ref.Name, guardParentUID: ref.UID}}, "spec": spec}
	var live object
	err := k.Get(ctx, base+"/"+name, &live)
	var api *APIError
	if reservedTarget == "" && errors.As(err, &api) && api.StatusCode == http.StatusNotFound {
		if err := k.Post(ctx, base, desired, nil); err != nil {
			return stage, err
		}
		return stage, ErrV1Alpha2BootstrapPending
	}
	if err != nil {
		return stage, err
	}
	targetRef := V1Alpha2ClusterRef{Name: name, Namespace: ref.Namespace, UID: str(nested(live, "metadata", "uid"))}
	if reservedTarget != "" && targetRef.UID != reservedTarget {
		return stage, fmt.Errorf("reserved recovery target replaced")
	}
	annotations := asObject(nested(live, "metadata", "annotations"))
	if targetRef.UID == "" || targetRef.UID == ref.UID || annotations[guardSource] != id || annotations[guardParent] != ref.Name || annotations[guardParentUID] != ref.UID || !sameGuardTargetSpec(live["spec"], mustMarshal(spec)) {
		return stage, fmt.Errorf("guarded target identity or spec mismatch")
	}
	var liveSpec V1Alpha2ClusterSpec
	if err := decodeV1Alpha2(mustMarshal(live["spec"]), &liveSpec); err != nil || (liveSpec.PodDisruptionBudget != nil && liveSpec.PodDisruptionBudget.Enabled == nil) {
		return stage, fmt.Errorf("guarded target identity or spec mismatch")
	}
	requireRoster := len(source.Target.VoterIDs) != 0
	committed, err := initializeManagedCandidate(ctx, k, targetRef, p, &stage)
	if err != nil {
		return stage, err
	}
	if stage.DeploymentRV == "" {
		targetStage, err := guardSourceStage(committed, liveSpec, p)
		if err != nil {
			return guardStage{}, err
		}
		if requireRoster && len(targetStage.Target.VoterIDs) == 0 {
			ids, err := committed.AppliedVoterIDs()
			if err != nil {
				return guardStage{}, err
			}
			targetStage.Target.VoterIDs = ids
		}
		if !requireRoster {
			targetStage.Target.VoterIDs = nil
		}
		return targetStage, nil
	}
	if !requireRoster {
		stage.Target.VoterIDs = nil
	}
	return stage, nil
}

// sameGuardTargetSpec compares a staged target CR spec against the expected
// desired spec while ignoring non-membership operational policy toggles and
// deterministic Kubernetes PodSpec defaults so editing them or deferring a
// podTemplate edit on the source CR cannot wedge an in-flight DR, BlueGreen,
// or LiveBlueGreen transition.
func sameGuardTargetSpec(liveRaw any, desiredRaw []byte) bool {
	liveNorm, ok1 := normalizeGuardTargetSpecJSON(mustMarshal(liveRaw))
	desiredNorm, ok2 := normalizeGuardTargetSpecJSON(desiredRaw)
	if !ok1 || !ok2 {
		return false
	}
	return sameJSON(liveNorm, desiredNorm)
}

func normalizeGuardTargetSpecJSON(raw []byte) ([]byte, bool) {
	var m map[string]json.RawMessage
	if json.Unmarshal(raw, &m) != nil || m == nil {
		return nil, false
	}
	delete(m, "podDisruptionBudget")
	delete(m, "automaticRecovery")
	delete(m, "failureGraceSeconds")
	delete(m, "provisionalRetentionSeconds")
	if wlRaw, ok := m["workload"]; ok && len(wlRaw) > 0 {
		if normWL, ok := normalizeGuardWorkloadJSON(wlRaw); ok {
			m["workload"] = normWL
		}
	}
	b, err := json.Marshal(m)
	return b, err == nil
}

func normalizeGuardWorkloadJSON(raw json.RawMessage) (json.RawMessage, bool) {
	var wl map[string]json.RawMessage
	if json.Unmarshal(raw, &wl) != nil || wl == nil {
		return nil, false
	}
	ptRaw, ok := wl["podTemplate"]
	if !ok || len(ptRaw) == 0 {
		return raw, true
	}
	var pt map[string]json.RawMessage
	if json.Unmarshal(ptRaw, &pt) != nil || pt == nil {
		return nil, false
	}
	if metaRaw, hasMeta := pt["metadata"]; hasMeta {
		if string(bytes.TrimSpace(metaRaw)) == "null" {
			delete(pt, "metadata")
		} else {
			var meta map[string]json.RawMessage
			if json.Unmarshal(metaRaw, &meta) == nil && meta != nil {
				if annRaw, hasAnn := meta["annotations"]; hasAnn {
					var ann map[string]string
					if json.Unmarshal(annRaw, &ann) == nil {
						delete(ann, kubectlRestartedAtAnnotation)
						if len(ann) == 0 {
							delete(meta, "annotations")
						} else if b, err := json.Marshal(ann); err == nil {
							meta["annotations"] = b
						}
					}
				}
				if lblRaw, hasLbl := meta["labels"]; hasLbl {
					var lbl map[string]string
					if json.Unmarshal(lblRaw, &lbl) == nil {
						for k := range lbl {
							if strings.HasPrefix(k, "rhiza.mrchypark.dev/") {
								delete(lbl, k)
							}
						}
						if len(lbl) == 0 {
							delete(meta, "labels")
						} else if b, err := json.Marshal(lbl); err == nil {
							meta["labels"] = b
						}
					}
				}
				if len(meta) == 0 {
					delete(pt, "metadata")
				} else if b, err := json.Marshal(meta); err == nil {
					pt["metadata"] = b
				}
			}
		}
	}
	specRaw, ok := pt["spec"]
	if !ok || len(specRaw) == 0 {
		return raw, true
	}
	var podSpec map[string]json.RawMessage
	if json.Unmarshal(specRaw, &podSpec) != nil || podSpec == nil {
		return nil, false
	}
	if sameJSON(podSpec["terminationGracePeriodSeconds"], json.RawMessage("30")) {
		delete(podSpec, "terminationGracePeriodSeconds")
	}
	if tolRaw, ok := podSpec["tolerations"]; ok {
		var tols []json.RawMessage
		if json.Unmarshal(tolRaw, &tols) == nil {
			for i, item := range tols {
				tols[i] = normalizeTolerationJSON(item)
			}
			if b, err := json.Marshal(tols); err == nil {
				podSpec["tolerations"] = b
			}
		}
	}
	if volRaw, ok := podSpec["volumes"]; ok {
		var vols []json.RawMessage
		if json.Unmarshal(volRaw, &vols) == nil {
			for i, item := range vols {
				vols[i] = normalizeAuxVolumeJSON(item)
			}
			if b, err := json.Marshal(vols); err == nil {
				podSpec["volumes"] = b
			}
		}
	}
	if ctrRaw, ok := podSpec["containers"]; ok {
		var ctrs []map[string]json.RawMessage
		if json.Unmarshal(ctrRaw, &ctrs) == nil {
			for i := range ctrs {
				normalizeGuardContainerJSON(ctrs[i], i == 0)
			}
			if b, err := json.Marshal(ctrs); err == nil {
				podSpec["containers"] = b
			}
		}
	}
	var err error
	if pt["spec"], err = json.Marshal(podSpec); err != nil {
		return nil, false
	}
	if wl["podTemplate"], err = json.Marshal(pt); err != nil {
		return nil, false
	}
	b, err := json.Marshal(wl)
	return b, err == nil
}

func normalizeGuardContainerJSON(ctr map[string]json.RawMessage, isPrimary bool) {
	httpPort := int32(8080)
	if portsRaw, ok := ctr["ports"]; ok {
		var ports []map[string]json.RawMessage
		if json.Unmarshal(portsRaw, &ports) == nil {
			var parsedPorts []V1Alpha2ContainerPort
			if json.Unmarshal(portsRaw, &parsedPorts) == nil {
				httpPort = managedHTTPPort(V1Alpha2Container{Ports: parsedPorts})
			}
			for i := range ports {
				var proto string
				if pRaw, hasProto := ports[i]["protocol"]; hasProto && json.Unmarshal(pRaw, &proto) == nil {
					if proto == "" || strings.EqualFold(proto, "TCP") {
						delete(ports[i], "protocol")
					} else if upper := strings.ToUpper(proto); upper != proto {
						if b, err := json.Marshal(upper); err == nil {
							ports[i]["protocol"] = b
						}
					}
				}
			}
			if b, err := json.Marshal(ports); err == nil {
				ctr["ports"] = b
			}
		}
	}
	if resRaw, ok := ctr["resources"]; ok {
		defaultResCanon, _ := canonicalizeSemanticResources(mustMarshal(V1Alpha2ManagedResources(false)))
		if normRes, deleteRes := canonicalizeSemanticResources(resRaw); deleteRes || (len(normRes) > 0 && sameJSON(normRes, defaultResCanon)) {
			delete(ctr, "resources")
		} else if len(normRes) > 0 {
			ctr["resources"] = normRes
		}
	}
	if probeRaw, ok := ctr["readinessProbe"]; ok {
		var probe map[string]json.RawMessage
		if json.Unmarshal(probeRaw, &probe) == nil && probe != nil {
			if httpRaw, hasHTTP := probe["httpGet"]; hasHTTP {
				var hg map[string]json.RawMessage
				if json.Unmarshal(httpRaw, &hg) == nil && hg != nil {
					var p string
					if pathRaw, hasPath := hg["path"]; hasPath && json.Unmarshal(pathRaw, &p) == nil && (p == "" || p == "/") {
						delete(hg, "path")
						if b, err := json.Marshal(hg); err == nil {
							probe["httpGet"] = b
						}
					}
					if sameJSON(probe["initialDelaySeconds"], json.RawMessage("0")) {
						delete(probe, "initialDelaySeconds")
					}
					if sameJSON(probe["periodSeconds"], json.RawMessage("10")) {
						delete(probe, "periodSeconds")
					}
					if sameJSON(probe["timeoutSeconds"], json.RawMessage("1")) {
						delete(probe, "timeoutSeconds")
					}
					if sameJSON(probe["successThreshold"], json.RawMessage("1")) {
						delete(probe, "successThreshold")
					}
					if sameJSON(probe["failureThreshold"], json.RawMessage("3")) {
						delete(probe, "failureThreshold")
					}
					if isPrimary && len(probe) == 1 {
						var parsedHG V1Alpha2HTTPGet
						if json.Unmarshal(probe["httpGet"], &parsedHG) == nil && parsedHG.Path == "/readyz" && parsedHG.Port == httpPort {
							delete(ctr, "readinessProbe")
							goto normalizeEnv
						}
					}
					if b, err := json.Marshal(probe); err == nil {
						ctr["readinessProbe"] = b
					}
				}
			}
		}
	}
normalizeEnv:
	if envRaw, ok := ctr["env"]; ok {
		var envList []map[string]json.RawMessage
		if json.Unmarshal(envRaw, &envList) == nil {
			for i := range envList {
				if vfRaw, hasVF := envList[i]["valueFrom"]; hasVF {
					var vf any
					if json.Unmarshal(vfRaw, &vf) == nil {
						normalizeEmbeddedEnvValueFrom(vf)
						if b, err := json.Marshal(vf); err == nil {
							envList[i]["valueFrom"] = b
						}
					}
				} else if valRaw, hasVal := envList[i]["value"]; hasVal {
					trimmed := bytes.TrimSpace(valRaw)
					if string(trimmed) == "null" || string(trimmed) == `""` {
						delete(envList[i], "value")
					}
				}
			}
			if b, err := json.Marshal(envList); err == nil {
				ctr["env"] = b
			}
		}
	}
}

func installGuardPin(ctx context.Context, k *Kubernetes, p V1Alpha2RuntimeProfile, t V1Alpha2BeforeAckTarget, hash [32]byte) error {
	if hash == ([32]byte{}) {
		return fmt.Errorf("missing verified recovery anchor")
	}
	base := "/api/v1/namespaces/" + t.Ref.Namespace + "/configmaps"
	cm := object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": object{"name": guardPinName(t.Ref), "namespace": t.Ref.Namespace}, "immutable": true, "data": object{"anchor": hex.EncodeToString(hash[:]), "assignment": hashJSON(t.Assignment)}}
	err := k.Post(ctx, base, cm, nil)
	var api *APIError
	if err != nil && (!errors.As(err, &api) || api.StatusCode != http.StatusConflict) {
		return err
	}
	guarded, pin, err := ManagedGenerationGuard(ctx, k, t.Ref, p, t.Assignment, p.GuardVersion())
	if err != nil {
		return err
	}
	if !guarded || pin != hash {
		return fmt.Errorf("immutable recovery pin mismatch")
	}
	return nil
}
