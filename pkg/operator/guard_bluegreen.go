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
	"reflect"
	"time"

	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
)

func isNoPVCImageUpgrade(spec V1Alpha2ClusterSpec, p V1Alpha2RuntimeProfile) bool {
	if spec.ManagedPVC() || !p.HasGuardProfile() {
		return false
	}
	c := spec.Workload.PodTemplate.Spec.Containers
	return len(c) >= 1 && c[0].Image != p.WriterImage && pinnedGuardImage(c[0].Image)
}

func noPVCBlueGreenDigest(tpl V1Alpha2PodTemplate) string {
	raw, err := json.Marshal(tpl)
	if err != nil {
		return hashJSON(tpl)
	}
	var canonical any
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := d.Decode(&canonical); err != nil {
		return hashJSON(tpl)
	}
	return hashJSON(canonical)
}

func noPVCSourceSpecFromDeployment(spec V1Alpha2ClusterSpec, live managedDeploymentTemplate, p V1Alpha2RuntimeProfile) V1Alpha2ClusterSpec {
	sourceSpec := spec
	labels, ann := userPodMetadata(live.Metadata)
	var meta *V1Alpha2PodMetadata
	if len(labels) > 0 || len(ann) > 0 {
		meta = &V1Alpha2PodMetadata{Labels: labels, Annotations: ann}
	}
	containers := make([]V1Alpha2Container, len(live.Spec.Containers))
	for i, c := range live.Spec.Containers {
		c.VolumeMounts = auxVolumeMounts(c.VolumeMounts)
		if containerResourcesEqual(c.Resources, nil) {
			c.Resources = nil
		}
		if i == 0 {
			// Only container 0 receives operator-injected env vars and is bound
			// to the immutable WriterImage in the runtime profile Secret.
			c.Env = stripOperatorInjectedEnv(c.Env)
			c.Image = p.WriterImage
			if embeddedProbeEqual(c.ReadinessProbe, &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Port: managedHTTPPort(c), Path: "/readyz"}}) {
				c.ReadinessProbe = nil
			}
		}
		containers[i] = c
	}
	sourceSpec.Workload = V1Alpha2Workload{
		PodTemplate: V1Alpha2PodTemplate{
			Metadata: meta,
			Spec: V1Alpha2PodSpec{
				Containers:                    containers,
				Volumes:                       stripReservedVolumes(live.Spec.Volumes),
				NodeSelector:                  live.Spec.NodeSelector,
				Tolerations:                   live.Spec.Tolerations,
				Affinity:                      live.Spec.Affinity,
				PriorityClassName:             live.Spec.PriorityClassName,
				TerminationGracePeriodSeconds: live.Spec.TerminationGracePeriodSeconds,
			},
		},
	}
	return sourceSpec
}

// Only the primary is positional. Sidecars are matched by name for image
// admission, but order remains part of the committed template digest.
func validateBlueGreenContainers(old, next []V1Alpha2Container) error {
	var source, target V1Alpha2Workload
	source.PodTemplate.Spec.Containers = old
	target.PodTemplate.Spec.Containers = next
	if !compatibleWorkloadUpdate(source, target) {
		return fmt.Errorf("managed workload primary or peer identity changed")
	}
	if !validNoPVCImageUpdate(source, target) {
		return fmt.Errorf("NoPVC blue-green upgrade requires a @sha256-pinned target image")
	}
	return nil
}

func guardSourceIdentity(containers []V1Alpha2Container) string {
	type identity struct {
		Name, Image string
		PeerPort    int32
	}
	ids := make([]identity, len(containers))
	for i, c := range containers {
		ids[i] = identity{c.Name, c.Image, peerPortOf(c.Ports)}
	}
	return hashJSON(ids)
}

// detectNoPVCBlueGreenUpgrade checks whether a NoPVC RhizaCluster has any
// desired podTemplate change relative to its live source Deployment (primary
// image, digest-pinned sidecar image, or mutable non-image podTemplate fields).
func detectNoPVCBlueGreenUpgrade(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, p V1Alpha2RuntimeProfile, s V1Alpha2StatusSnapshot, spec V1Alpha2ClusterSpec) (bool, V1Alpha2ClusterSpec, error) {
	if spec.ManagedPVC() || !p.HasGuardProfile() || len(spec.Workload.PodTemplate.Spec.Containers) == 0 {
		return false, spec, nil
	}
	primaryChanged := spec.Workload.PodTemplate.Spec.Containers[0].Image != p.WriterImage
	if primaryChanged && !pinnedGuardImage(spec.Workload.PodTemplate.Spec.Containers[0].Image) {
		return false, spec, fmt.Errorf("NoPVC blue-green upgrade requires a @sha256-pinned target image")
	}
	// Successors carry their source in an immutable profile. Genesis uses
	// the independent, verified generation-one status record instead.
	committed := p.CommittedPodTemplate
	if committed != nil {
		if !primaryChanged && noPVCBlueGreenDigest(spec.Workload.PodTemplate) == noPVCBlueGreenDigest(*committed) {
			return false, spec, nil
		}
		committedContainers := committed.Spec.Containers
		wantContainers := spec.Workload.PodTemplate.Spec.Containers
		if err := validateBlueGreenContainers(committedContainers, wantContainers); err != nil {
			return false, spec, err
		}
		committedSource := spec
		committedSource.Workload.PodTemplate = *committed
		return true, committedSource, nil
	}
	depName, err := V1Alpha2GenesisDeploymentName(ref.UID)
	if err != nil {
		return false, spec, err
	}
	var rawDep object
	if err := k.Get(ctx, "/apis/apps/v1/namespaces/"+ref.Namespace+"/deployments/"+depName, &rawDep); err != nil {
		return false, spec, err
	}
	if !guardOwner(rawDep, "RhizaCluster", ref.UID) || str(nested(rawDep, "metadata", "uid")) != s.Authority().Binding.DeploymentUID {
		return false, spec, fmt.Errorf("unverified writer deployment history")
	}
	var dep struct {
		Spec struct {
			Template managedDeploymentTemplate `json:"template"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(mustMarshal(rawDep), &dep); err != nil {
		return false, spec, fmt.Errorf("invalid writer deployment template: %w", err)
	}
	var identity string
	if len(s.object["status"]) != 0 {
		status, err := jsonObject(s.object["status"])
		if err != nil {
			return false, spec, err
		}
		if raw, ok := status["guardSourceIdentity"]; ok {
			if json.Unmarshal(raw, &identity) != nil || identity != guardSourceIdentity(dep.Spec.Template.Spec.Containers) {
				return false, spec, fmt.Errorf("live Deployment differs from committed guard source identity")
			}
		}
	}
	changed, err := managedPodTemplateChanged(dep.Spec.Template, spec.Workload.PodTemplate, p, false, true, identity != "")
	if err != nil {
		return false, spec, err
	}
	if !changed && !primaryChanged {
		return false, spec, nil
	}
	// When metadata.generation == 1, the CR spec has never been mutated since
	// creation; a Deployment template divergence without a CR update indicates
	// Deployment tampering and must fail closed in verifySourceWriters.
	if !primaryChanged && len(s.object["metadata"]) > 0 {
		var meta struct {
			Generation int64 `json:"generation"`
		}
		if json.Unmarshal(s.object["metadata"], &meta) == nil && meta.Generation == 1 {
			return false, spec, nil
		}
	}
	return true, noPVCSourceSpecFromDeployment(spec, dep.Spec.Template, p), nil
}

// noPVCTargetSecretName derives the immutable target profile Secret name.
// Callers must pass a requestID of at least 40 characters.
func noPVCTargetSecretName(requestID string) string {
	return "rhiza-profile-" + requestID[:40]
}

func plannedNoPVCImageUpgradeTarget(spec V1Alpha2ClusterSpec, p V1Alpha2RuntimeProfile, requestID string) (sourceSpec V1Alpha2ClusterSpec, targetProfile V1Alpha2RuntimeProfile, targetSpec V1Alpha2ClusterSpec, err error) {
	c := spec.Workload.PodTemplate.Spec.Containers
	if len(c) == 0 {
		return sourceSpec, targetProfile, targetSpec, fmt.Errorf("NoPVC blue-green upgrade requires at least one container and runtime profile")
	}
	sourceSpec = spec
	sourceContainers := append([]V1Alpha2Container(nil), c...)
	sourceContainers[0].Image = p.WriterImage
	sourceSpec.Workload.PodTemplate.Spec.Containers = sourceContainers
	return plannedNoPVCBlueGreenTarget(sourceSpec, spec, p, requestID)
}

func plannedNoPVCBlueGreenTarget(sourceSpec, spec V1Alpha2ClusterSpec, p V1Alpha2RuntimeProfile, requestID string) (outSourceSpec V1Alpha2ClusterSpec, targetProfile V1Alpha2RuntimeProfile, targetSpec V1Alpha2ClusterSpec, err error) {
	if err := validateGuardProfile(p); err != nil {
		return outSourceSpec, targetProfile, targetSpec, err
	}
	c := spec.Workload.PodTemplate.Spec.Containers
	srcC := sourceSpec.Workload.PodTemplate.Spec.Containers
	if spec.PersistentVolume != nil || spec.RuntimeProfileRef == nil || len(c) == 0 {
		return outSourceSpec, targetProfile, targetSpec, fmt.Errorf("NoPVC blue-green upgrade requires at least one container and runtime profile")
	}
	wantImage := c[0].Image
	if !pinnedGuardImage(wantImage) {
		return outSourceSpec, targetProfile, targetSpec, fmt.Errorf("NoPVC blue-green upgrade requires a @sha256-pinned target image")
	}
	if err := validateBlueGreenContainers(srcC, c); err != nil {
		return outSourceSpec, targetProfile, targetSpec, err
	}
	if err := validateV1Alpha2PodTemplate(spec.Workload.PodTemplate); err != nil {
		return outSourceSpec, targetProfile, targetSpec, err
	}
	if len(requestID) < 40 {
		return outSourceSpec, targetProfile, targetSpec, fmt.Errorf("invalid blue-green upgrade request id")
	}
	if err := validateV1Alpha2PodTemplate(sourceSpec.Workload.PodTemplate); err != nil {
		return outSourceSpec, targetProfile, targetSpec, err
	}
	if err := validateGuardWorkload(sourceSpec, p); err != nil {
		return outSourceSpec, targetProfile, targetSpec, err
	}

	secretName := noPVCTargetSecretName(requestID)
	targetProfile = p
	targetProfile.WriterImage = wantImage
	targetProfile.ProfileSecretName = secretName
	// JSON round-trip canonicalizes non-nil empty slices/maps and raw JSON
	// whitespace so reflect.DeepEqual against Secret readback always succeeds.
	var committedTpl V1Alpha2PodTemplate
	if rawTpl, err := json.Marshal(spec.Workload.PodTemplate); err != nil || json.Unmarshal(rawTpl, &committedTpl) != nil {
		return outSourceSpec, targetProfile, targetSpec, fmt.Errorf("failed to canonicalize committed podTemplate")
	}
	targetProfile.CommittedPodTemplate = &committedTpl

	targetSpec = spec
	targetSpec.RuntimeProfileRef = &V1Alpha2RuntimeProfileRef{
		Name: secretName,
		Key:  runtimeProfileKey(spec.RuntimeProfileRef),
	}
	if err := validateGuardWorkload(targetSpec, targetProfile); err != nil {
		return outSourceSpec, targetProfile, targetSpec, err
	}
	return sourceSpec, targetProfile, targetSpec, nil
}

func ensureNoPVCTargetProfileSecret(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, key string, targetProfile V1Alpha2RuntimeProfile) error {
	payload, err := json.Marshal(targetProfile)
	if err != nil {
		return err
	}
	base := "/api/v1/namespaces/" + ref.Namespace + "/secrets"
	secretObj := object{
		"apiVersion": "v1",
		"kind":       "Secret",
		"immutable":  true,
		"metadata": object{
			"name":      targetProfile.ProfileSecretName,
			"namespace": ref.Namespace,
		},
		"data": map[string][]byte{key: payload},
	}
	err = k.Post(ctx, base, secretObj, nil)
	var api *APIError
	if err != nil && (!errors.As(err, &api) || api.StatusCode != http.StatusConflict) {
		return err
	}
	var existing struct {
		Immutable bool
		Metadata  v1alpha2BootstrapMetadata
		Data      map[string][]byte
	}
	if err := k.Get(ctx, base+"/"+targetProfile.ProfileSecretName, &existing); err != nil {
		return err
	}
	got, err := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(existing.Data[key]))
	if err != nil || !existing.Immutable || existing.Metadata.Name != targetProfile.ProfileSecretName || existing.Metadata.Namespace != ref.Namespace || existing.Metadata.UID == "" || existing.Metadata.DeletionTimestamp != nil || !reflect.DeepEqual(got, targetProfile) {
		return fmt.Errorf("NoPVC target profile Secret mismatch")
	}
	return nil
}

// reconcileNoPVCBlueGreen performs an automated blue-green cutover when a
// NoPVC RhizaCluster updates its primary/sidecar container image (to a
// @sha256-pinned digest) or any mutable podTemplate field (env, volumeMounts,
// probes, resources, etc.). It reuses the existing verified generation-transition
// and Service-cutover path with Automatic == nil so there is no failure-grace delay.
func reconcileNoPVCBlueGreen(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, p, installed V1Alpha2RuntimeProfile, s V1Alpha2StatusSnapshot, spec, sourceSpecRaw V1Alpha2ClusterSpec, svc object) (resultErr error) {
	path := "/api/v1/namespaces/" + ref.Namespace + "/services/" + p.Service
	if len(spec.Workload.PodTemplate.Spec.Containers) == 0 {
		return fmt.Errorf("NoPVC blue-green upgrade requires at least one container")
	}
	if s.replicaStep != nil {
		return fmt.Errorf("NoPVC blue-green upgrade blocked while replica scale step is active")
	}
	if s.repair != nil && s.repair.State == "Closed" {
		return fmt.Errorf("NoPVC blue-green upgrade blocked while 1-Pod repair is in progress")
	}
	if err := validateGuardService(svc, p.Service, spec.Workload.PodTemplate.Spec.Containers[0], p.PeerPort); err != nil {
		return err
	}
	if !guardSelector(svc, ref.UID) {
		return fmt.Errorf("unexpected recovery Service selector")
	}
	history, err := guardHistory(s)
	if err != nil {
		return err
	}
	admission, err := parseV1Alpha2Admission(s)
	if err != nil {
		return err
	}
	store := &V1Alpha2StatusStore{Kube: k}
	if err := validateV1Alpha2PodTemplate(sourceSpecRaw.Workload.PodTemplate); err != nil {
		return err
	}
	if err := validateGuardWorkload(sourceSpecRaw, p); err != nil {
		return err
	}
	source, err := guardSourceStage(s, sourceSpecRaw, p)
	if err != nil {
		return err
	}
	source.installedProfile = &installed
	sourceWriters := &guardWriters{kube: k, profile: p, source: source}
	strategy, err := guardDeploymentStrategy(s)
	if err != nil {
		return err
	}
	if strategy == guardLiveBlueGreen && ((p.GuardVersion() != BeforeAckVersion && p.GuardVersion() != AsyncVersion) || managedHTTPPort(sourceSpecRaw.Workload.PodTemplate.Spec.Containers[0]) != managedHTTPPort(spec.Workload.PodTemplate.Spec.Containers[0])) {
		return fmt.Errorf("live blue-green requires BeforeAck or Async and an unchanged client port")
	}
	sourcePods, err := sourceWriters.verifySourceWriters(ctx, source)
	if err != nil {
		return err
	}
	intent := &guardIntent{
		sourcePods:      sourcePods,
		version:         p.GuardVersion(),
		upgradeDigest:   noPVCBlueGreenDigest(spec.Workload.PodTemplate),
		liveUpgrade:     strategy == guardLiveBlueGreen,
		guardChecks:     sourceWriters,
		kube:            k,
		path:            path,
		sourceSpec:      s.object["spec"],
		sourceAuthority: s.Authority(),
	}
	intent.graphIndexes = p.Storage.LocalGraphNodePropertyIndexes
	intent.rollout, err = readGuardRollout(s)
	if err != nil {
		return err
	}
	intent.archiveCodec = guardArchiveCodec(p)
	if err := intent.bind(svc, ref, admission.Transition()); err != nil {
		return err
	}
	requestID := intent.requestID(ref)
	name := guardTargetPrefix + requestID[:40]
	_, targetProfile, targetSpec, err := plannedNoPVCBlueGreenTarget(sourceSpecRaw, spec, p, requestID)
	if err != nil {
		return err
	}
	// If a recovery Transition is already reserved, verify the destination
	// before creating any new immutable credential Secret so a mismatched
	// upgrade digest cannot leak orphaned Secrets.
	if intent.reservedTarget != "" {
		var existing struct {
			Metadata v1alpha2BootstrapMetadata
		}
		if err := k.Get(ctx, "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/"+ref.Namespace+"/rhizaclusters/"+name, &existing); err != nil {
			return fmt.Errorf("reserved recovery target unavailable for NoPVC blue-green upgrade: %w", err)
		}
		if existing.Metadata.UID != intent.reservedTarget {
			return fmt.Errorf("reserved recovery target UID mismatch for NoPVC blue-green upgrade")
		}
	}
	if err := ensureNoPVCTargetProfileSecret(ctx, k, ref, runtimeProfileKey(spec.RuntimeProfileRef), targetProfile); err != nil {
		return err
	}
	targetStageInput := source
	targetStageInput.Spec = targetSpec
	stage, err := stageGuardTarget(ctx, k, targetStageInput, targetProfile, name, requestID, intent.reservedTarget)
	if err != nil {
		return err
	}
	sourceProfileCopy := p
	targetWriters := &guardWriters{kube: k, profile: targetProfile, sourceProfile: &sourceProfileCopy, source: source, target: stage}
	intent.guardChecks = targetWriters
	t := stage.Target
	_, prefix, err := opcontract.ManagedNamespacePrefixes(source.Target.StorageRoot, ref.UID, 0, source.Target.Assignment.AssignmentID, string(source.Target.Bootstrap.ClusterID))
	if err != nil {
		return err
	}
	req := V1Alpha2BeforeAckRequest{
		Source:       ref,
		SourceRoot:   source.Target.StorageRoot,
		SourcePrefix: prefix,
		RequestID:    requestID,
		Target:       t,
		Guards:       intent,
		Automatic:    nil, // Planned blue-green upgrade: no failure-grace delay.
	}
	embeddedLiveHandoff := false
	if intent.liveUpgrade {
		externalGateway, err := hasLiveHandoffConfigMap(ctx, k, p.Service)
		if err != nil {
			return err
		}
		if externalGateway {
			req.liveDrain = func(ctx context.Context) error {
				return drainLiveGateway(ctx, k, p.Service, intent.uid, ref.UID, t.Ref.UID, requestID)
			}
		} else {
			embeddedLiveHandoff = true
			req.liveDrain = func(ctx context.Context) error {
				// Re-verify live source pod inventory right before sending
				// AdminToken so terminated/reassigned Pod IPs are never drained.
				freshPods, err := sourceWriters.verifySourceWriters(ctx, source)
				if err != nil {
					return fmt.Errorf("re-verify source writers before embedded live drain: %w", err)
				}
				return drainLiveSourcePods(ctx, guardHTTPClient(), freshPods, p.Storage.AdminToken, requestID, t.Ref.UID)
			}
			req.liveDrainAbort = func(ctx context.Context) {
				freshPods, err := sourceWriters.verifySourceWriters(ctx, source)
				if err != nil {
					return
				}
				abortLiveSourcePodsDrain(ctx, guardHTTPClient(), freshPods, p.Storage.AdminToken, requestID, t.Ref.UID)
			}
		}
		if p.GuardVersion() == AsyncVersion {
			req.liveFlush = func(ctx context.Context) (uint64, error) {
				// Re-verify live source pod inventory right before sending
				// AdminToken so terminated/reassigned Pod IPs are never probed.
				freshPods, err := sourceWriters.verifySourceWriters(ctx, source)
				if err != nil {
					return 0, fmt.Errorf("re-verify source writers before live flush: %w", err)
				}
				return flushLiveSourceArchive(ctx, guardHTTPClient(), freshPods, source.Target, p.Storage.AdminToken)
			}
		}
	}
	bucket, err := guardBucket(ctx, p)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, bucket.Close()) }()
	var result V1Alpha2BeforeAckResult
	resumed := false
	liveStarted := time.Now()
	if stage.DeploymentRV == "" {
		result, resumed, err = resumeVerifiedBeforeAckCut(ctx, store, bucket, req)
		if err != nil {
			return err
		}
	}
	if !resumed {
		result, err = executeBeforeAckRecovery(ctx, store, bucket, req, nil)
		if err != nil {
			return err
		}
	}
	forkDone := time.Now()
	if err := installGuardPin(ctx, k, targetProfile, t, result.AnchorHash); err != nil {
		return err
	}
	samePassLive := false
	var initDone, readyDone time.Time
	var readyTargetPods []object
	if stage.DeploymentRV != "" {
		members, err := CollectV1Alpha2BootstrapMembers(ctx, k, t.Ref, stage.Deployment, t.Assignment.DeploymentUID, targetProfile.InitImage, len(t.Bootstrap.Members), targetProfile.PeerPort, targetProfile)
		if err != nil || !reflect.DeepEqual(members, t.Bootstrap.Members) {
			return fmt.Errorf("blue-green target candidate changed before activation")
		}
		deploymentRV, err := refreshGuardCandidateRV(ctx, k, t.Ref, stage.Deployment, t.Assignment.DeploymentUID, stage.DeploymentGen, stage.DeploymentRV)
		if err != nil {
			return err
		}
		if _, err := InitializeV1Alpha2AuthorityWithExpectedBootstrap(ctx, store, t.Ref, stage.Deployment, stage.Spec, t.Assignment.DeploymentUID, deploymentRV, t.Assignment, t.Bootstrap); err != nil {
			return err
		}
		initDone = time.Now()
		if !intent.liveUpgrade {
			return nil
		}
		samePassLive = true
		// For planned LiveBlueGreen, avoid sleeping for the next operator poll
		// cycle: reconcile production and poll tightly until Green is Ready so
		// Service cutover completes in the same reconcile pass.
		if err := ReconcileV1Alpha2ManagedProduction(ctx, k, t.Ref); err != nil {
			return err
		}
		waitCtx, cancelWait := context.WithTimeout(ctx, 20*time.Second)
		defer cancelWait()
		delay := 150 * time.Millisecond
		const maxDelay = 400 * time.Millisecond
		for {
			pods, err := targetWriters.verifyWriters(waitCtx, stage)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if waitCtx.Err() != nil {
					return ErrV1Alpha2BootstrapPending
				}
				return err
			}
			if embeddedGuardPodsReady(pods) {
				if err := guardTargetReady(waitCtx, pods, t, targetProfile.Storage.AdminToken, result.Cut.Tip); err == nil {
					readyTargetPods = pods
					break
				}
			}
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-waitCtx.Done():
				timer.Stop()
				return ErrV1Alpha2BootstrapPending
			case <-timer.C:
			}
			delay = min(delay+100*time.Millisecond, maxDelay)
		}
		readyDone = time.Now()
	} else {
		if err := ReconcileV1Alpha2ManagedProduction(ctx, k, t.Ref); err != nil {
			return err
		}
		pods, err := targetWriters.verifyWriters(ctx, stage)
		if err != nil {
			return err
		}
		if !embeddedGuardPodsReady(pods) {
			return ErrV1Alpha2BootstrapPending
		}
		if err := guardTargetReady(ctx, pods, t, targetProfile.Storage.AdminToken, result.Cut.Tip); err != nil {
			return err
		}
		readyTargetPods = pods
	}
	target, err := LoadV1Alpha2Admission(ctx, store, t.Ref)
	if err != nil {
		return err
	}
	var evidence struct{ Anchor string }
	if json.Unmarshal(target.Evidence(), &evidence) != nil || evidence.Anchor != hex.EncodeToString(result.AnchorHash[:]) || hasV1Alpha2Transition(target.Transition()) || target.Authority().Binding.DeploymentUID != t.Assignment.DeploymentUID || target.Authority().Binding.StorageID != t.Assignment.StorageID || target.Authority().Generation != 0 {
		return fmt.Errorf("target has not consumed verified blue-green cutover evidence")
	}
	reserved, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		return err
	}
	if err := verifyBeforeAckCutoverReadyWithOptions(ctx, store, bucket, req, result, samePassLive); err != nil {
		return err
	}
	if err := stageGuardHandoff(ctx, k, reserved, t.Ref, history); err != nil {
		return err
	}
	if embeddedLiveHandoff && len(readyTargetPods) > 0 {
		// Push verified Green endpoints to live drained Blue pods before
		// switching the Service selector. Because the source archive is
		// already irreversibly sealed and Green is verified Ready, a dead or
		// restarted Blue pod must not permanently block Service cutover.
		freshSourcePods, err := sourceWriters.verifySourceWriters(ctx, source)
		if err != nil {
			log.Printf("guard_live_handoff_notify_nonfatal stage=verify_source err=%v", err)
		} else if err := notifyLiveSourcePodsHandoff(ctx, guardHTTPClient(), freshSourcePods, readyTargetPods, p.Storage.AdminToken, requestID, t.Ref.UID); err != nil {
			log.Printf("guard_live_handoff_notify_nonfatal stage=notify err=%v", err)
		}
	}
	applyGuardCutover(svc, reserved, t.Ref, result, history)
	if err := k.Put(ctx, path, svc, nil); err != nil {
		return err
	}
	if samePassLive {
		log.Printf("guard_live_timing fork_ms=%d init_ms=%d ready_ms=%d cutover_ms=%d total_ms=%d",
			forkDone.Sub(liveStarted).Milliseconds(),
			initDone.Sub(forkDone).Milliseconds(),
			readyDone.Sub(initDone).Milliseconds(),
			time.Since(readyDone).Milliseconds(),
			time.Since(liveStarted).Milliseconds())
	}
	return nil
}
