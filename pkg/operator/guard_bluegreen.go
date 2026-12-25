package operator

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"

	storage "github.com/mrchypark/rhiza/internal/objstore"
)

func isNoPVCImageUpgrade(spec V1Alpha2ClusterSpec, p V1Alpha2RuntimeProfile) bool {
	if spec.ManagedPVC() || !p.HasGuardProfile() {
		return false
	}
	c := spec.Workload.PodTemplate.Spec.Containers
	return len(c) >= 1 && c[0].Image != p.WriterImage && pinnedGuardImage(c[0].Image)
}

func noPVCBlueGreenDigest(tpl V1Alpha2PodTemplate) string {
	return hashJSON(tpl)
}

type noPVCDeploymentTemplate struct {
	Metadata *V1Alpha2PodMetadata `json:"metadata,omitempty"`
	Spec     struct {
		Containers                    []V1Alpha2Container `json:"containers"`
		Volumes                       []json.RawMessage   `json:"volumes,omitempty"`
		NodeSelector                  map[string]string   `json:"nodeSelector,omitempty"`
		Tolerations                   []json.RawMessage   `json:"tolerations,omitempty"`
		Affinity                      json.RawMessage     `json:"affinity,omitempty"`
		PriorityClassName             string              `json:"priorityClassName,omitempty"`
		TerminationGracePeriodSeconds *int64              `json:"terminationGracePeriodSeconds,omitempty"`
	} `json:"spec"`
}

func noPVCPodTemplateChanged(live noPVCDeploymentTemplate, wantTpl V1Alpha2PodTemplate, p V1Alpha2RuntimeProfile) (bool, error) {
	liveContainers := live.Spec.Containers
	wantContainers := wantTpl.Spec.Containers
	if len(liveContainers) != len(wantContainers) || len(wantContainers) == 0 {
		return false, fmt.Errorf("NoPVC blue-green container set changed")
	}
	changed := false
	for i, c := range liveContainers {
		want := wantContainers[i]
		if c.Name != want.Name {
			return false, fmt.Errorf("NoPVC blue-green container identity changed")
		}
		if c.Image != want.Image {
			if !pinnedGuardImage(want.Image) {
				return false, fmt.Errorf("NoPVC blue-green upgrade requires a @sha256-pinned target image")
			}
			changed = true
		}
		changed = changed ||
			!containerResourcesEqual(c.Resources, want.Resources) ||
			!normalizedPortsEqual(c.Ports, want.Ports) ||
			!volumeMountsEqual(auxVolumeMounts(c.VolumeMounts), want.VolumeMounts) ||
			!slices.Equal(c.Command, want.Command) ||
			!slices.Equal(c.Args, want.Args) ||
			!embeddedEnvEqual(c.Env, want.Env)
		if i == 0 {
			wantProbe := want.ReadinessProbe
			if wantProbe == nil {
				wantProbe = &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Port: managedHTTPPort(want), Path: "/readyz"}}
			}
			changed = changed || !embeddedProbeEqual(c.ReadinessProbe, wantProbe)
		}
	}
	if !changed {
		changed = !podMetadataEqual(live.Metadata, wantTpl.Metadata) ||
			!auxVolumesEqual(live.Spec.Volumes, wantTpl.Spec.Volumes) ||
			!stringMapEqual(live.Spec.NodeSelector, wantTpl.Spec.NodeSelector) ||
			!jsonSliceEqual(live.Spec.Tolerations, wantTpl.Spec.Tolerations) ||
			!optionalJSONEqual(live.Spec.Affinity, wantTpl.Spec.Affinity) ||
			live.Spec.PriorityClassName != wantTpl.Spec.PriorityClassName ||
			effectiveGracePeriod(live.Spec.TerminationGracePeriodSeconds) != effectiveGracePeriod(wantTpl.Spec.TerminationGracePeriodSeconds)
	}
	return changed, nil
}

func stripOperatorInjectedEnv(env []V1Alpha2EnvVar) []V1Alpha2EnvVar {
	var out []V1Alpha2EnvVar
	for _, e := range env {
		switch e.Name {
		case "POD_UID", "POD_NAME", "POD_NAMESPACE", "RHIZA_CLUSTER_NAME", "RHIZA_CLUSTER_UID", GenerationGuardEnv:
			continue
		}
		out = append(out, e)
	}
	return out
}

func stripReservedVolumes(volumes []json.RawMessage) []json.RawMessage {
	var out []json.RawMessage
	for _, raw := range volumes {
		var vol struct {
			Name string `json:"name"`
		}
		if json.Unmarshal(raw, &vol) == nil && isReservedPodVolume(vol.Name) {
			continue
		}
		out = append(out, raw)
	}
	return out
}

func noPVCSourceSpecFromDeployment(spec V1Alpha2ClusterSpec, live noPVCDeploymentTemplate, p V1Alpha2RuntimeProfile) V1Alpha2ClusterSpec {
	sourceSpec := spec
	var meta *V1Alpha2PodMetadata
	if live.Metadata != nil {
		labels := map[string]string{}
		for k, v := range live.Metadata.Labels {
			if !strings.HasPrefix(k, "rhiza.mrchypark.dev/") {
				labels[k] = v
			}
		}
		ann := rolloutIndependentAnnotations(live.Metadata.Annotations)
		if len(labels) > 0 || len(ann) > 0 {
			meta = &V1Alpha2PodMetadata{}
			if len(labels) > 0 {
				meta.Labels = labels
			}
			if len(ann) > 0 {
				meta.Annotations = ann
			}
		}
	}
	containers := make([]V1Alpha2Container, len(live.Spec.Containers))
	for i, c := range live.Spec.Containers {
		c.Env = stripOperatorInjectedEnv(c.Env)
		c.VolumeMounts = auxVolumeMounts(c.VolumeMounts)
		if containerResourcesEqual(c.Resources, nil) {
			c.Resources = nil
		}
		if i == 0 {
			// Always bind source primary image to the immutable profile Secret.
			c.Image = p.WriterImage
			if len(c.Ports) == 0 && embeddedProbeEqual(c.ReadinessProbe, &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Port: managedHTTPPort(c), Path: "/readyz"}}) {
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
	fallbackSource := func() V1Alpha2ClusterSpec {
		src := spec
		containers := append([]V1Alpha2Container(nil), spec.Workload.PodTemplate.Spec.Containers...)
		containers[0].Image = p.WriterImage
		src.Workload.PodTemplate.Spec.Containers = containers
		return src
	}
	depName, err := V1Alpha2GenesisDeploymentName(ref.UID)
	if err != nil {
		if primaryChanged {
			return true, fallbackSource(), nil
		}
		return false, spec, nil
	}
	var rawDep object
	if err := k.Get(ctx, "/apis/apps/v1/namespaces/"+ref.Namespace+"/deployments/"+depName, &rawDep); err != nil {
		if primaryChanged {
			return true, fallbackSource(), nil
		}
		return false, spec, nil
	}
	if !guardOwner(rawDep, "RhizaCluster", ref.UID) || str(nested(rawDep, "metadata", "uid")) != s.Authority().Binding.DeploymentUID {
		if primaryChanged {
			return true, fallbackSource(), nil
		}
		return false, spec, nil
	}
	var dep struct {
		Spec struct {
			Template noPVCDeploymentTemplate `json:"template"`
		} `json:"spec"`
	}
	if json.Unmarshal(mustMarshal(rawDep), &dep) != nil {
		if primaryChanged {
			return true, fallbackSource(), nil
		}
		return false, spec, nil
	}
	changed, err := noPVCPodTemplateChanged(dep.Spec.Template, spec.Workload.PodTemplate, p)
	if err != nil {
		return false, spec, err
	}
	if !changed && !primaryChanged {
		return false, spec, nil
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
	if spec.PersistentVolume != nil || spec.RuntimeProfileRef == nil || len(c) == 0 || len(srcC) != len(c) {
		return outSourceSpec, targetProfile, targetSpec, fmt.Errorf("NoPVC blue-green upgrade requires at least one container and runtime profile")
	}
	wantImage := c[0].Image
	if !pinnedGuardImage(wantImage) {
		return outSourceSpec, targetProfile, targetSpec, fmt.Errorf("NoPVC blue-green upgrade requires a @sha256-pinned target image")
	}
	for i := range c {
		if srcC[i].Name != c[i].Name {
			return outSourceSpec, targetProfile, targetSpec, fmt.Errorf("NoPVC blue-green container identity changed")
		}
		if srcC[i].Image != c[i].Image && !pinnedGuardImage(c[i].Image) {
			return outSourceSpec, targetProfile, targetSpec, fmt.Errorf("NoPVC blue-green upgrade requires a @sha256-pinned target image")
		}
	}
	if len(requestID) < 40 {
		return outSourceSpec, targetProfile, targetSpec, fmt.Errorf("invalid blue-green upgrade request id")
	}
	if err := validateGuardWorkload(sourceSpec, p); err != nil {
		return outSourceSpec, targetProfile, targetSpec, err
	}

	secretName := noPVCTargetSecretName(requestID)
	targetProfile = p
	targetProfile.WriterImage = wantImage
	targetProfile.ProfileSecretName = secretName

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
func reconcileNoPVCBlueGreen(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, p V1Alpha2RuntimeProfile, s V1Alpha2StatusSnapshot, spec, sourceSpecRaw V1Alpha2ClusterSpec, svc object) (resultErr error) {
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
	if err := validateGuardWorkload(sourceSpecRaw, p); err != nil {
		return err
	}
	source, err := guardSourceStage(s, sourceSpecRaw, p)
	if err != nil {
		return err
	}
	sourceWriters := &guardWriters{kube: k, profile: p, source: source}
	sourcePods, err := sourceWriters.verifySourceWriters(ctx, source)
	if err != nil {
		return err
	}
	intent := &guardIntent{
		sourcePods:      sourcePods,
		version:         p.GuardVersion(),
		upgradeDigest:   noPVCBlueGreenDigest(spec.Workload.PodTemplate),
		guardChecks:     sourceWriters,
		kube:            k,
		path:            path,
		sourceSpec:      s.object["spec"],
		sourceAuthority: s.Authority(),
	}
	intent.graphIndexes = p.Storage.LocalGraphNodePropertyIndexes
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
	_, prefix, err := storage.ManagedNamespacePrefixes(source.Target.StorageRoot, ref.UID, 0, source.Target.Assignment.AssignmentID, string(source.Target.Bootstrap.ClusterID))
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
	bucket, err := guardBucket(ctx, p)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, bucket.Close()) }()
	result, err := executeBeforeAckRecovery(ctx, store, bucket, req, nil)
	if err != nil {
		return err
	}
	if err := VerifyV1Alpha2BeforeAckTarget(ctx, store, bucket, req, result); err != nil {
		return err
	}
	if err := installGuardPin(ctx, k, targetProfile, t, result.AnchorHash); err != nil {
		return err
	}
	if stage.DeploymentRV != "" {
		members, err := CollectV1Alpha2BootstrapMembers(ctx, k, t.Ref, stage.Deployment, t.Assignment.DeploymentUID, targetProfile.InitImage, len(t.Bootstrap.Members), targetProfile.PeerPort, targetProfile)
		if err != nil || !reflect.DeepEqual(members, t.Bootstrap.Members) {
			return fmt.Errorf("blue-green target candidate changed before activation")
		}
		_, err = InitializeV1Alpha2AuthorityWithExpectedBootstrap(ctx, store, t.Ref, stage.Deployment, stage.Spec, t.Assignment.DeploymentUID, stage.DeploymentRV, t.Assignment, t.Bootstrap)
		return err
	}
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
	if err := VerifyV1Alpha2BeforeAckTarget(ctx, store, bucket, req, result); err != nil {
		return err
	}
	applyGuardCutover(svc, reserved, t.Ref, result, history)
	return k.Put(ctx, path, svc, nil)
}
