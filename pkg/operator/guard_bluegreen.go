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

	storage "github.com/mrchypark/rhiza/internal/objstore"
)

func isNoPVCImageUpgrade(spec V1Alpha2ClusterSpec, p V1Alpha2RuntimeProfile) bool {
	if spec.ManagedPVC() || !p.HasGuardProfile() {
		return false
	}
	c := spec.Workload.PodTemplate.Spec.Containers
	return len(c) >= 1 && c[0].Image != p.WriterImage && pinnedGuardImage(c[0].Image)
}

// noPVCTargetSecretName derives the immutable target profile Secret name.
// Callers must pass a requestID of at least 40 characters.
func noPVCTargetSecretName(requestID string) string {
	return "rhiza-profile-" + requestID[:40]
}

func plannedNoPVCImageUpgradeTarget(spec V1Alpha2ClusterSpec, p V1Alpha2RuntimeProfile, requestID string) (sourceSpec V1Alpha2ClusterSpec, targetProfile V1Alpha2RuntimeProfile, targetSpec V1Alpha2ClusterSpec, err error) {
	if err := validateGuardProfile(p); err != nil {
		return sourceSpec, targetProfile, targetSpec, err
	}
	c := spec.Workload.PodTemplate.Spec.Containers
	if spec.PersistentVolume != nil || spec.RuntimeProfileRef == nil || len(c) == 0 {
		return sourceSpec, targetProfile, targetSpec, fmt.Errorf("NoPVC blue-green upgrade requires at least one container and runtime profile")
	}
	wantImage := c[0].Image
	if !pinnedGuardImage(wantImage) {
		return sourceSpec, targetProfile, targetSpec, fmt.Errorf("NoPVC blue-green upgrade requires a @sha256-pinned target image")
	}
	if len(requestID) < 40 {
		return sourceSpec, targetProfile, targetSpec, fmt.Errorf("invalid blue-green upgrade request id")
	}

	// Build source spec matching the currently running immutable profile image.
	sourceSpec = spec
	sourceContainers := append([]V1Alpha2Container(nil), c...)
	sourceContainers[0].Image = p.WriterImage
	sourceSpec.Workload.PodTemplate.Spec.Containers = sourceContainers
	if err := validateGuardWorkload(sourceSpec, p); err != nil {
		return sourceSpec, targetProfile, targetSpec, err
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
		return sourceSpec, targetProfile, targetSpec, err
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
// NoPVC RhizaCluster updates its container image to a new @sha256-pinned digest.
// It reuses the existing verified generation-transition and Service-cutover path
// with Automatic == nil so there is no failure-grace delay.
func reconcileNoPVCBlueGreen(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, p V1Alpha2RuntimeProfile, s V1Alpha2StatusSnapshot, spec V1Alpha2ClusterSpec, svc object) (resultErr error) {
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
	sourceSpecRaw := spec
	sourceContainers := append([]V1Alpha2Container(nil), spec.Workload.PodTemplate.Spec.Containers...)
	sourceContainers[0].Image = p.WriterImage
	sourceSpecRaw.Workload.PodTemplate.Spec.Containers = sourceContainers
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
		upgradeDigest:   spec.Workload.PodTemplate.Spec.Containers[0].Image,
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
	_, targetProfile, targetSpec, err := plannedNoPVCImageUpgradeTarget(spec, p, requestID)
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
