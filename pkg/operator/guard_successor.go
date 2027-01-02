package operator

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"
)

const (
	guardParent       = "rhiza.mrchypark.dev/recovery-parent"
	guardParentUID    = "rhiza.mrchypark.dev/recovery-parent-uid"
	guardCutover      = "rhiza.mrchypark.dev/recovery-cutover"
	guardAdoptCutover = "rhiza.mrchypark.dev/adopt-cutover-uid"
	guardHistoryLimit = 64
)

type guardCompletion struct {
	SourceUID   string    `json:"sourceUID"`
	TargetUID   string    `json:"targetUID"`
	OperationID string    `json:"operationID"`
	Anchor      string    `json:"anchor"`
	CompletedAt time.Time `json:"completedAt"`
	Planned     bool      `json:"planned,omitempty"`
}

type guardLineage []guardCompletion

func guardHistoryPolicy(p AutoPolicy) AutoPolicy {
	// A bounded lineage cannot prove a positive daily allowance above its
	// capacity. Retain the stricter effective limit, while preserving 0 (unlimited).
	if p.MaxRecoveriesPerDay > 0 {
		p.MaxRecoveriesPerDay = min(p.MaxRecoveriesPerDay, guardHistoryLimit)
	}
	return p
}

func (h guardLineage) completions() []time.Time {
	times := make([]time.Time, 0, len(h))
	planned := 0
	for i := range h {
		if h[i].Planned {
			planned++
			continue
		}
		times = append(times, h[i].CompletedAt)
	}
	// When the bounded lineage is full (guardHistoryLimit), each planned
	// blue-green entry may have displaced an older unplanned recovery at or
	// before h[0].CompletedAt. Conservatively attribute displaced entries to
	// h[0].CompletedAt so planned rollouts can never evict 24h quota evidence.
	if len(h) == guardHistoryLimit && planned > 0 {
		for range planned {
			times = append(times, h[0].CompletedAt)
		}
	}
	// A break-glass orphan promotion has unknown predecessor history: any number
	// of recoveries could have occurred in the preceding 24 hours. Conservatively
	// saturate the bounded daily allowance at the promotion timestamp so
	// automatic recovery stays gated for 24h while normal reconciliation, 1-Pod
	// repair, and planned blue-green upgrades resume immediately.
	for i := range h {
		if strings.HasPrefix(h[i].OperationID, guardBreakGlassOpPrefix) {
			for range guardHistoryLimit {
				times = append(times, h[i].CompletedAt)
			}
		}
	}
	return times
}

// Each CR has exactly one immutable incoming history, not a mutable list
// of attempts. A successor may never interpret missing history as genesis.
func guardHistory(s V1Alpha2StatusSnapshot) (guardLineage, error) {
	status, err := jsonObject(s.object["status"])
	if err != nil {
		return nil, err
	}
	raw, present := status["recoveryHistory"]
	if !strings.HasPrefix(s.ref.Name, guardTargetPrefix) {
		if present {
			return nil, fmt.Errorf("unexpected recovery history on original cluster")
		}
		return nil, nil
	}
	var history guardLineage
	if !present || decodeV1Alpha2(raw, &history) != nil || len(history) == 0 || len(history) > guardHistoryLimit || !sameJSON(raw, mustMarshal(history)) {
		return nil, fmt.Errorf("missing or malformed guarded recovery history")
	}
	seen := map[string]bool{history[0].SourceUID: true}
	operations := map[string]bool{}
	for i, c := range history {
		if !validInitString(c.SourceUID) || !validInitString(c.TargetUID) || seen[c.TargetUID] || operations[c.OperationID] ||
			!validInitString(c.OperationID) || !validInitDigest(c.Anchor) || c.CompletedAt.IsZero() ||
			i > 0 && (history[i-1].TargetUID != c.SourceUID || c.CompletedAt.Before(history[i-1].CompletedAt)) {
			return nil, fmt.Errorf("invalid guarded recovery lineage")
		}
		seen[c.TargetUID], operations[c.OperationID] = true, true
	}
	if history[len(history)-1].TargetUID != s.ref.UID {
		return nil, fmt.Errorf("guarded history belongs to another cluster")
	}
	return history, nil
}

// Written by the same Service resourceVersion CAS as the selector. This
// distinguishes a completed cutover from an arbitrary selector edit while
// the new CR is still staged. It is not a replacement for the anchor.
func guardCutoverDigest(svc object, source V1Alpha2AdmissionSnapshot, target, operation, anchor string, history guardLineage) string {
	// Bind the complete verified reservation, including any scale handoff.
	// Kubernetes may reorder object keys between observations.
	var reservation map[string]any
	d := json.NewDecoder(bytes.NewReader(source.Transition()))
	d.UseNumber()
	if d.Decode(&reservation) != nil || reservation == nil {
		return ""
	}
	return hashJSON([]any{nested(svc, "metadata", "uid"), source.Authority(), target, operation, anchor, history, reservation})
}

func guardSelected(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, p V1Alpha2RuntimeProfile) (bool, error) {
	selected, _, err := guardServiceSelection(ctx, k, ref, p)
	return selected, err
}

func guardServiceSelection(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, p V1Alpha2RuntimeProfile) (selected bool, cutoverToOther bool, err error) {
	svc, err := guardedService(ctx, k, "/api/v1/namespaces/"+ref.Namespace+"/services/"+p.Service)
	if err != nil {
		return false, false, err
	}
	if guardSelector(svc, ref.UID) {
		return true, false, nil
	}
	sel := asObject(nested(svc, "spec", "selector"))
	other := str(sel[guardClusterLabel]) != "" && str(sel[guardClusterLabel]) != ref.UID
	return false, other, nil
}

// resolveGuardSuccessorProfile returns the immutable per-generation runtime
// profile written by reconcileNoPVCBlueGreen when a successor CR references
// its own rhiza-profile-* Secret, verifying every field other than WriterImage
// and ProfileSecretName still matches the operator's base profile.
func resolveGuardSuccessorProfile(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, p V1Alpha2RuntimeProfile, spec V1Alpha2ClusterSpec) (V1Alpha2RuntimeProfile, error) {
	if spec.RuntimeProfileRef == nil || spec.RuntimeProfileRef.Name == p.ProfileSecretName || !strings.HasPrefix(spec.RuntimeProfileRef.Name, "rhiza-profile-") {
		return p, nil
	}
	if !v1alpha2Name.MatchString(spec.RuntimeProfileRef.Name) {
		return p, fmt.Errorf("invalid guarded successor profile Secret name")
	}
	var secret struct {
		Immutable bool
		Metadata  v1alpha2BootstrapMetadata
		Data      map[string][]byte
	}
	key := runtimeProfileKey(spec.RuntimeProfileRef)
	if err := k.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/secrets/"+spec.RuntimeProfileRef.Name, &secret); err != nil {
		return p, fmt.Errorf("guarded successor profile Secret unavailable: %w", err)
	}
	effective, err := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(secret.Data[key]))
	if err != nil || !secret.Immutable || secret.Metadata.Name != spec.RuntimeProfileRef.Name || secret.Metadata.Namespace != ref.Namespace || secret.Metadata.UID == "" || secret.Metadata.DeletionTimestamp != nil {
		return p, fmt.Errorf("invalid guarded successor profile Secret")
	}
	expected := p
	expected.WriterImage = effective.WriterImage
	expected.ProfileSecretName = effective.ProfileSecretName
	expected.CommittedPodTemplate = effective.CommittedPodTemplate
	if effective.CommittedPodTemplate != nil {
		if err := validateV1Alpha2PodTemplate(*effective.CommittedPodTemplate); err != nil {
			return p, fmt.Errorf("guarded successor profile committed podTemplate invalid: %w", err)
		}
	}
	if !pinnedGuardImage(effective.WriterImage) || !reflect.DeepEqual(effective, expected) {
		return p, fmt.Errorf("guarded successor profile differs from operator base profile")
	}
	return effective, nil
}

func selectedGuardSuccessor(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, p V1Alpha2RuntimeProfile) (V1Alpha2StatusSnapshot, error) {
	s, _, err := selectedGuardSuccessorWithProfile(ctx, k, ref, p)
	return s, err
}

func selectedGuardSuccessorWithProfile(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, p V1Alpha2RuntimeProfile) (V1Alpha2StatusSnapshot, V1Alpha2RuntimeProfile, error) {
	var zero V1Alpha2StatusSnapshot
	baseProfile := p
	svc, err := guardedService(ctx, k, "/api/v1/namespaces/"+ref.Namespace+"/services/"+p.Service)
	if err != nil || !guardSelector(svc, ref.UID) {
		return zero, p, err
	}
	store := &V1Alpha2StatusStore{Kube: k}
	a, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		return zero, p, err
	}
	var spec V1Alpha2ClusterSpec
	if err := json.Unmarshal(a.status.object["spec"], &spec); err != nil {
		return zero, p, err
	}
	p, err = resolveGuardSuccessorProfile(ctx, k, ref, baseProfile, spec)
	if err != nil {
		return zero, p, err
	}
	if !isNoPVCImageUpgrade(spec, p) {
		if err := validateGuardWorkload(spec, p); err != nil {
			return zero, p, err
		}
	}
	if err := validateGuardService(svc, p.Service, spec.Workload.PodTemplate.Spec.Containers[0], p.PeerPort); err != nil {
		return zero, p, err
	}
	init, err := parseV1Alpha2ApplicationInit(a.status)
	if err != nil || init.State != "Consumed" || a.Authority().Generation != 0 ||
		a.Authority().Binding.DeploymentUID != init.Plan.DeploymentUID || a.Authority().Binding.StorageID != init.Plan.StorageID {
		return zero, p, fmt.Errorf("guarded successor lacks a consumed live assignment")
	}
	boot, err := a.status.BootstrapPlan()
	if err != nil {
		return zero, p, err
	}
	plan, want, err := BuildV1Alpha2RuntimePlan(ref, spec.LogicalID, init.Plan.DeploymentUID, p, boot.Members)
	if err != nil || plan != init.Plan || !reflect.DeepEqual(boot, want) {
		return zero, p, fmt.Errorf("guarded successor runtime differs from committed plan")
	}
	guarded, pin, err := ManagedGenerationGuard(ctx, k, ref, p, plan, p.GuardVersion())
	if err != nil {
		return zero, p, err
	}
	anchor := hex.EncodeToString(pin[:])
	var evidence map[string]any
	d := json.NewDecoder(bytes.NewReader(a.Evidence()))
	d.UseNumber()
	if !guarded || pin == ([32]byte{}) || d.Decode(&evidence) != nil || evidence["Anchor"] != anchor || hashJSON(evidence) != init.InitialEvidenceDigest {
		return zero, p, fmt.Errorf("guarded successor anchor differs from consumed evidence")
	}
	var meta struct{ Annotations map[string]string }
	if err := json.Unmarshal(a.status.object["metadata"], &meta); err != nil {
		return zero, p, err
	}
	parent := V1Alpha2ClusterRef{Namespace: ref.Namespace, Name: meta.Annotations[guardParent], UID: meta.Annotations[guardParentUID]}
	id := meta.Annotations[guardSource]
	if !validInitDigest(id) || ref.Name != guardTargetPrefix+id[:40] || !v1alpha2Name.MatchString(parent.Name) || !validInitString(parent.UID) || ref.UID == parent.UID {
		return zero, p, fmt.Errorf("guarded successor identity mismatch")
	}
	status, err := jsonObject(a.status.object["status"])
	if err != nil {
		return zero, p, err
	}
	if _, present := status["recoveryHistory"]; !present {
		s, err := recordGuardCutover(ctx, store, a, svc, parent, id, anchor, plan, p)
		return s, p, err
	}
	history, err := guardHistory(a.status)
	if err != nil {
		return zero, p, err
	}
	last := history[len(history)-1]
	if last.SourceUID != parent.UID || last.Anchor != anchor {
		return zero, p, fmt.Errorf("guarded history differs from successor binding")
	}
	return a.status, p, nil
}

// A lost Service PUT response or controller crash is resolved by the next
// selected scan. Never count a rehearsal, a seal, or a failed selector CAS.
func recordGuardCutover(ctx context.Context, store *V1Alpha2StatusStore, a V1Alpha2AdmissionSnapshot, svc object, parent V1Alpha2ClusterRef, id, anchor string, plan V1Alpha2ApplicationInitPlan, p V1Alpha2RuntimeProfile) (V1Alpha2StatusSnapshot, error) {
	var zero V1Alpha2StatusSnapshot
	ref := a.status.ref
	if hasV1Alpha2Transition(a.Transition()) {
		return zero, fmt.Errorf("missing predecessor history on transitioning successor")
	}
	source, err := LoadV1Alpha2Admission(ctx, store, parent)
	if apiNotFound(err) {
		source, err = loadGuardHandoff(ctx, store.Kube, svc, parent, ref)
		if apiNotFound(err) {
			if str(asObject(nested(svc, "metadata", "annotations"))[guardPromoteOrphan]) == ref.UID {
				return promoteBreakGlassOrphan(ctx, store, a, svc, parent, id, anchor, plan, p)
			}
			source, err = archivedGuardParent(ctx, store, parent, ref, svc, plan)
		} else if errors.Is(err, errGuardHandoffMissingCutover) && str(asObject(nested(svc, "metadata", "annotations"))[guardPromoteOrphan]) == ref.UID {
			return promoteBreakGlassOrphan(ctx, store, a, svc, parent, id, anchor, plan, p)
		}
	}
	if err != nil {
		return zero, err
	}
	history, err := guardHistory(source.status)
	if err != nil {
		return zero, err
	}
	var transition struct {
		OperationID, TargetAssignment, TargetClusterUID, ServiceUID string
	}
	if json.Unmarshal(source.Transition(), &transition) != nil ||
		transition.TargetAssignment != plan.AssignmentID || transition.TargetClusterUID != ref.UID ||
		!validInitString(transition.OperationID) || !validInitString(transition.ServiceUID) || source.Authority().Owner.LogicalID != a.Authority().Owner.LogicalID {
		return zero, fmt.Errorf("guarded predecessor reservation differs from selected successor")
	}
	var sourceSpec V1Alpha2ClusterSpec
	if err := json.Unmarshal(source.status.object["spec"], &sourceSpec); err != nil {
		return zero, err
	}
	var targetSpec V1Alpha2ClusterSpec
	if err := json.Unmarshal(a.status.object["spec"], &targetSpec); err != nil {
		return zero, err
	}
	upgradeDigest := ""
	sourceSecret := ""
	if sourceSpec.RuntimeProfileRef != nil {
		sourceSecret = sourceSpec.RuntimeProfileRef.Name
	}
	// Derive whether this hop was a blue-green rollout from the parent->child
	// Secret transition so post-upgrade DR (v2 -> v2_dr) and rollbacks
	// (v2 -> v1) both match their recorded requestID.
	isBlueGreenHop := p.ProfileSecretName == noPVCTargetSecretName(id) && p.ProfileSecretName != sourceSecret
	if isBlueGreenHop {
		if p.CommittedPodTemplate != nil {
			upgradeDigest = noPVCBlueGreenDigest(*p.CommittedPodTemplate)
		} else {
			upgradeDigest = noPVCBlueGreenDigest(targetSpec.Workload.PodTemplate)
		}
	}
	intent := guardIntent{version: p.GuardVersion(), originalUID: transition.ServiceUID, upgradeDigest: upgradeDigest}
	matchedRequestID := intent.requestID(parent) == id
	if !matchedRequestID && isBlueGreenHop {
		liveIntent := guardIntent{version: p.GuardVersion(), originalUID: transition.ServiceUID, upgradeDigest: upgradeDigest, liveUpgrade: true}
		matchedRequestID = liveIntent.requestID(parent) == id
	}
	if !matchedRequestID && isBlueGreenHop {
		// Backward compatibility for in-flight primary-image upgrades started before podTemplate digesting.
		legacyIntent := guardIntent{version: p.GuardVersion(), originalUID: transition.ServiceUID, upgradeDigest: p.WriterImage}
		matchedRequestID = legacyIntent.requestID(parent) == id
	}
	digest := guardCutoverDigest(svc, source, ref.UID, transition.OperationID, anchor, history)
	if digest == "" || !matchedRequestID {
		return zero, fmt.Errorf("guarded successor lacks matching Service cutover evidence (requestID or reservation mismatch)")
	}
	gotCutover := str(nested(svc, "metadata", "annotations", guardCutover))
	if gotCutover == "" {
		if str(nested(svc, "metadata", "annotations", guardAdoptCutover)) != ref.UID {
			return zero, fmt.Errorf("guarded successor lacks matching Service cutover evidence (missing %s annotation; set %s=%s on Service %s to adopt verified cutover)", guardCutover, guardAdoptCutover, ref.UID, p.Service)
		}
		if err := stageGuardHandoff(ctx, store.Kube, source, ref, history); err != nil {
			return zero, err
		}
		meta := asObject(svc["metadata"])
		ann := asObject(meta["annotations"])
		if ann == nil {
			ann = object{}
			meta["annotations"] = ann
		}
		ann[guardCutover] = digest
		ann[guardSource] = parent.UID
		delete(ann, guardAdoptCutover)
		delete(ann, guardArmed)
		delete(ann, guardSuspect)
		delete(ann, guardManualRecover)
		svcPath := "/api/v1/namespaces/" + ref.Namespace + "/services/" + p.Service
		if err := store.Kube.Put(ctx, svcPath, svc, nil); err != nil {
			return zero, fmt.Errorf("adopt Service cutover annotation: %w", err)
		}
	} else if gotCutover != digest {
		return zero, fmt.Errorf("guarded successor lacks matching Service cutover evidence (cutover digest mismatch)")
	}
	now := time.Now().UTC()
	if len(history) > 0 && now.Before(history[len(history)-1].CompletedAt) {
		return zero, fmt.Errorf("guarded recovery completion clock regressed")
	}
	if len(history) == guardHistoryLimit {
		history = history[1:]
	}
	history = append(history, guardCompletion{SourceUID: parent.UID, TargetUID: ref.UID, OperationID: transition.OperationID, Anchor: anchor, CompletedAt: now, Planned: isBlueGreenHop})
	updated, _, err := updateV1Alpha2AdmissionStatus(ctx, store, a, func(status, _ map[string]json.RawMessage) {
		status["recoveryHistory"] = mustMarshal(history)
	})
	if err != nil {
		return zero, err
	}
	return updated.status, nil
}
