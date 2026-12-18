package operator

import (
	"context"
	"encoding/hex"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

// GuardScaleRepairAuthorized permits a guarded repair startup only when the
// exact identity is already in the certified roster (a same-Pod restart), or
// when an active, approved scale-up step owns the identical closed/terminal
// add-only enrollment. Ordinary replacements are never authorized here.
func GuardScaleRepairAuthorized(a V1Alpha2AdmissionSnapshot, saved V1Alpha2RepairPlan, nodeID types.NodeID) (bool, error) {
	if hasV1Alpha2Transition(a.Transition()) {
		return false, nil
	}
	applied, err := a.AppliedVoterIDs()
	if err != nil {
		return false, err
	}
	if slices.Contains(applied, nodeID) {
		return guardScaleRestartPlanMatches(saved, nodeID), nil
	}
	step, active, err := a.ReplicaStep()
	if err != nil {
		return false, err
	}
	repair, repairOK := a.Repair()
	return guardScaleRepairAuthorizedState(applied, step, active, repair, repairOK, saved, nodeID), nil
}

func guardScaleRestartPlanMatches(saved V1Alpha2RepairPlan, nodeID types.NodeID) bool {
	if saved.Sequence != V1Alpha2RepairAdd || saved.Replacement.NodeID != nodeID || !slices.Contains(saved.FinalVoterIDs, nodeID) {
		return false
	}
	if saved.Replacement.PodUID != "" {
		podID, err := types.ManagedNodeID(saved.Replacement.PodUID)
		if err != nil || podID != nodeID {
			return false
		}
	}
	return true
}

func guardScaleRepairAuthorizedState(applied []types.NodeID, step V1Alpha2ReplicaStep, active bool, repair V1Alpha2RepairRecord, repairOK bool, saved V1Alpha2RepairPlan, nodeID types.NodeID) bool {
	if slices.Contains(applied, nodeID) {
		return guardScaleRestartPlanMatches(saved, nodeID)
	}
	if !active || step.To != step.From+1 || saved.Sequence != V1Alpha2RepairAdd ||
		saved.Generation != step.Generation || saved.DeploymentUID != step.DeploymentUID ||
		saved.ExpectedConfigID != step.ConfigID || len(saved.FinalVoterIDs) != int(step.To) ||
		saved.Replacement.NodeID != nodeID || !slices.Contains(saved.FinalVoterIDs, nodeID) {
		return false
	}
	if !repairOK || !reflect.DeepEqual(repair.Plan, saved) {
		return false
	}
	if repair.State == "Closed" {
		return true
	}
	return repair.State == "Completed" && repair.Completion != nil && repair.Completion.Kind == "Terminal" && slices.Contains(repair.Completion.FinalVoterIDs, nodeID)
}

const (
	GuardOnlyVersion      = "before-ack-guard-v1"
	AsyncGuardVersion     = "async-guard-v1"
	GenerationGuardEnv    = "RHIZA_GENERATION_GUARD"
	guardTargetPrefix     = "rhiza-dr-"
	guardAssignmentPrefix = "guard-v1-"
	guardClusterLabel     = "rhiza.mrchypark.dev/cluster-uid"
	guardGenerationLabel  = "rhiza.mrchypark.dev/generation"
)

// V1Alpha2GuardOnlyProfile selects a fixed reference or embedded writer deployment.
// The installer must trust both image digests and isolate storage credentials
// to this writer set. A mutable tag is never a capability assertion.
type V1Alpha2GuardOnlyProfile struct {
	Version     string
	WriterImage string
	Service     string
	Policy      AutoPolicy
	SQLSecret   *V1Alpha2GuardSQLSecret `json:",omitempty"`
}

func pinnedGuardImage(image string) bool {
	name, digest, ok := strings.Cut(image, "@sha256:")
	return ok && name != "" && !strings.ContainsAny(name, " @\t\n") && validInitDigest(digest) && digest != strings.Repeat("0", 64)
}

func guardVersionFor(d types.ObjectStoreDurability) string {
	switch d {
	case types.ObjectStoreDurabilityBeforeAck:
		return GuardOnlyVersion
	case types.ObjectStoreDurabilityAsync:
		return AsyncGuardVersion
	}
	return ""
}

func guardRequiresSQLSecret(p V1Alpha2RuntimeProfile) bool {
	return !p.EmbeddedRuntime && p.GuardOnly != nil && p.GuardOnly.Version == GuardOnlyVersion
}

func validateGuardProfile(p V1Alpha2RuntimeProfile) error {
	g := p.GuardOnly
	if g == nil || g.Version == "" || g.Version != guardVersionFor(p.Storage.ObjStoreDurability) ||
		g.Policy.AllowDataLoss != (g.Version == AsyncGuardVersion) {
		return fmt.Errorf("guard version, explicit durability and loss policy must match")
	}
	if !pinnedGuardImage(p.InitImage) || !pinnedGuardImage(g.WriterImage) ||
		!validNamespace(g.Service) || p.Storage.AdminToken == "" ||
		g.Policy.FailureGraceSeconds <= 0 || g.Policy.FailureGraceSeconds > maxPolicySeconds || g.Policy.CooldownSeconds <= 0 || g.Policy.CooldownSeconds > maxPolicySeconds || g.Policy.MaxRecoveriesPerDay < 0 {
		return fmt.Errorf("guard-only recovery requires pinned images and a bounded policy")
	}
	if guardRequiresSQLSecret(p) && (g.SQLSecret == nil || !validGuardSQLSecret(*g.SQLSecret, p.ProfileSecretName)) {
		return fmt.Errorf("before-ack guard requires a bound SQL Secret")
	}
	if (p.EmbeddedRuntime || g.Version == GuardOnlyVersion) && !ValidGuardBearerToken(p.Storage.AdminToken) {
		return fmt.Errorf("guard requires a valid admin bearer token")
	}
	if !guardRequiresSQLSecret(p) && g.SQLSecret != nil {
		return fmt.Errorf("SQL Secret is exclusive to the before-ack reference host")
	}
	return ValidateV1Alpha2ApplicationProfile(p.ApplicationProtocol, p.EvidenceFormat)
}

func validateGuardWorkload(spec V1Alpha2ClusterSpec, p V1Alpha2RuntimeProfile) error {
	if err := validateGuardProfile(p); err != nil {
		return err
	}
	c := spec.Workload.PodTemplate.Spec.Containers
	if spec.PersistentVolume != nil || spec.RuntimeProfileRef == nil || spec.RuntimeProfileRef.Name != p.ProfileSecretName || spec.ApplicationProtocol != p.ApplicationProtocol ||
		len(c) != 1 {
		return fmt.Errorf("guard-only recovery requires a pinned writer and immutable profile")
	}
	return validateGuardContainer(c[0], p)
}

func validateGuardContainer(c V1Alpha2Container, p V1Alpha2RuntimeProfile) error {
	if c.Image != p.GuardOnly.WriterImage {
		return fmt.Errorf("guard-only writer image mismatch")
	}
	if !p.EmbeddedRuntime {
		if len(c.Command)+len(c.Args)+len(c.Env) != 0 {
			return fmt.Errorf("guarded reference host cannot override its invocation")
		}
		return nil
	}
	if err := validateV1Alpha2Env(c.Env); err != nil {
		return err
	}
	for _, e := range c.Env {
		if e.Name == "RHIZA_APP_MODE" && e.Value != nil && *e.Value == "managed" && len(e.ValueFrom) == 0 {
			continue
		}
		if strings.HasPrefix(e.Name, "RHIZA_") {
			return fmt.Errorf("guarded embedded runtime reserves RHIZA_ environment")
		}
	}
	if c.ReadinessProbe == nil || c.ReadinessProbe.HTTPGet == nil {
		return fmt.Errorf("guarded application requires HTTP readiness")
	}
	port := c.ReadinessProbe.HTTPGet.Port
	if port < 1 || port > 65535 || int(port) == p.PeerPort {
		return fmt.Errorf("invalid guarded application port")
	}
	for _, entry := range c.Ports {
		if entry.Name == "http" || entry.Name == "" {
			if entry.ContainerPort != port || (entry.Protocol != "" && !strings.EqualFold(entry.Protocol, "TCP")) {
				return fmt.Errorf("guarded HTTP and readiness ports must agree")
			}
			return nil
		}
	}
	return fmt.Errorf("guarded embedded application requires an HTTP port")
}

func guardArchiveCodec(p V1Alpha2RuntimeProfile) string {
	if p.Storage.ObjStoreArchiveInline {
		return recovery.ArchiveCodecInlineS2
	}
	if p.Storage.ObjStoreArchiveCompression {
		return recovery.ArchiveCodecS2
	}
	return ""
}

func guardAssignmentID(ref V1Alpha2ClusterRef, deployment string, p V1Alpha2RuntimeProfile) string {
	g := p.GuardOnly
	fields := []string{g.Version, ref.Namespace, ref.Name, ref.UID, deployment, p.InitImage, g.WriterImage, p.ProfileSecretName, p.ApplicationProtocol, g.Service}
	if codec := guardArchiveCodec(p); codec != "" {
		fields = append(fields, "archive-codec-v1", codec)
	}
	if indexes := p.Storage.LocalGraphNodePropertyIndexes; len(indexes) != 0 {
		fields = append(fields, "graph-indexes-v1", hashJSON(indexes))
	}
	if p.EmbeddedRuntime {
		fields = append(fields, "embedded-v1")
	} else if guardRequiresSQLSecret(p) {
		fields = append(fields, g.SQLSecret.Name, g.SQLSecret.Key, g.SQLSecret.UID, g.SQLSecret.SHA256)
	}
	return guardAssignmentPrefix + hashJSON(fields)
}

func guardPinName(ref V1Alpha2ClusterRef) string { return "rhiza-anchor-" + hashJSON(ref)[:40] }

// ManagedGenerationGuard binds the installed profile, process environment and
// immutable genesis assignment. A replacement may never fall back to E0.
func ManagedGenerationGuard(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, p V1Alpha2RuntimeProfile, plan V1Alpha2ApplicationInitPlan, env string) (bool, [32]byte, error) {
	var pin [32]byte
	if p.GuardOnly == nil {
		if env != "" || strings.HasPrefix(plan.AssignmentID, guardAssignmentPrefix) {
			return false, pin, fmt.Errorf("generation guard profile missing")
		}
		return false, pin, nil
	}
	if err := validateGuardProfile(p); err != nil {
		return false, pin, err
	}
	if env != p.GuardOnly.Version || plan.ClusterUID != ref.UID || plan.Generation != 0 || plan.AssignmentID != guardAssignmentID(ref, plan.DeploymentUID, p) {
		return false, pin, fmt.Errorf("guard-only process differs from original deployment")
	}
	if !strings.HasPrefix(ref.Name, guardTargetPrefix) {
		return true, pin, nil
	}
	if k == nil || k.Namespace != ref.Namespace {
		return false, pin, fmt.Errorf("missing recovery anchor client")
	}
	var cm object
	if err := k.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/configmaps/"+guardPinName(ref), &cm); err != nil {
		return false, pin, err
	}
	raw := str(nested(cm, "data", "anchor"))
	if cm["immutable"] != true || nested(cm, "metadata", "deletionTimestamp") != nil || str(nested(cm, "metadata", "name")) != guardPinName(ref) || str(nested(cm, "metadata", "namespace")) != ref.Namespace ||
		str(nested(cm, "data", "assignment")) != hashJSON(plan) || !validInitDigest(raw) {
		return false, pin, fmt.Errorf("recovery anchor is missing or mismatched")
	}
	if _, err := hex.Decode(pin[:], []byte(raw)); err != nil || pin == ([32]byte{}) {
		return false, [32]byte{}, fmt.Errorf("invalid recovery anchor")
	}
	return true, pin, nil
}
