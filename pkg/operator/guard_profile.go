package operator

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/mrchypark/rhiza/internal/types"
)

const (
	GuardOnlyVersion      = "before-ack-guard-v1"
	AsyncGuardVersion     = "async-guard-v1"
	GenerationGuardEnv    = "RHIZA_GENERATION_GUARD"
	guardTargetPrefix     = "rhiza-dr-"
	guardAssignmentPrefix = "guard-v1-"
	guardClusterLabel     = "rhiza.mrchypark.dev/cluster-uid"
	guardGenerationLabel  = "rhiza.mrchypark.dev/generation"
)

// V1Alpha2GuardOnlyProfile selects a new reference-host-only deployment.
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

func validateGuardProfile(p V1Alpha2RuntimeProfile) error {
	g := p.GuardOnly
	if g == nil || g.Version == "" || g.Version != guardVersionFor(p.Storage.ObjStoreDurability) ||
		g.Policy.AllowDataLoss != (g.Version == AsyncGuardVersion) {
		return fmt.Errorf("guard version, explicit durability and loss policy must match")
	}
	if p.EmbeddedRuntime || !pinnedGuardImage(p.InitImage) || !pinnedGuardImage(g.WriterImage) ||
		!validNamespace(g.Service) || p.Storage.AdminToken == "" ||
		g.Policy.FailureGraceSeconds <= 0 || g.Policy.FailureGraceSeconds > maxPolicySeconds || g.Policy.CooldownSeconds <= 0 || g.Policy.CooldownSeconds > maxPolicySeconds || g.Policy.MaxRecoveriesPerDay <= 0 {
		return fmt.Errorf("guard-only recovery requires pinned reference images and a bounded policy")
	}
	if g.Version == GuardOnlyVersion && (g.SQLSecret == nil || !validGuardSQLSecret(*g.SQLSecret, p.ProfileSecretName)) {
		return fmt.Errorf("before-ack guard requires a bound SQL Secret")
	}
	if g.Version == GuardOnlyVersion && !ValidGuardBearerToken(p.Storage.AdminToken) {
		return fmt.Errorf("before-ack guard requires a valid admin bearer token")
	}
	if g.Version == AsyncGuardVersion && g.SQLSecret != nil {
		return fmt.Errorf("async guard does not support the before-ack SQL Secret contract")
	}
	return ValidateV1Alpha2ApplicationProfile(p.ApplicationProtocol, p.EvidenceFormat)
}

func validateGuardWorkload(spec V1Alpha2ClusterSpec, p V1Alpha2RuntimeProfile) error {
	if err := validateGuardProfile(p); err != nil {
		return err
	}
	c := spec.Workload.PodTemplate.Spec.Containers
	if spec.PersistentVolume != nil || spec.RuntimeProfileRef == nil || spec.RuntimeProfileRef.Name != p.ProfileSecretName || spec.ApplicationProtocol != p.ApplicationProtocol ||
		len(c) != 1 || c[0].Image != p.GuardOnly.WriterImage || len(c[0].Command)+len(c[0].Args)+len(c[0].Env) != 0 {
		return fmt.Errorf("guard-only recovery requires a fixed reference host and immutable profile")
	}
	return nil
}

func guardAssignmentID(ref V1Alpha2ClusterRef, deployment string, p V1Alpha2RuntimeProfile) string {
	g := p.GuardOnly
	fields := []string{g.Version, ref.Namespace, ref.Name, ref.UID, deployment, p.InitImage, g.WriterImage, p.ProfileSecretName, p.ApplicationProtocol, g.Service}
	if g.Version == GuardOnlyVersion {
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
