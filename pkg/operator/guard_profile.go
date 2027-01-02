package operator

import (
	"context"
	"encoding/hex"
	"fmt"
	"reflect"
	"slices"
	"strings"

	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

// GuardScaleRepairAuthorized checks the certified roster for a restart or
// the exact repair intent for a new enrollment. A restart still requires the
// runtime to verify the live Pod binding, immutable origin and adopted WAL.
func GuardScaleRepairAuthorized(a V1Alpha2AdmissionSnapshot, saved V1Alpha2RepairPlan, nodeID opcontract.NodeID) (bool, error) {
	if hasV1Alpha2Transition(a.Transition()) {
		return false, nil
	}
	applied, err := a.AppliedVoterIDs()
	if err != nil {
		return false, err
	}
	if slices.Contains(applied, nodeID) {
		if guardScaleRestartPlanMatches(saved, nodeID) {
			return true, nil
		}
		repair, ok := a.Repair()
		if !ok || !repairMatchesAuthority(repair.Plan, a.Authority()) ||
			saved.Replacement.NodeID != nodeID || !slices.Contains(saved.FinalVoterIDs, nodeID) ||
			!repairMatchesAuthority(saved, a.Authority()) || validateV1Alpha2RepairPlan(a.status, saved, false) != nil {
			return false, nil
		}
		if reflect.DeepEqual(repair.Plan, saved) {
			return repair.State == "Completed" && repair.Completion != nil && repair.Completion.Kind == "Terminal", nil
		}
		return guardRetainedVoterRestart(a.status.appliedVoterIDs, repair, saved), nil
	}
	step, active, err := a.ReplicaStep()
	if err != nil {
		return false, err
	}
	repair, repairOK := a.Repair()
	return guardScaleRepairAuthorizedState(applied, step, active, repair, repairOK, saved, nodeID), nil
}

// A later repair replaces the status record, not the immutable local adoption.
// Require an explicit certified roster (not bootstrap fallback) and a voter
// retained by the later plan. Both plans passed the bounded config ID check.
func guardRetainedVoterRestart(applied []opcontract.NodeID, r V1Alpha2RepairRecord, saved V1Alpha2RepairPlan) bool {
	id := saved.Replacement.NodeID
	if saved.Sequence != V1Alpha2RepairAddThenRemove || r.Plan.ExpectedConfigID < saved.ExpectedConfigID+2 ||
		!slices.Contains(applied, id) || !slices.Contains(r.Plan.FinalVoterIDs, id) || r.Plan.Replacement.NodeID == id {
		return false
	}
	seq := repairSequence(r.Plan)
	h := r.PreparedHandoff
	sourceRoster := func() []opcontract.NodeID {
		source := slices.Clone(r.Plan.FinalVoterIDs)
		if seq != V1Alpha2RepairLeave {
			source = slices.DeleteFunc(source, func(v opcontract.NodeID) bool { return v == r.Plan.Replacement.NodeID })
		}
		if seq != V1Alpha2RepairAdd {
			source = append(source, r.Plan.OldNodeID)
			slices.Sort(source)
		}
		return source
	}
	switch r.State {
	case "Completed":
		if r.Completion == nil || r.Completion.Kind != "Terminal" {
			return false
		}
		if !slices.Equal(applied, r.Completion.FinalVoterIDs) {
			if (seq != V1Alpha2RepairAdd && seq != V1Alpha2RepairLeave) || !slices.Equal(applied, sourceRoster()) {
				return false
			}
		}
	case "Closed", "Aborted":
		if r.State == "Aborted" && (r.Completion == nil || r.Completion.Kind != "Abort" ||
			r.Completion.ConfigID != r.Plan.ExpectedConfigID || r.AddCompletion != nil) {
			return false
		}
		// Before the handoff the surviving peer can be required to form the
		// quorum that publishes it. Verify the exact pre-operation roster.
		if !slices.Equal(applied, sourceRoster()) {
			return false
		}
		if h == nil {
			return (r.State == "Closed" && r.Completion == nil && r.AddCompletion == nil) || r.State == "Aborted"
		}
	default:
		return false
	}
	if h == nil {
		return false
	}
	roster := h.PreparedConfig
	if seq == V1Alpha2RepairLeave || seq == V1Alpha2RepairRemoveThenAdd {
		if seq == V1Alpha2RepairLeave && r.Completion != nil && (h.RemoveTerminalSlot != r.Completion.Slot || h.RemoveTerminalHash != r.Completion.Hash ||
			uint64(h.Survivors.ConfigID) != r.Completion.ConfigID) {
			return false
		}
		roster = &h.Survivors
	}
	if roster == nil {
		return false
	}
	member, ok := roster.MemberSet()[id]
	return ok && member.WALIdentity != "" && member.PublicKey == saved.Replacement.PublicKey &&
		member.PeerURL == saved.Replacement.PeerURL
}

func guardScaleRestartPlanMatches(saved V1Alpha2RepairPlan, nodeID opcontract.NodeID) bool {
	if saved.Sequence != V1Alpha2RepairAdd || saved.Replacement.NodeID != nodeID || !slices.Contains(saved.FinalVoterIDs, nodeID) {
		return false
	}
	if saved.Replacement.PodUID != "" {
		podID, err := opcontract.ManagedNodeID(saved.Replacement.PodUID)
		if err != nil || podID != nodeID {
			return false
		}
	}
	return true
}

func guardScaleRepairAuthorizedState(applied []opcontract.NodeID, step V1Alpha2ReplicaStep, active bool, repair V1Alpha2RepairRecord, repairOK bool, saved V1Alpha2RepairPlan, nodeID opcontract.NodeID) bool {
	if slices.Contains(applied, nodeID) {
		return guardScaleRestartPlanMatches(saved, nodeID)
	}
	if !active && repairOK && reflect.DeepEqual(repair.Plan, saved) &&
		(saved.Sequence == V1Alpha2RepairAddThenRemove || saved.Sequence == V1Alpha2RepairRemoveThenAdd) &&
		saved.Replacement.NodeID == nodeID && slices.Contains(saved.FinalVoterIDs, nodeID) {
		if repair.State == "Closed" {
			return true
		}
		return repair.State == "Completed" && repair.Completion != nil && repair.Completion.Kind == "Terminal" && slices.Contains(repair.Completion.FinalVoterIDs, nodeID)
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
	BeforeAckVersion      = "before-ack-v1"
	AsyncVersion          = "async-v1"
	GenerationGuardEnv    = "RHIZA_GENERATION_GUARD"
	guardTargetPrefix     = "rhiza-dr-"
	guardAssignmentPrefix = "guard-v1-"
	guardClusterLabel     = "rhiza.mrchypark.dev/cluster-uid"
	guardGenerationLabel  = "rhiza.mrchypark.dev/generation"
)

// HasGuardProfile reports whether the runtime profile carries NoPVC
// generation-guard settings (writer image, stable Service, or recovery policy).
func (p V1Alpha2RuntimeProfile) HasGuardProfile() bool {
	return p.WriterImage != "" || p.Service != "" || p.Policy != (AutoPolicy{})
}

// GuardVersion returns the generation-guard protocol version derived from
// Storage.ObjStoreDurability.
func (p V1Alpha2RuntimeProfile) GuardVersion() string {
	return guardVersionFor(p.Storage.ObjStoreDurability)
}

func pinnedGuardImage(image string) bool {
	name, digest, ok := strings.Cut(image, "@sha256:")
	return ok && name != "" && !strings.ContainsAny(name, " @\t\n") && validInitDigest(digest) && digest != strings.Repeat("0", 64)
}

func guardVersionFor(d opcontract.ObjectStoreDurability) string {
	switch d {
	case opcontract.ObjectStoreDurabilityBeforeAck:
		return BeforeAckVersion
	case opcontract.ObjectStoreDurabilityAsync:
		return AsyncVersion
	}
	return ""
}

func validateGuardProfile(p V1Alpha2RuntimeProfile) error {
	version := p.GuardVersion()
	if !p.HasGuardProfile() || version == "" ||
		p.Policy.AllowDataLoss != (version == AsyncVersion) {
		return fmt.Errorf("guard version, explicit durability and loss policy must match")
	}
	if !pinnedGuardImage(p.InitImage) || !pinnedGuardImage(p.WriterImage) ||
		!validNamespace(p.Service) || p.Storage.AdminToken == "" ||
		p.Policy.FailureGraceSeconds < 0 || p.Policy.FailureGraceSeconds > maxPolicySeconds || p.Policy.CooldownSeconds <= 0 || p.Policy.CooldownSeconds > maxPolicySeconds || p.Policy.MaxRecoveriesPerDay < 0 {
		return fmt.Errorf("guard-only recovery requires pinned images and a bounded policy")
	}
	if !ValidGuardBearerToken(p.Storage.AdminToken) {
		return fmt.Errorf("guard requires a valid admin bearer token")
	}
	return ValidateV1Alpha2ApplicationProfile(p.ApplicationProtocol, p.EvidenceFormat)
}

func validateGuardWorkload(spec V1Alpha2ClusterSpec, p V1Alpha2RuntimeProfile) error {
	if err := validateGuardProfile(p); err != nil {
		return err
	}
	c := spec.Workload.PodTemplate.Spec.Containers
	if spec.PersistentVolume != nil || spec.RuntimeProfileRef == nil || spec.RuntimeProfileRef.Name != p.ProfileSecretName || spec.ApplicationProtocol != p.ApplicationProtocol ||
		len(c) == 0 {
		return fmt.Errorf("guard-only recovery requires a pinned writer and immutable profile")
	}
	return validateGuardContainer(c[0], p)
}

func validateGuardContainer(c V1Alpha2Container, p V1Alpha2RuntimeProfile) error {
	if c.Image != p.WriterImage {
		return fmt.Errorf("guard-only writer image mismatch")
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
	if c.ReadinessProbe == nil {
		port := managedHTTPPort(c)
		if port < 1 || port > 65535 || int(port) == p.PeerPort {
			return fmt.Errorf("invalid guarded application port")
		}
		return nil
	}
	if c.ReadinessProbe.HTTPGet == nil {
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
	fields := []string{p.GuardVersion(), ref.Namespace, ref.Name, ref.UID, deployment, p.InitImage, p.WriterImage, p.ProfileSecretName, p.ApplicationProtocol, p.Service}
	if codec := guardArchiveCodec(p); codec != "" {
		fields = append(fields, "archive-codec-v1", codec)
	}
	if indexes := p.Storage.LocalGraphNodePropertyIndexes; len(indexes) != 0 {
		fields = append(fields, "graph-indexes-v1", hashJSON(indexes))
	}
	fields = append(fields, "embedded-v1")
	return guardAssignmentPrefix + hashJSON(fields)
}

func guardPinName(ref V1Alpha2ClusterRef) string { return "rhiza-anchor-" + hashJSON(ref)[:40] }

// ManagedGenerationGuard binds the installed profile, process environment and
// immutable genesis assignment. A replacement may never fall back to E0.
func ManagedGenerationGuard(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, p V1Alpha2RuntimeProfile, plan V1Alpha2ApplicationInitPlan, env string) (bool, [32]byte, error) {
	var pin [32]byte
	if !p.HasGuardProfile() {
		if env != "" || strings.HasPrefix(plan.AssignmentID, guardAssignmentPrefix) || strings.HasPrefix(plan.AssignmentID, guardSeedAssignmentPrefix) {
			return false, pin, fmt.Errorf("generation guard profile missing")
		}
		return false, pin, nil
	}
	if err := validateGuardProfile(p); err != nil {
		return false, pin, err
	}
	isSeed := strings.HasPrefix(plan.AssignmentID, guardSeedAssignmentPrefix)
	validID := plan.AssignmentID == guardAssignmentID(ref, plan.DeploymentUID, p)
	if isSeed {
		validID = validSeedAssignmentID(plan.AssignmentID, guardSeedAssignmentBase(ref, plan.DeploymentUID, p))
	}
	if env != p.GuardVersion() || plan.ClusterUID != ref.UID || plan.Generation != 0 || !validID {
		return false, pin, fmt.Errorf("guard-only process differs from original deployment")
	}
	if !strings.HasPrefix(ref.Name, guardTargetPrefix) && !isSeed {
		return true, pin, nil
	}
	return readManagedAnchorPin(ctx, k, ref, plan)
}

func readManagedAnchorPin(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, plan V1Alpha2ApplicationInitPlan) (bool, [32]byte, error) {
	var pin [32]byte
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
