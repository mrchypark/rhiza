package operator

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"time"

	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

// ErrV1Alpha2RestoreUnsupported is returned before sealing an unsupported target.
var ErrV1Alpha2RestoreUnsupported = errors.New("managed append-only recovery requires a supported target initializer")

// A request ID alone is not a seal owner. Bind both namespaces, bootstrap
// rosters and assignments so that even a retry with rotated keys is distinct.
type beforeAckSealRequest struct {
	scale            *guardScale
	repairPreemption *guardRepairPreemption
	graphIndexes     []opcontract.GraphNodePropertyIndex
	archiveCodec     string
	guardVersion     string
	RequestID        string
	Source           V1Alpha2AuthorityView
	SourcePrefix     string
	SourceBootstrap  V1Alpha2BootstrapPlan
	SourceVoterIDs   []opcontract.NodeID `json:",omitempty"`
	Target           V1Alpha2ClusterRef
	TargetPrefix     string
	TargetAssignment V1Alpha2ApplicationInitPlan
	TargetBootstrap  V1Alpha2BootstrapPlan
}

// V1Alpha2BeforeAckTarget identifies a staged, non-serving replacement.
// A distinct CR starts at generation zero; its assignment is not the source's.
type V1Alpha2BeforeAckTarget struct {
	Ref         V1Alpha2ClusterRef
	Assignment  V1Alpha2ApplicationInitPlan
	Bootstrap   V1Alpha2BootstrapPlan
	StorageRoot string
	VoterIDs    []opcontract.NodeID
}

func bindBeforeAckTarget(a V1Alpha2AdmissionSnapshot, requestID, prefix, sourceRoot string, t V1Alpha2BeforeAckTarget) (beforeAckSealRequest, error) {
	return bindGuardedTarget(a, requestID, prefix, sourceRoot, t, BeforeAckVersion)
}

// The exported BeforeAck verifier contract cannot authorize losing ACKs.
// Only the controller's versioned intent can request an Async cut.
func (req V1Alpha2BeforeAckRequest) bindTarget(a V1Alpha2AdmissionSnapshot) (beforeAckSealRequest, error) {
	state, err := readGuardRollout(a.status)
	if err != nil {
		return beforeAckSealRequest{}, err
	}
	if state.pending != "" {
		intent, ok := req.Guards.(*guardIntent)
		if !ok || intent.rollout != state {
			return beforeAckSealRequest{}, fmt.Errorf("unverified pending rollout blocks recovery")
		}
		writers, ok := intent.guardChecks.(*guardWriters)
		if !ok || writers.source.rollingTarget == nil || writers.source.rollingTarget.CommittedPodTemplate == nil || a.status.rolloutDigest(*writers.source.rollingTarget.CommittedPodTemplate) != state.pending {
			return beforeAckSealRequest{}, fmt.Errorf("pending rollout template not verified")
		}
	}
	if intent, ok := req.Guards.(*guardIntent); ok {
		if intent.version == AsyncVersion && (req.RequestID != intent.requestID(req.Source) || req.Automatic != nil && !req.Automatic.Policy.AllowDataLoss) {
			return beforeAckSealRequest{}, fmt.Errorf("invalid Async recovery intent")
		}
		bound, err := bindGuardedTargetForIntent(a, req.RequestID, req.SourcePrefix, req.SourceRoot, req.Target, intent.version, intent)
		bound.graphIndexes = slices.Clone(intent.graphIndexes)
		bound.archiveCodec = intent.archiveCodec
		return bound, err
	}
	return bindBeforeAckTarget(a, req.RequestID, req.SourcePrefix, req.SourceRoot, req.Target)
}

func bindGuardedTarget(a V1Alpha2AdmissionSnapshot, requestID, prefix, sourceRoot string, t V1Alpha2BeforeAckTarget, version string) (beforeAckSealRequest, error) {
	return bindGuardedTargetForIntent(a, requestID, prefix, sourceRoot, t, version, nil)
}

func bindGuardedTargetForIntent(a V1Alpha2AdmissionSnapshot, requestID, prefix, sourceRoot string, t V1Alpha2BeforeAckTarget, version string, intent *guardIntent) (beforeAckSealRequest, error) {
	var zero beforeAckSealRequest
	source, err := a.status.BootstrapPlan()
	if err != nil {
		return zero, err
	}
	scale, err := guardScaleState(a.status)
	if intent == nil && a.status.replicaStep != nil {
		return zero, fmt.Errorf("active replica step blocks recovery without a GuardOnly Service intent")
	}
	if err != nil {
		return zero, err
	}
	if intent == nil && a.status.replicaStep == nil && a.status.repair != nil && a.status.repair.State == "Closed" {
		return zero, fmt.Errorf("closed repair blocks guarded recovery without a GuardOnly Service intent")
	}
	repairPreemption, err := guardRepairPreemptionState(a.status)
	if err != nil {
		return zero, err
	}
	if scale != nil {
		if !source.Reconfiguration || requestID != intent.requestID(a.status.ref) {
			return zero, fmt.Errorf("invalid scale preemption binding")
		}
		if w, ok := intent.guardChecks.(*guardWriters); ok && !w.source.scale.matches(a.status) {
			return zero, fmt.Errorf("source scale step changed after inventory verification")
		}
	}
	if repairPreemption != nil {
		if !source.Reconfiguration || requestID != intent.requestID(a.status.ref) {
			return zero, fmt.Errorf("invalid repair preemption binding")
		}
		if w, ok := intent.guardChecks.(*guardWriters); ok && !w.source.repairPreemption.matches(a.status) {
			return zero, fmt.Errorf("source repair changed after inventory verification")
		}
	}
	sourceVoterIDs, err := a.AppliedVoterIDs()
	if err != nil || !validGuardVoterIDs(sourceVoterIDs) {
		return zero, errors.Join(fmt.Errorf("certified source voter roster unavailable"), err)
	}
	if version == "" || version != guardVersionFor(source.Durability) || source.Durability != t.Bootstrap.Durability {
		return zero, fmt.Errorf("recovery requires identical guarded source and target durability")
	}
	init, err := parseV1Alpha2ApplicationInit(a.status)
	if err != nil {
		return zero, err
	}
	auth := a.Authority()
	if init.State != "Consumed" || init.Plan.ClusterUID != auth.Owner.UID || init.Plan.Generation != auth.Generation ||
		init.Plan.DeploymentUID != auth.Binding.DeploymentUID || init.Plan.StorageID != auth.Binding.StorageID {
		return zero, fmt.Errorf("recovery requires current consumed source assignment")
	}
	_, expected, err := opcontract.ManagedNamespacePrefixes(sourceRoot, auth.Owner.UID, auth.Generation, init.Plan.AssignmentID, string(source.ClusterID))
	if err != nil || expected != prefix {
		return zero, fmt.Errorf("source namespace differs from assignment")
	}
	if !validNamespace(t.Ref.Namespace) || !v1alpha2Name.MatchString(t.Ref.Name) ||
		t.Ref.Name == auth.Owner.Name && t.Ref.Namespace == auth.Owner.Namespace ||
		t.Assignment.PhysicalBinding == source.PhysicalBinding ||
		t.Bootstrap.Reconfiguration != source.Reconfiguration {
		return zero, fmt.Errorf("replacement requires an isolated managed binding")
	}
	plan, err := NewV1Alpha2ApplicationInitPlan(t.Ref, auth.Owner.LogicalID, t.Assignment.DeploymentUID, t.Assignment.AssignmentID, t.Assignment.PhysicalBinding, t.Assignment.BootstrapPlanDigest, t.Assignment.EvidenceFormat)
	plan.ApplicationProtocol = init.Plan.ApplicationProtocol
	if err != nil || plan != t.Assignment {
		return zero, fmt.Errorf("replacement initialization plan mismatch")
	}
	_, targetPrefix, err := opcontract.ManagedNamespacePrefixes(t.StorageRoot, t.Ref.UID, 0, plan.AssignmentID, string(t.Bootstrap.ClusterID))
	if err != nil {
		return zero, err
	}
	length, err := a.TargetVoterCount()
	if scale != nil {
		length = int(scale.step.From)
	}
	if err != nil || length != len(sourceVoterIDs) || length != len(t.Bootstrap.Members) {
		return zero, fmt.Errorf("unsupported changed voter target")
	}
	t.Bootstrap.Members = slices.Clone(t.Bootstrap.Members)
	keys := map[quepaxa.PublicKey]bool{}
	for _, next := range t.Bootstrap.Members {
		if next.Member.PublicKey == (quepaxa.PublicKey{}) || keys[next.Member.PublicKey] {
			return zero, fmt.Errorf("replacement requires distinct nonempty public keys")
		}
		keys[next.Member.PublicKey] = true
	}
	for _, old := range source.Members {
		for _, next := range t.Bootstrap.Members {
			if old.PodUID == next.PodUID || old.Member.PublicKey == next.Member.PublicKey {
				return zero, fmt.Errorf("replacement reuses source member")
			}
		}
	}
	sourceIDs := make(map[opcontract.NodeID]bool, len(sourceVoterIDs))
	for _, id := range sourceVoterIDs {
		sourceIDs[id] = true
	}
	if repairPreemption != nil {
		sourceIDs[repairPreemption.replacementNode] = true
	}
	for _, next := range t.Bootstrap.Members {
		id, idErr := opcontract.ManagedNodeID(next.PodUID)
		if idErr != nil || sourceIDs[opcontract.NodeID(id)] {
			return zero, errors.Join(fmt.Errorf("replacement reuses current source member"), idErr)
		}
		if repairPreemption != nil && (next.PodUID == repairPreemption.replacementUID || next.Member.PublicKey == a.status.repair.Plan.Replacement.PublicKey) {
			return zero, fmt.Errorf("replacement reuses closed repair member")
		}
	}
	requestVoterIDs := sourceVoterIDs
	if slices.Equal(sourceVoterIDs, guardBootstrapVoterIDs(source)) {
		// Legacy unscaled operation IDs predate this optional field. Keep the
		// field omitted whenever the certified roster is exactly genesis.
		requestVoterIDs = nil
	}
	request := beforeAckSealRequest{scale: scale, repairPreemption: repairPreemption, guardVersion: version, RequestID: requestID, Source: auth, SourcePrefix: prefix, SourceBootstrap: source, SourceVoterIDs: requestVoterIDs,
		Target: t.Ref, TargetPrefix: targetPrefix, TargetAssignment: plan, TargetBootstrap: t.Bootstrap}
	if _, err := request.operationID(); err != nil {
		return zero, err
	}
	return request, nil
}

func (r beforeAckSealRequest) operationID() (string, error) {
	if !validInitString(r.RequestID) || r.Source.Owner.UID == "" || r.Target.UID == r.Source.Owner.UID ||
		r.SourcePrefix == "" || r.TargetPrefix == "" || r.SourcePrefix == r.TargetPrefix ||
		r.TargetAssignment.ClusterUID != r.Target.UID || r.TargetAssignment.Generation != 0 ||
		r.TargetAssignment.DeploymentUID == r.Source.Binding.DeploymentUID ||
		r.guardVersion == "" || r.guardVersion != guardVersionFor(r.SourceBootstrap.Durability) ||
		r.TargetBootstrap.Durability != r.SourceBootstrap.Durability ||
		r.TargetAssignment.ApplicationProtocol != r.SourceBootstrap.EvidenceFormat ||
		r.TargetBootstrap.EvidenceFormat != r.SourceBootstrap.EvidenceFormat {
		return "", fmt.Errorf("invalid BeforeAck recovery binding")
	}
	sourceVoterIDs := r.SourceVoterIDs
	if len(sourceVoterIDs) == 0 {
		sourceVoterIDs = guardBootstrapVoterIDs(r.SourceBootstrap)
	}
	if !validGuardVoterIDs(sourceVoterIDs) {
		return "", fmt.Errorf("invalid guarded source voter roster")
	}
	if err := validateV1Alpha2BootstrapPlan(r.Target, r.TargetAssignment, r.TargetBootstrap, len(sourceVoterIDs)); err != nil {
		return "", err
	}
	if r.scale != nil {
		return "managed-" + string(r.SourceBootstrap.Durability) + "/v1/" + hashJSON([]any{r.guardVersion, r, r.scale.digest}), nil
	}
	if r.repairPreemption != nil {
		return "managed-" + string(r.SourceBootstrap.Durability) + "/v1/" + hashJSON([]any{r.guardVersion, r, "repair", r.repairPreemption.digest}), nil
	}
	if r.SourceBootstrap.Durability == opcontract.ObjectStoreDurabilityAsync {
		return "managed-async/v1/" + hashJSON([]any{r.guardVersion, r}), nil
	}
	return "managed-before-ack/v1/" + hashJSON(r), nil
}

// sealBeforeAckSource is the irreversible primitive, not a permission check.
// Only the staged recovery path may call it after rehearsal and reservation.
func sealBeforeAckSource(ctx context.Context, bucket objstore.Bucket, request beforeAckSealRequest) error {
	operationID, err := request.operationID()
	if err != nil {
		return err
	}
	if err := recovery.VerifyManagedForkSource(ctx, bucket, request.forkOptions(operationID)); err != nil {
		return fmt.Errorf("recheck immutable source before sealing: %w", err)
	}
	archive, err := beforeAckArchive(bucket, request.SourcePrefix, request.SourceBootstrap.EvidenceFormat)
	if err != nil {
		return err
	}
	defer archive.Close()
	if err := archive.SealForRecovery(ctx, operationID); err != nil {
		return err
	}
	return archive.VerifyRecoverySeal(ctx, operationID)
}

func beforeAckArchive(bucket objstore.Bucket, prefix, protocol string) (*recovery.Manager, error) {
	policy, _, err := opcontract.ManagedApplicationPolicy(protocol)
	if err != nil {
		return nil, err
	}
	var validate func([]byte) error
	if policy == opcontract.ManagedGraphRequestMaterializationPolicy {
		validate = opcontract.ValidateManagedGraphExecutionPolicy
	}
	return recovery.NewAppendOnlyManagerWithValueValidator(bucket, prefix, 1, validate)
}

// V1Alpha2AutomaticAttempt carries the persisted observation window for one
// authority. A healthy, unknown or blocked sample must clear the window.
type V1Alpha2AutomaticAttempt struct {
	Authority      V1Alpha2AuthorityView
	AdminToken     string
	Policy         AutoPolicy
	SuspectedSince time.Time
	Completed      []time.Time
}

// V1Alpha2GuardScope binds a trusted live guard check to one exact operation.
// The bootstrap roster is not a complete inventory of current or isolated Pods.
type V1Alpha2GuardScope struct {
	OperationID                 string
	Source                      V1Alpha2AuthorityView
	SourcePrefix, SourceBinding string
	Target                      V1Alpha2ClusterRef
	TargetPrefix                string
	TargetAssignment            V1Alpha2ApplicationInitPlan
}

// V1Alpha2GuardVerifier must independently attest that all possible source and
// target writers (including isolated or recreated processes) enforce BeforeAck
// and the live generation guard, that the target is exclusively staged and can
// consume this profile, and that other effects are fenced. A pod list or the
// desired Deployment spec cannot establish this invariant.
type V1Alpha2GuardVerifier interface {
	VerifyBeforeAckGuards(context.Context, V1Alpha2GuardScope) error
}

type V1Alpha2BeforeAckRequest struct {
	// Only planned live deployments can drain client admission. Automatic
	// disaster recovery must not depend on a reachable source quorum.
	liveDrain                           func(context.Context) error
	liveDrainAbort                      func(context.Context)
	liveFlush                           func(context.Context) (uint64, error)
	Source                              V1Alpha2ClusterRef
	RequestID, SourceRoot, SourcePrefix string
	Target                              V1Alpha2BeforeAckTarget
	Guards                              V1Alpha2GuardVerifier
	Automatic                           *V1Alpha2AutomaticAttempt
}

// V1Alpha2BeforeAckResult is a restored target, NOT an activation receipt.
// The source transition remains reserved, including any pending application write.
type V1Alpha2BeforeAckResult struct {
	OperationID  string
	TargetPrefix string
	Cut          recovery.ForkResult
	AnchorHash   [32]byte
}

// ExecuteV1Alpha2BeforeAckRecovery accepts manual (nil Automatic) and automatic
// requests. Retry ambiguous writes with the same request and exact target.
func ExecuteV1Alpha2BeforeAckRecovery(ctx context.Context, store *V1Alpha2StatusStore, bucket objstore.Bucket, req V1Alpha2BeforeAckRequest) (V1Alpha2BeforeAckResult, error) {
	return executeBeforeAckRecovery(ctx, store, bucket, req, nil)
}

var errGuardObservationReset = errors.New("automatic recovery not authorized")

func (req V1Alpha2BeforeAckRequest) authorize(ctx context.Context, store *V1Alpha2StatusStore, a V1Alpha2AdmissionSnapshot, probe V1Alpha2ProbeFunc) error {
	auto := req.Automatic
	if auto == nil {
		return nil
	}
	if auto.Authority != a.Authority() || strings.TrimSpace(auto.AdminToken) == "" {
		return fmt.Errorf("automatic recovery requires current authority and probe credentials")
	}
	intent, _ := req.Guards.(*guardIntent)
	if probe == nil {
		if intent == nil {
			return fmt.Errorf("%w: missing verified probe inventory", errGuardObservationReset)
		}
		probe = defaultV1Alpha2RecoveryProbe(guardHTTPClient())
	} else if intent != nil {
		if _, live := intent.guardChecks.(*guardWriters); !live {
			intent = nil
		}
	}
	health, err := assessV1Alpha2Quorum(ctx, store, req.Source, auto.AdminToken, auto.Policy, true, time.Now(), auto.SuspectedSince, auto.Completed, probe, intent)
	if err != nil {
		if errors.Is(err, errGuardProbeInventoryChanged) {
			return err
		}
		return errors.Join(errGuardObservationReset, err)
	}
	if health.Generation != auto.Authority.Generation || health.Decision != AutoRecover || health.QuorumVerified {
		return fmt.Errorf("%w: %s", errGuardObservationReset, health.Reason)
	}
	return nil
}

func executeBeforeAckRecovery(ctx context.Context, store *V1Alpha2StatusStore, bucket objstore.Bucket, req V1Alpha2BeforeAckRequest, probe V1Alpha2ProbeFunc) (_ V1Alpha2BeforeAckResult, resultErr error) {
	var zero V1Alpha2BeforeAckResult
	if store == nil || store.Kube == nil || bucket == nil || !validInitString(req.RequestID) || req.SourcePrefix == "" {
		return zero, fmt.Errorf("incomplete managed recovery request")
	}
	a, err := LoadV1Alpha2Admission(ctx, store, req.Source)
	if err != nil {
		return zero, err
	}
	busy, err := v1alpha2RecoveryMutationBusy(a)
	if err != nil {
		return zero, err
	}
	if busy && !req.canPreempt(a) {
		return zero, fmt.Errorf("managed authority is busy")
	}
	if !hasV1Alpha2Transition(a.Transition()) {
		if err := req.authorize(ctx, store, a, probe); err != nil {
			return zero, err
		}
	} else if req.Automatic != nil && req.Automatic.Authority != a.Authority() {
		return zero, fmt.Errorf("automatic recovery authority changed")
	}
	if req.Guards == nil {
		return zero, ErrV1Alpha2RestoreUnsupported
	}
	r, err := req.bindTarget(a)
	if err != nil {
		return zero, err
	}
	protocol := r.SourceBootstrap.EvidenceFormat
	if protocol != opcontract.ManagedRequestAppendOnlyApplicationProtocol && protocol != opcontract.ManagedGraphRequestAppendOnlyApplicationProtocol {
		return zero, ErrV1Alpha2RestoreUnsupported
	}
	owner, err := r.operationID()
	if err != nil {
		return zero, err
	}
	scope := r.guardScope(owner)
	transition, err := r.transition(owner, req.Guards)
	if err != nil {
		return zero, err
	}
	reserved := hasV1Alpha2Transition(a.Transition())
	if reserved && !sameJSON(a.Transition(), transition) {
		return zero, fmt.Errorf("authority reserved for a different transition")
	}
	if err := req.Guards.VerifyBeforeAckGuards(ctx, scope); err != nil {
		return zero, fmt.Errorf("verify managed guards: %w", err)
	}
	if err := recovery.VerifyManagedForkSource(ctx, bucket, r.forkOptions(owner)); err != nil {
		return zero, fmt.Errorf("preflight immutable managed source: %w", err)
	}
	archive, err := beforeAckArchive(bucket, r.SourcePrefix, protocol)
	if err != nil {
		return zero, err
	}
	defer archive.Close()
	err = archive.CheckUnsealed(ctx)
	sealed := errors.Is(err, recovery.ErrArchiveSealed)
	if sealed && reserved {
		err = archive.VerifyRecoverySeal(ctx, owner)
	}
	if err != nil {
		return zero, err
	}
	policy, window, err := opcontract.ManagedApplicationPolicy(protocol)
	if err != nil {
		return zero, err
	}
	source := quepaxa.Cluster{ConfigID: 1, Members: beforeAckMembers(r.SourceBootstrap)}
	var standby *recovery.ManagedStandby
	var baseTip quepaxa.Slot
	open := func() (*recovery.ReadOnlyView, error) {
		return recovery.OpenReadOnlyViewForApplicationProtocol(ctx, bucket, r.SourcePrefix, 1, source, policy, window, protocol, r.SourceBootstrap.Reconfiguration, r.graphIndexes...)
	}
	drainedLive := false
	sealAttempted := false
	defer func() {
		if drainedLive && !sealAttempted && req.liveDrainAbort != nil {
			abortCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			req.liveDrainAbort(abortCtx)
		}
	}()
	if !sealed {
		if err := emptyBeforeAckTarget(ctx, bucket, r.TargetPrefix); err != nil {
			return zero, err
		}
		var view *recovery.ReadOnlyView
		if req.liveDrain != nil {
			if req.Automatic != nil {
				return zero, fmt.Errorf("live deployment cannot run as automatic recovery")
			}
			standby, err = recovery.PrepareManagedStandby(ctx, bucket, r.forkOptions(owner))
			if err == nil {
				defer func() { resultErr = errors.Join(resultErr, standby.Close()) }()
				view = standby.View()
				baseTip = view.Tip()
			}
		} else {
			view, err = open()
		}
		if err != nil {
			return zero, fmt.Errorf("preflight managed source: %w", err)
		}
		if view.Tip() == 0 {
			return zero, fmt.Errorf("empty source")
		}
		if err := r.verifyMembership(view.CertifiedMembership()); err != nil {
			return zero, fmt.Errorf("preflight: %w", err)
		}
		if standby == nil {
			if err := rehearseBeforeAck(ctx, view, policy, window); err != nil {
				return zero, fmt.Errorf("rehearse managed restore: %w", err)
			}
		}
		if err := req.Guards.VerifyBeforeAckGuards(ctx, scope); err != nil {
			return zero, err
		}
		// Access reviews are POSTs. Never issue them from the read-only
		// VerifyV1Alpha2BeforeAckTarget path.
		if k8s, ok := req.Guards.(guardChecks); ok {
			if err := k8s.verifyActivationAccess(ctx); err != nil {
				return zero, err
			}
		}
		if err := emptyBeforeAckTarget(ctx, bucket, r.TargetPrefix); err != nil {
			return zero, err
		}
		if standby != nil {
			if err := standby.CatchUp(ctx, false); err != nil {
				return zero, fmt.Errorf("live standby catch-up: %w", err)
			}
			if err := r.verifyMembership(standby.View().CertifiedMembership()); err != nil {
				return zero, fmt.Errorf("live standby membership: %w", err)
			}
		}
		if !reserved {
			if err := recovery.VerifyManagedForkSource(ctx, bucket, r.forkOptions(owner)); err != nil {
				return zero, fmt.Errorf("source changed during rehearsal: %w", err)
			}
			if err := req.authorize(ctx, store, a, probe); err != nil {
				return zero, err
			}
			if intent, ok := req.Guards.(*guardIntent); ok {
				live, err := store.Load(ctx, req.Source)
				if err != nil {
					return zero, err
				}
				if live.resourceVersion != a.status.resourceVersion {
					liveAdm, parseErr := parseV1Alpha2Admission(live)
					if parseErr != nil || !sameAdmissionReservationState(liveAdm, a) {
						return zero, fmt.Errorf("source changed before reservation")
					}
					a = liveAdm
				} else if live.Authority() != a.Authority() {
					return zero, fmt.Errorf("source changed before reservation")
				}
				if err := intent.check(ctx, a); err != nil {
					return zero, err
				}
				if err := intent.verifyTargetHostLiveAccess(ctx); err != nil {
					return zero, err
				}
			}
			if standby != nil {
				if err := req.liveDrain(ctx); err != nil {
					return zero, fmt.Errorf("drain planned source: %w", err)
				}
				drainedLive = true
				if req.liveFlush != nil {
					flushedTip, err := req.liveFlush(ctx)
					if err != nil {
						return zero, fmt.Errorf("flush live async source archive: %w", err)
					}
					if err := standby.CatchUp(ctx, false); err != nil {
						return zero, fmt.Errorf("live async standby catch-up: %w", err)
					}
					if standby.View().Tip() < quepaxa.Slot(flushedTip) {
						return zero, fmt.Errorf("live async archive tip %d is behind flushed consensus tip %d", standby.View().Tip(), flushedTip)
					}
				}
			}
			if intent, ok := req.Guards.(*guardIntent); ok {
				if _, controller := intent.guardChecks.(*guardWriters); controller && r.SourceBootstrap.Reconfiguration {
					if err := fenceGuardScale(ctx, intent.kube, a.status); err != nil {
						return zero, err
					}
				}
			}
			pending, hadPending := a.Pending()
			updated, obs, err := updateV1Alpha2Admission(ctx, store, a, func(auth map[string]json.RawMessage) { auth["transition"] = transition })
			if err != nil {
				return zero, err
			}
			if obs != V1Alpha2CASApplied {
				return zero, fmt.Errorf("transition reservation not confirmed: %s", obs)
			}
			post, hasPending := updated.Pending()
			if updated.Authority() != a.Authority() || !sameJSON(updated.Evidence(), a.Evidence()) ||
				hadPending != hasPending || pending != post || updated.EverApplicationReserved() != a.EverApplicationReserved() {
				return zero, fmt.Errorf("authority or application state changed during transition reservation")
			}
			a = updated
		}
		if err := verifyBeforeAckReservation(ctx, store, a, transition); err != nil {
			return zero, err
		}
		if intent, ok := req.Guards.(*guardIntent); ok {
			if err := intent.check(ctx, a); err != nil {
				return zero, err
			}
			if err := intent.verifyTargetHostLiveAccess(ctx); err != nil {
				return zero, err
			}
		}
		if reserved && standby != nil {
			if err := req.liveDrain(ctx); err != nil {
				return zero, fmt.Errorf("drain planned source: %w", err)
			}
			drainedLive = true
			if req.liveFlush != nil {
				flushedTip, err := req.liveFlush(ctx)
				if err != nil {
					return zero, fmt.Errorf("flush live async source archive: %w", err)
				}
				if err := standby.CatchUp(ctx, false); err != nil {
					return zero, fmt.Errorf("live async standby catch-up: %w", err)
				}
				if standby.View().Tip() < quepaxa.Slot(flushedTip) {
					return zero, fmt.Errorf("live async archive tip %d is behind flushed consensus tip %d", standby.View().Tip(), flushedTip)
				}
			}
		}
		sealAttempted = true
		if err := sealBeforeAckSource(ctx, bucket, r); err != nil {
			return zero, err
		}
	}
	// Concurrent publications are legal until the winning seal CAS.
	// Only the final owned HEAD (never a rehearsal) can authorize the fork.
	var final *recovery.ReadOnlyView
	if standby != nil {
		if err := standby.CatchUp(ctx, true); err != nil {
			return zero, fmt.Errorf("sealed standby catch-up: %w", err)
		}
		final = standby.View()
		log.Printf("guard_live_delta base_tip=%d final_tip=%d applied=%d", baseTip, final.Tip(), final.Tip()-baseTip)
	} else {
		final, err = open()
		if err != nil {
			return zero, err
		}
	}
	if err := r.verifyMembership(final.CertifiedMembership()); err != nil {
		return zero, fmt.Errorf("sealed cut: %w", err)
	}
	if err := archive.VerifyRecoverySeal(ctx, owner); err != nil {
		return zero, err
	}
	if err := verifyBeforeAckReservation(ctx, store, a, transition); err != nil {
		return zero, err
	}
	var cut recovery.ForkResult
	if standby != nil {
		cut, err = standby.Fork(ctx)
	} else {
		forkOpts := r.forkOptions(owner)
		forkOpts.SealedSourceView = final
		cut, err = recovery.Fork(ctx, bucket, forkOpts)
	}
	if err != nil {
		return zero, fmt.Errorf("restore sealed source: %w", err)
	}
	_, hash, err := recovery.ReadGenerationAnchor(ctx, bucket, r.TargetPrefix)
	if err != nil {
		return zero, err
	}
	result := V1Alpha2BeforeAckResult{OperationID: owner, TargetPrefix: r.TargetPrefix, Cut: cut, AnchorHash: hash}
	// recovery.Fork just verified the target generation anchor and checkpoint
	// for this exact (bucket, TargetPrefix, hash, policy, graphIndexes).
	if err := verifyBeforeAckCutInternal(ctx, bucket, r, final, result, true); err != nil {
		return zero, err
	}
	if err := archive.VerifyRecoverySeal(ctx, owner); err != nil {
		return zero, err
	}
	if err := verifyBeforeAckReservation(ctx, store, a, transition); err != nil {
		return zero, err
	}
	if err := req.Guards.VerifyBeforeAckGuards(ctx, scope); err != nil {
		return zero, err
	}
	return result, nil
}

func (r beforeAckSealRequest) guardScope(owner string) V1Alpha2GuardScope {
	return V1Alpha2GuardScope{OperationID: owner, Source: r.Source, SourcePrefix: r.SourcePrefix, SourceBinding: r.SourceBootstrap.PhysicalBinding, Target: r.Target, TargetPrefix: r.TargetPrefix, TargetAssignment: r.TargetAssignment}
}

func (r beforeAckSealRequest) transition(owner string, guards V1Alpha2GuardVerifier) (json.RawMessage, error) {
	fields := map[string]any{"operationID": owner, "expectedGeneration": r.Source.Generation, "targetClusterUID": r.Target.UID, "targetAssignment": r.TargetAssignment.AssignmentID}
	if r.scale != nil {
		fields["scalePreemption"] = r.scale.digest
	}
	if r.repairPreemption != nil {
		fields["repairPreemption"] = r.repairPreemption.digest
	}
	if intent, ok := guards.(*guardIntent); ok {
		fields["serviceUID"] = intent.originalUID
		if intent.version == AsyncVersion {
			fields["guardVersion"], fields["durability"] = intent.version, r.SourceBootstrap.Durability
			fields["acceptedUnpublishedTailLoss"] = true
		}
	}
	return json.Marshal(fields)
}

// VerifyV1Alpha2BeforeAckTarget checks the live reservation, guard coverage,
// sealed source and staged target. It neither resumes recovery nor activates
// the target. A successful check is point-in-time evidence, not a lease.
func VerifyV1Alpha2BeforeAckTarget(ctx context.Context, store *V1Alpha2StatusStore, bucket objstore.Bucket, req V1Alpha2BeforeAckRequest, result V1Alpha2BeforeAckResult) error {
	if store == nil || store.Kube == nil || bucket == nil || req.Guards == nil || result.AnchorHash == ([32]byte{}) {
		return fmt.Errorf("incomplete managed target verification")
	}
	a, err := LoadV1Alpha2Admission(ctx, store, req.Source)
	if err != nil {
		return err
	}
	busy, err := v1alpha2RecoveryMutationBusy(a)
	if err != nil {
		return err
	}
	if busy && !req.canPreempt(a) || !hasV1Alpha2Transition(a.Transition()) || req.Automatic != nil && req.Automatic.Authority != a.Authority() {
		return fmt.Errorf("missing or conflicting recovery reservation")
	}
	r, err := req.bindTarget(a)
	if err != nil {
		return err
	}
	owner, err := r.operationID()
	if err != nil {
		return err
	}
	transition, err := r.transition(owner, req.Guards)
	if err != nil || !sameJSON(transition, a.Transition()) || owner != result.OperationID || r.TargetPrefix != result.TargetPrefix {
		return fmt.Errorf("recovery result differs from live transition")
	}
	protocol := r.SourceBootstrap.EvidenceFormat
	if protocol != opcontract.ManagedRequestAppendOnlyApplicationProtocol && protocol != opcontract.ManagedGraphRequestAppendOnlyApplicationProtocol {
		return ErrV1Alpha2RestoreUnsupported
	}
	policy, window, err := opcontract.ManagedApplicationPolicy(protocol)
	if err != nil {
		return err
	}
	source, err := beforeAckArchive(bucket, r.SourcePrefix, protocol)
	if err != nil {
		return err
	}
	defer source.Close()
	if err := source.VerifyRecoverySeal(ctx, owner); err != nil {
		return err
	}
	cluster := quepaxa.Cluster{ConfigID: 1, Members: beforeAckMembers(r.SourceBootstrap)}
	view, err := recovery.OpenReadOnlyViewForApplicationProtocol(ctx, bucket, r.SourcePrefix, 1, cluster, policy, window, protocol, r.SourceBootstrap.Reconfiguration, r.graphIndexes...)
	if err != nil {
		return err
	}
	if err := verifyBeforeAckCut(ctx, bucket, r, view, result); err != nil {
		return err
	}
	if err := req.Guards.VerifyBeforeAckGuards(ctx, r.guardScope(owner)); err != nil {
		return err
	}
	if err := source.VerifyRecoverySeal(ctx, owner); err != nil {
		return err
	}
	return verifyBeforeAckReservation(ctx, store, a, transition)
}

func verifyBeforeAckCut(ctx context.Context, bucket objstore.Bucket, r beforeAckSealRequest, view *recovery.ReadOnlyView, result V1Alpha2BeforeAckResult) error {
	return verifyBeforeAckCutInternal(ctx, bucket, r, view, result, false)
}

func verifyBeforeAckCutInternal(ctx context.Context, bucket objstore.Bucket, r beforeAckSealRequest, view *recovery.ReadOnlyView, result V1Alpha2BeforeAckResult, anchorAlreadyVerified bool) error {
	if err := r.verifyMembership(view.CertifiedMembership()); err != nil {
		return err
	}
	protocol := r.SourceBootstrap.EvidenceFormat
	head, chain := view.HeadHash(), view.PrefixHash()
	cut := result.Cut
	if cut.Tip != uint64(view.Tip()) || cut.ManifestHash != hex.EncodeToString(head[:]) || cut.PrefixHash != hex.EncodeToString(chain[:]) {
		return fmt.Errorf("recovery cut differs from sealed source")
	}
	options := r.forkOptions(result.OperationID)
	if err := recovery.VerifyManagedForkTarget(ctx, bucket, options, cut); err != nil {
		return err
	}
	var anchor recovery.GenerationAnchor
	var err error
	if anchorAlreadyVerified {
		var gotHash [32]byte
		anchor, gotHash, err = recovery.ReadGenerationAnchor(ctx, bucket, r.TargetPrefix)
		if err != nil {
			return err
		}
		if gotHash != result.AnchorHash {
			return fmt.Errorf("recovery anchor hash mismatch")
		}
	} else {
		// Fork intent and result do not prove the target's checkpoint still exists.
		anchor, err = recovery.VerifyGenerationAnchorForPolicy(ctx, bucket, r.TargetPrefix, options.TargetMembership, result.AnchorHash, view.MaterializationPolicy(), r.graphIndexes...)
		if err != nil {
			return err
		}
	}
	if anchor.SourceBootstrap != hashJSON(options.SourceBootstrap) || anchor.ApplicationProtocol != protocol || anchor.Reconfiguration != options.Reconfiguration ||
		anchor.OperationID != result.OperationID || anchor.SourcePrefix != r.SourcePrefix || anchor.TargetPrefix != r.TargetPrefix || anchor.SourceTip != cut.Tip || anchor.SourceManifest != cut.ManifestHash || anchor.SourcePrefixHash != cut.PrefixHash {
		return fmt.Errorf("recovery anchor differs from live source")
	}
	target, err := beforeAckArchive(bucket, r.TargetPrefix, protocol)
	if err != nil {
		return err
	}
	defer target.Close()
	if err := target.CheckUnsealed(ctx); err != nil {
		return err
	}
	if hash, ok := target.GenerationAnchor(); !ok || hash != result.AnchorHash {
		return fmt.Errorf("target HEAD lost its recovery anchor")
	}
	return nil
}

// resumeVerifiedBeforeAckCut resumes an already-sealed, already-forked
// transition (Pass B) without re-downloading and replaying the full sealed S3
// WAL on every reconciliation poll while waiting for target pods to become
// Ready. Returns (result, true, nil) only when the live reservation, source
// seal, target fork metadata, target generation anchor, target archive HEAD,
// and guards all match cryptographically; returns (zero, false, nil) if the
// fork is not yet complete so the caller falls back to executeBeforeAckRecovery.
func resumeVerifiedBeforeAckCut(ctx context.Context, store *V1Alpha2StatusStore, bucket objstore.Bucket, req V1Alpha2BeforeAckRequest) (V1Alpha2BeforeAckResult, bool, error) {
	var zero V1Alpha2BeforeAckResult
	if store == nil || store.Kube == nil || bucket == nil || !validInitString(req.RequestID) || req.SourcePrefix == "" || req.Guards == nil {
		return zero, false, nil
	}
	a, err := LoadV1Alpha2Admission(ctx, store, req.Source)
	if err != nil {
		return zero, false, err
	}
	if !hasV1Alpha2Transition(a.Transition()) {
		return zero, false, nil
	}
	busy, err := v1alpha2RecoveryMutationBusy(a)
	if err != nil {
		return zero, false, err
	}
	if busy && !req.canPreempt(a) || req.Automatic != nil && req.Automatic.Authority != a.Authority() {
		return zero, false, nil
	}
	r, err := req.bindTarget(a)
	if err != nil {
		return zero, false, err
	}
	protocol := r.SourceBootstrap.EvidenceFormat
	if protocol != opcontract.ManagedRequestAppendOnlyApplicationProtocol && protocol != opcontract.ManagedGraphRequestAppendOnlyApplicationProtocol {
		return zero, false, ErrV1Alpha2RestoreUnsupported
	}
	owner, err := r.operationID()
	if err != nil {
		return zero, false, err
	}
	transition, err := r.transition(owner, req.Guards)
	if err != nil || !sameJSON(a.Transition(), transition) {
		return zero, false, nil
	}
	source, err := beforeAckArchive(bucket, r.SourcePrefix, protocol)
	if err != nil {
		return zero, false, err
	}
	defer source.Close()
	if err := source.VerifyRecoverySeal(ctx, owner); err != nil {
		return zero, false, nil
	}
	anchor, hash, err := recovery.ReadGenerationAnchor(ctx, bucket, r.TargetPrefix)
	if err != nil {
		if bucket.IsObjNotFoundErr(err) {
			return zero, false, nil
		}
		return zero, false, err
	}
	cut := recovery.ForkResult{Tip: anchor.SourceTip, ManifestHash: anchor.SourceManifest, PrefixHash: anchor.SourcePrefixHash}
	options := r.forkOptions(owner)
	if err := recovery.VerifyManagedForkTarget(ctx, bucket, options, cut); err != nil {
		return zero, false, nil
	}
	if anchor.SourceBootstrap != hashJSON(options.SourceBootstrap) || anchor.ApplicationProtocol != protocol || anchor.Reconfiguration != options.Reconfiguration ||
		anchor.OperationID != owner || anchor.SourcePrefix != r.SourcePrefix || anchor.TargetPrefix != r.TargetPrefix || !reflect.DeepEqual(anchor.TargetMembership, options.TargetMembership) {
		return zero, false, nil
	}
	target, err := beforeAckArchive(bucket, r.TargetPrefix, protocol)
	if err != nil {
		return zero, false, err
	}
	defer target.Close()
	if err := target.CheckUnsealed(ctx); err != nil {
		return zero, false, err
	}
	if gotHash, ok := target.GenerationAnchor(); !ok || gotHash != hash {
		return zero, false, nil
	}
	if err := req.Guards.VerifyBeforeAckGuards(ctx, r.guardScope(owner)); err != nil {
		return zero, false, err
	}
	if err := verifyBeforeAckReservation(ctx, store, a, transition); err != nil {
		return zero, false, err
	}
	return V1Alpha2BeforeAckResult{OperationID: owner, TargetPrefix: r.TargetPrefix, Cut: cut, AnchorHash: hash}, true, nil
}

// verifyBeforeAckCutoverReady performs the final pre-cutover check on an
// already-verified, sealed-source, target-consumed transition without replaying
// the full sealed S3 WAL again, while still revalidating the target checkpoint
// via VerifyGenerationAnchorForPolicy so missing or corrupted target checkpoint
// blocks cannot pass final cutover.
func verifyBeforeAckCutoverReady(ctx context.Context, store *V1Alpha2StatusStore, bucket objstore.Bucket, req V1Alpha2BeforeAckRequest, result V1Alpha2BeforeAckResult) error {
	return verifyBeforeAckCutoverReadyWithOptions(ctx, store, bucket, req, result, false)
}

func verifyBeforeAckCutoverReadyWithOptions(ctx context.Context, store *V1Alpha2StatusStore, bucket objstore.Bucket, req V1Alpha2BeforeAckRequest, result V1Alpha2BeforeAckResult, skipCheckpointReverify bool) error {
	if result.AnchorHash == ([32]byte{}) {
		return fmt.Errorf("incomplete managed target verification")
	}
	got, ok, err := resumeVerifiedBeforeAckCut(ctx, store, bucket, req)
	if err != nil {
		return err
	}
	if !ok || got.OperationID != result.OperationID || got.TargetPrefix != result.TargetPrefix || got.AnchorHash != result.AnchorHash || got.Cut != result.Cut {
		return fmt.Errorf("recovery result differs from live transition")
	}
	if skipCheckpointReverify {
		return nil
	}
	a, err := LoadV1Alpha2Admission(ctx, store, req.Source)
	if err != nil {
		return err
	}
	r, err := req.bindTarget(a)
	if err != nil {
		return err
	}
	policy, _, err := opcontract.ManagedApplicationPolicy(r.SourceBootstrap.EvidenceFormat)
	if err != nil {
		return err
	}
	options := r.forkOptions(result.OperationID)
	if _, err := recovery.VerifyGenerationAnchorForPolicy(ctx, bucket, r.TargetPrefix, options.TargetMembership, result.AnchorHash, policy, r.graphIndexes...); err != nil {
		return err
	}
	return nil
}

func sameAdmissionReservationState(live, prev V1Alpha2AdmissionSnapshot) bool {
	if live.Authority() != prev.Authority() ||
		!sameJSON(live.status.object["spec"], prev.status.object["spec"]) ||
		!optionalJSONEqual(live.Evidence(), prev.Evidence()) ||
		!optionalJSONEqual(live.Transition(), prev.Transition()) ||
		live.EverApplicationReserved() != prev.EverApplicationReserved() {
		return false
	}
	livePending, liveHasPending := live.Pending()
	prevPending, prevHasPending := prev.Pending()
	if liveHasPending != prevHasPending || livePending != prevPending {
		return false
	}
	return reflect.DeepEqual(live.status.repair, prev.status.repair) &&
		reflect.DeepEqual(live.status.replicaStep, prev.status.replicaStep) &&
		reflect.DeepEqual(live.status.replicaCheck, prev.status.replicaCheck) &&
		reflect.DeepEqual(live.status.appliedVoterCount, prev.status.appliedVoterCount) &&
		reflect.DeepEqual(live.status.appliedVoterIDs, prev.status.appliedVoterIDs)
}

func (r beforeAckSealRequest) forkOptions(owner string) recovery.ForkOptions {
	targetMembers := beforeAckMembers(r.TargetBootstrap)
	membership := recovery.NewMembershipRecord(string(r.TargetBootstrap.ClusterID), targetMembers, string(r.TargetBootstrap.Durability))
	membership.ArchiveCodec = r.archiveCodec
	return recovery.ForkOptions{
		LocalGraphNodePropertyIndexes: r.graphIndexes,
		SourcePrefix:                  r.SourcePrefix, TargetPrefix: r.TargetPrefix, OperationID: owner,
		SourceBootstrap:     quepaxa.Cluster{ConfigID: 1, Members: beforeAckMembers(r.SourceBootstrap)},
		TargetMembers:       targetMembers,
		TargetMembership:    membership,
		ApplicationProtocol: r.SourceBootstrap.EvidenceFormat, Reconfiguration: r.SourceBootstrap.Reconfiguration,
	}
}

func verifyBeforeAckReservation(ctx context.Context, store *V1Alpha2StatusStore, a V1Alpha2AdmissionSnapshot, transition json.RawMessage) error {
	live, err := LoadV1Alpha2Admission(ctx, store, a.status.ref)
	if err != nil {
		return err
	}
	if live.Authority() != a.Authority() || !sameJSON(live.Transition(), transition) || !sameJSON(live.status.object["spec"], a.status.object["spec"]) || !sameJSON(live.Evidence(), a.Evidence()) {
		return fmt.Errorf("managed reservation changed")
	}
	return nil
}

func (req V1Alpha2BeforeAckRequest) canPreempt(a V1Alpha2AdmissionSnapshot) bool {
	g, ok := req.Guards.(*guardIntent)
	if !ok || (req.Automatic == nil && !g.manualRecover && !hasV1Alpha2Transition(a.Transition())) {
		return false
	}
	if a.status.replicaStep != nil {
		return true
	}
	if a.status.repair != nil && a.status.repair.State == "Closed" {
		seq := repairSequence(a.status.repair.Plan)
		return seq == V1Alpha2RepairAddThenRemove || seq == V1Alpha2RepairRemoveThenAdd
	}
	return false
}

// Only an open repair or an active replica step owns membership mutation.
// Completed/Aborted repair history is durable audit evidence, not a lock.
func v1alpha2RecoveryMutationBusy(a V1Alpha2AdmissionSnapshot) (bool, error) {
	_, scaling, err := a.ReplicaStep()
	if err != nil {
		return false, err
	}
	return a.SQLReservationsClosed() || scaling, nil
}

func beforeAckMembers(plan V1Alpha2BootstrapPlan) []quepaxa.Member {
	out := make([]quepaxa.Member, len(plan.Members))
	for i, m := range plan.Members {
		out[i] = m.Member
	}
	return out
}

func emptyBeforeAckTarget(ctx context.Context, bucket objstore.Bucket, prefix string) error {
	return bucket.Iter(ctx, prefix+"/", func(string) error { return fmt.Errorf("managed recovery target is not empty") })
}

func rehearseBeforeAck(ctx context.Context, view *recovery.ReadOnlyView, policy opcontract.MaterializationPolicy, window uint64) (err error) {
	dir, err := os.MkdirTemp("", "rhiza-rehearsal-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	restored, err := recovery.PrepareReadOnlyRestoreForPolicy(ctx, view, filepath.Join(dir, "restore"), policy, window)
	if err != nil {
		return err
	}
	if restored.HeadHash != view.HeadHash() || restored.Tip != view.Tip() || restored.PrefixHash != view.PrefixHash() {
		return fmt.Errorf("rehearsal differs from verified source")
	}
	return nil
}
