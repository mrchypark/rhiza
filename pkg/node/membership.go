package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"path"
	"reflect"
	"slices"
	"strings"

	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

type membershipOperation struct {
	Request             network.MembershipChange `json:"request"`
	Target              quepaxa.Cluster          `json:"target"`
	ManagedExcludedRead bool                     `json:"managedExcludedRead,omitempty"`
}

type managedMembershipStage string

const (
	managedMembershipStageContext                      managedMembershipStage = "context"
	managedMembershipStageLiveGuard                    managedMembershipStage = "live_guard"
	managedMembershipStageRegistration                 managedMembershipStage = "registration"
	managedMembershipStageRegistrationRead             managedMembershipStage = "registration_read"
	managedMembershipStageRegistrationRecordValidation managedMembershipStage = "registration_record_validation"
	managedMembershipStageRegistrationProfileCompute   managedMembershipStage = "registration_profile_compute"
	managedMembershipStageRegistrationProfileMatch     managedMembershipStage = "registration_profile_match"
	managedMembershipStageTargetValidation             managedMembershipStage = "target_validation"
	managedMembershipStageStorageCAS                   managedMembershipStage = "storage_cas"
	managedMembershipStageReconfiguration              managedMembershipStage = "reconfiguration"
	managedMembershipStageCompletion                   managedMembershipStage = "completion"
	managedMembershipStagePersist                      managedMembershipStage = "persist"
)

func logManagedMembershipStageFailure(ctx context.Context, request network.MembershipChange, stage managedMembershipStage, err error) {
	if err == nil || request.Add == nil {
		return
	}
	permit, ok := ctx.Value(managedMembershipPermitKey{}).(managedMembershipPermit)
	if !ok || permit.request.Action != ManagedMembershipAdd || !reflect.DeepEqual(permit.change, request) {
		return
	}
	log.Printf("MANAGED_MEMBERSHIP_STAGE_FAILURE action=add stage=%s cause=%s", stage, managedMembershipCauseClass(err))
}

func (n *Node) changeMembership(ctx context.Context, request network.MembershipChange) (err error) {
	stage := managedMembershipStageContext
	defer func() { logManagedMembershipStageFailure(ctx, request, stage, err) }()

	n.membershipMu.Lock()
	defer n.membershipMu.Unlock()
	n.invalidateAdmissionLease()
	if err := ctx.Err(); err != nil {
		return err
	}
	stage = managedMembershipStageLiveGuard
	if err := n.validateManagedMembership(ctx, request, false); err != nil {
		return err
	}
	if !n.config.EnableReconfiguration || n.bucket == nil || !n.core.IsVoter() {
		return network.ErrNotReady
	}
	if request.OperationID == "" || len(request.OperationID) > 256 || request.ClusterID != string(n.config.ClusterID) || request.ExpectedConfigID == 0 || request.ExpectedConfigID == ^uint(0) || (request.Remove == "") == (request.Add == nil) {
		return network.ErrInvalidRequest
	}
	key := n.membershipOperationKey(request)
	stage = managedMembershipStageStorageCAS
	stored, err := readVoterRegistration(ctx, n.bucket, key)
	if err != nil {
		return err
	}
	operation := membershipOperation{Request: request}
	current := n.core.CurrentCluster()
	if stored != nil {
		if err := json.Unmarshal(stored, &operation); err != nil {
			return err
		}
		if !reflect.DeepEqual(operation.Request, request) {
			return network.ErrRequestConflict
		}
		if n.managedStartup != nil && request.Remove != "" && !operation.ManagedExcludedRead {
			return network.ErrRequestConflict
		}
	} else {
		if current.ConfigID != request.ExpectedConfigID {
			return network.ErrRequestConflict
		}
		if revision, _, _ := n.core.LastReconfigurationAbort(); revision != request.ExpectedAbortSlot {
			return network.ErrRequestConflict
		}
		operation.Target = quepaxa.Cluster{ConfigID: current.ConfigID + 1}
		found := false
		for _, member := range current.Members {
			if member.ID == request.Remove {
				found = true
				continue
			}
			if request.Add != nil && member.ID == request.Add.ID {
				return network.ErrInvalidRequest
			}
			operation.Target.Members = append(operation.Target.Members, member)
		}
		if request.Add != nil {
			if request.Fence != nil || request.Add.ID == "" || request.Add.PublicKey == (quepaxa.PublicKey{}) || request.Add.WALIdentity == "" || request.Add.PeerURL == "" {
				return network.ErrInvalidRequest
			}
			operation.Target.Members = append(operation.Target.Members, *request.Add)
			stage = managedMembershipStageRegistrationRead
			registrationKey := path.Join(n.config.ObjStorePrefix, string(n.config.ClusterID), "voters", fmt.Sprintf("%x.json", sha256.Sum256([]byte(request.Add.ID))))
			data, err := readVoterRegistration(ctx, n.bucket, registrationKey)
			if err != nil {
				return err
			}
			stage = managedMembershipStageRegistrationRecordValidation
			var registration voterIdentity
			if len(data) == 0 || json.Unmarshal(data, &registration) != nil || registration.Version != voterIdentityVersion || registration.Node != string(request.Add.ID) || registration.Cluster != request.ClusterID || registration.Nonce != request.Add.WALIdentity || registration.LearnerPublicKey != fmt.Sprintf("%x", request.Add.PublicKey[:]) {
				return network.ErrInvalidRequest
			}
			if registration.ArchiveCodec != archiveCodec(n.config) {
				return fmt.Errorf("%w: candidate archive codec differs from the cluster", network.ErrInvalidRequest)
			}
			candidateConfig := *n.config
			candidateConfig.NodeID = request.Add.ID
			candidateConfig.Learner = request.Add
			stage = managedMembershipStageRegistrationProfileCompute
			profile, profileErr := n.managedVoterProfileFor(&candidateConfig)
			if isManagedAppendOnlyProtocol(n.managedApplicationProtocol()) {
				profile, profileErr = n.managedLearnerIntentProfileFor(&candidateConfig, managedLearnerProfileForRepairAdd)
			}
			if profileErr != nil {
				return profileErr
			}
			stage = managedMembershipStageRegistrationProfileMatch
			if profile != nil && (registration.ApplicationProtocol != profile.ApplicationProtocol || registration.BootstrapPlanDigest != profile.BootstrapPlanDigest || registration.MemberConfigDigest != profile.MemberConfigDigest || registration.Generation == nil || *registration.Generation != profile.Generation) {
				return fmt.Errorf("candidate voter append-only profile differs from the trusted group")
			}
		} else {
			if !found || len(operation.Target.Members) == 0 || request.Remove == n.config.NodeID {
				return network.ErrInvalidRequest
			}
			if err := n.validateRemovalAuthority(ctx, request); err != nil {
				return err
			}
		}
		stage = managedMembershipStageTargetValidation
		if err := n.core.ValidateReconfigurationTarget(operation.Target); err != nil {
			return fmt.Errorf("%w: %v", network.ErrInvalidRequest, err)
		}
		if pending, ok := n.core.PendingReconfiguration(); ok && !reflect.DeepEqual(pending, operation.Target) {
			return network.ErrRequestConflict
		}
		if n.managedStartup != nil && request.Remove != "" {
			if _, _, err := n.core.ReadIndexExcluding(ctx, request.Remove); err != nil {
				return fmt.Errorf("managed membership excluded-old read-index config=%d local_tip=%d: %w", request.ExpectedConfigID, n.core.Tip(), err)
			}
			if err := n.validateManagedMembership(ctx, request, false); err != nil {
				return err
			}
			// Retain the initial exclusion proof in this exact CAS journal: a
			// frozen configuration cannot obtain another ordinary ReadIndex.
			operation.ManagedExcludedRead = true
		}
		stage = managedMembershipStageStorageCAS
		encoded, err := json.Marshal(operation)
		if err != nil {
			return err
		}
		if len(encoded) >= 64<<10 {
			return network.ErrInvalidRequest
		}
		if err := matchVoterRegistration(ctx, n.bucket, key, encoded, nil); err != nil {
			if errors.Is(err, ErrVoterStateLost) {
				return network.ErrRequestConflict
			}
			return err
		}
	}
	stage = managedMembershipStageLiveGuard
	if err := n.validateManagedMembership(ctx, request, false); err != nil {
		return err
	}
	if !reflect.DeepEqual(current, operation.Target) {
		if current.ConfigID != request.ExpectedConfigID {
			return network.ErrRequestConflict
		}
		if revision, _, _ := n.core.LastReconfigurationAbort(); revision != request.ExpectedAbortSlot {
			return network.ErrRequestConflict
		}
		if pending, ok := n.core.PendingReconfiguration(); ok {
			if !reflect.DeepEqual(pending, operation.Target) {
				return network.ErrRequestConflict
			}
		} else {
			stage = managedMembershipStageReconfiguration
			if _, err := n.core.BeginReconfigurationAt(ctx, operation.Target, request.ExpectedAbortSlot); err != nil {
				return fmt.Errorf("membership begin config=%d local_tip=%d: %w", request.ExpectedConfigID, n.core.Tip(), err)
			}
		}
		stage = managedMembershipStageLiveGuard
		if err := n.validateManagedMembership(ctx, request, false); err != nil {
			return err
		}
		stage = managedMembershipStageReconfiguration
		if err := n.core.FinishReconfigurationAt(ctx, operation.Target, request.ExpectedAbortSlot); err != nil {
			return fmt.Errorf("membership finish config=%d local_tip=%d: %w", request.ExpectedConfigID, n.core.Tip(), err)
		}
		if !reflect.DeepEqual(n.core.CurrentCluster(), operation.Target) {
			return network.ErrRequestConflict
		}
	} else {
		stage = managedMembershipStageCompletion
		// A locally durable terminal does not establish delivery/ACK completion.
		terminal, err := n.retainedMembershipTerminal(ctx, operation)
		if err != nil {
			return err
		}
		completed, err := n.core.CompleteDecision(ctx, terminal.Slot)
		if err != nil {
			return fmt.Errorf("membership terminal completion: %w", err)
		}
		if completed.Hash != terminal.Hash || !bytes.Equal(completed.Value, terminal.Value) || !bytes.Equal(completed.Certificate, terminal.Certificate) {
			return fmt.Errorf("membership terminal changed")
		}
	}
	stage = managedMembershipStagePersist
	if err := n.persistMembership(ctx); err != nil {
		return err
	}
	if permit, ok := ctx.Value(managedMembershipPermitKey{}).(managedMembershipPermit); ok && permit.capture != nil {
		stage = managedMembershipStageCompletion
		result, err := n.captureManagedRepairSource(ctx, permit.request)
		if err != nil {
			return err
		}
		*permit.capture = result
	}
	return nil
}

// Selects the retained terminal for a journal's exact target and abort round.
// OperationID provenance is checked against the immutable journal by callers.
func (n *Node) retainedMembershipTerminal(ctx context.Context, operation membershipOperation) (quepaxa.DecidedValue, error) {
	history, err := n.core.MembershipHistory()
	if err != nil {
		return quepaxa.DecidedValue{}, fmt.Errorf("membership completion history: %w", err)
	}
	var terminal *quepaxa.DecidedValue
	var previous quepaxa.Slot
	for _, transition := range history.Transitions {
		if n.core.ClusterForSlot(transition.Freeze.Slot).ConfigID != operation.Request.ExpectedConfigID || !reflect.DeepEqual(n.core.ClusterForSlot(transition.Terminal.Slot+1), operation.Target) {
			previous = transition.Terminal.Slot
			continue
		}
		if terminal != nil {
			return quepaxa.DecidedValue{}, fmt.Errorf("ambiguous membership terminal")
		}
		revisions, err := n.membershipAbortRevisions(ctx, operation, previous, transition.Freeze.Slot)
		if err != nil {
			return quepaxa.DecidedValue{}, err
		}
		if operation.Request.ExpectedAbortSlot != 0 {
			matched := false
			for _, revision := range revisions {
				matched = matched || revision == operation.Request.ExpectedAbortSlot
			}
			if !matched {
				return quepaxa.DecidedValue{}, network.ErrRequestConflict
			}
		} else if len(revisions) != 0 {
			return quepaxa.DecidedValue{}, network.ErrRequestConflict
		}
		decision := transition.Terminal
		terminal = &decision
	}
	if terminal == nil {
		return quepaxa.DecidedValue{}, fmt.Errorf("membership terminal unavailable")
	}
	return *terminal, nil
}

// membershipAbortRevisions reads the bounded immutable journal range for one
// target. Unlike the old cold-WAL scan, it does not require pre-compaction
// decisions and never derives authority from a slot number alone.
func (n *Node) membershipAbortRevisions(ctx context.Context, operation membershipOperation, after, before quepaxa.Slot) ([]quepaxa.Slot, error) {
	if n == nil || n.bucket == nil || before <= after {
		return nil, network.ErrRequestConflict
	}
	expected := operation.Request.ExpectedAbortSlot
	if expected != 0 {
		change := operation.Request
		data, err := readVoterRegistration(ctx, n.bucket, n.membershipOperationKey(change))
		if err != nil {
			return nil, fmt.Errorf("read membership abort revision: %w", err)
		}
		var abort membershipOperation
		if len(data) == 0 || json.Unmarshal(data, &abort) != nil || abort.Request.ExpectedAbortSlot != expected || abort.Request.ClusterID != operation.Request.ClusterID || abort.Request.ExpectedConfigID != operation.Request.ExpectedConfigID || !reflect.DeepEqual(abort.Target, operation.Target) || expected <= after || expected >= before {
			return nil, network.ErrRequestConflict
		}
		return []quepaxa.Slot{expected}, nil
	}
	dir := path.Join(n.config.ObjStorePrefix, string(n.config.ClusterID), "membership")
	prefix := fmt.Sprintf("%d-abort-", operation.Request.ExpectedConfigID)
	var revisions []quepaxa.Slot
	err := n.bucket.Iter(ctx, dir, func(name string) error {
		if !strings.HasPrefix(path.Base(name), prefix) {
			return nil
		}
		data, err := readVoterRegistration(ctx, n.bucket, name)
		if err != nil {
			return err
		}
		var abort membershipOperation
		if json.Unmarshal(data, &abort) != nil || abort.Request.ExpectedAbortSlot <= after || abort.Request.ExpectedAbortSlot >= before || abort.Request.ClusterID != operation.Request.ClusterID || abort.Request.ExpectedConfigID != operation.Request.ExpectedConfigID || !reflect.DeepEqual(abort.Target, operation.Target) {
			return nil
		}
		revisions = append(revisions, abort.Request.ExpectedAbortSlot)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read membership abort history: %w", err)
	}
	return revisions, nil
}

func (n *Node) membershipOperationKey(request network.MembershipChange) string {
	name := fmt.Sprintf("%d.json", request.ExpectedConfigID)
	if request.ExpectedAbortSlot != 0 {
		name = fmt.Sprintf("%d-abort-%d.json", request.ExpectedConfigID, request.ExpectedAbortSlot)
	}
	return path.Join(n.config.ObjStorePrefix, string(n.config.ClusterID), "membership", name)
}

func (n *Node) abortMembership(ctx context.Context, request network.MembershipChange) error {
	n.membershipMu.Lock()
	defer n.membershipMu.Unlock()
	n.invalidateAdmissionLease()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := n.validateManagedMembership(ctx, request, true); err != nil {
		return err
	}
	if !n.config.EnableReconfiguration || n.bucket == nil || !n.core.IsVoter() {
		return network.ErrNotReady
	}
	if request.OperationID == "" || request.Remove != "" || request.ClusterID != string(n.config.ClusterID) || request.ExpectedConfigID != n.core.ConfigID() {
		return network.ErrInvalidRequest
	}
	data, err := readVoterRegistration(ctx, n.bucket, n.membershipOperationKey(request))
	if err != nil {
		return err
	}
	var operation membershipOperation
	if data == nil || json.Unmarshal(data, &operation) != nil || operation.Request.Add == nil || operation.Request.OperationID != request.OperationID || operation.Request.ClusterID != request.ClusterID || operation.Request.ExpectedConfigID != request.ExpectedConfigID || operation.Request.ExpectedAbortSlot != request.ExpectedAbortSlot {
		return network.ErrRequestConflict
	}
	if request.Add != nil && !reflect.DeepEqual(operation.Request, request) {
		return network.ErrRequestConflict
	}
	revision, target, aborted := n.core.LastReconfigurationAbort()
	if aborted && revision > request.ExpectedAbortSlot && reflect.DeepEqual(target, operation.Target) {
		return n.persistMembership(ctx)
	}
	if revision != request.ExpectedAbortSlot {
		return network.ErrRequestConflict
	}
	pending, ok := n.core.PendingReconfiguration()
	if !ok || !reflect.DeepEqual(pending, operation.Target) {
		return network.ErrRequestConflict
	}
	if err := n.validateManagedMembership(ctx, request, true); err != nil {
		return err
	}
	if err := n.core.AbortReconfigurationAt(ctx, operation.Target, request.ExpectedAbortSlot); err != nil {
		return err
	}
	revision, target, aborted = n.core.LastReconfigurationAbort()
	if !aborted || revision <= request.ExpectedAbortSlot || !reflect.DeepEqual(target, operation.Target) {
		return network.ErrRequestConflict
	}
	return n.persistMembership(ctx)
}

func (n *Node) persistMembership(ctx context.Context) error {
	through := n.core.Tip()
	if err := n.core.EnsureDurableThrough(ctx, through); err != nil {
		return err
	}
	if n.archive != nil {
		err := n.archive.SyncThrough(ctx, n.core, through)
		n.noteArchiveTip(n.archive.Tip())
		return err
	}
	return nil
}

func (n *Node) validateMembershipFence(ctx context.Context, request network.MembershipChange) error {
	fence := request.Fence
	if fence == nil || !fence.Confirmed || fence.NodeID != request.Remove || fence.WorkloadUID == "" || fence.WALIdentity == "" || fence.Evidence == "" {
		return network.ErrInvalidRequest
	}
	return n.validateRegisteredVoterWAL(ctx, request.Remove, fence.WALIdentity)
}

func (n *Node) validateRegisteredVoterWAL(ctx context.Context, id quepaxa.NodeID, identity string) error {
	key := path.Join(n.config.ObjStorePrefix, string(n.config.ClusterID), "voters", fmt.Sprintf("%x.json", sha256.Sum256([]byte(id))))
	data, err := readVoterRegistration(ctx, n.bucket, key)
	if err != nil {
		return err
	}
	var registration voterIdentity
	if len(data) == 0 || json.Unmarshal(data, &registration) != nil || registration.Version != voterIdentityVersion || registration.Node != string(id) || registration.Cluster != string(n.config.ClusterID) || registration.Nonce != identity {
		return network.ErrInvalidRequest
	}
	profile, err := n.managedVoterProfileFor(n.config)
	if err != nil {
		return err
	}
	if profile != nil && (registration.ApplicationProtocol != profile.ApplicationProtocol || registration.BootstrapPlanDigest != profile.BootstrapPlanDigest || registration.Generation == nil || *registration.Generation != profile.Generation || registration.MemberConfigDigest == "") {
		return network.ErrInvalidRequest
	}
	return nil
}

// Admission must use the configuration that owns the drain, even if another
// goroutine has already learned its terminal while this recorder was verifying.
func (n *Node) verifyMembershipAdmission(ctx context.Context, target quepaxa.Cluster, through quepaxa.Slot, prefix [32]byte) error {
	previous := n.core.ClusterForSlot(through)
	for _, candidate := range target.Members {
		if !slices.ContainsFunc(previous.Members, func(member quepaxa.Member) bool { return member.ID == candidate.ID }) {
			if err := n.transport.VerifyLearner(ctx, candidate, through, prefix); err != nil {
				return err
			}
		}
	}
	return nil
}
