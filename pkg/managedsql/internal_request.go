package managedsql

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/node"
)

func (h *Host) internalRequests() bool {
	return sqlpolicy.IsManagedRequestApplicationProtocol(h.cfg.Plan.ApplicationProtocol) || sqlpolicy.IsManagedGraphRequestApplicationProtocol(h.cfg.Plan.ApplicationProtocol)
}

// internalRequestContext scopes the complete operation to both its caller and
// this Host's close lifetime. The initial-admission scope alone is insufficient:
// Node may re-observe certified progress later in the request.
func (h *Host) internalRequestContext(ctx context.Context) (context.Context, func()) {
	if !h.internalRequests() {
		return ctx, func() {}
	}
	if h.admissionLifetime == nil {
		return ctx, func() {}
	}
	scope, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(h.admissionLifetime, cancel)
	if h.admissionLifetime.Err() != nil {
		cancel()
	}
	return scope, func() {
		stop()
		cancel()
	}
}

// The first public operation drives real initial quorum/live startup admission.
// Once admitted, Node returns without repeating quorum or Kubernetes checks;
// each operation then uses its own actual runtime/read/write gate.
func (h *Host) ensureInitialRequestAdmission(ctx context.Context) error {
	if h.initialAdmitted.Load() {
		return nil
	}
	h.admissionMu.Lock()
	defer h.admissionMu.Unlock()
	if h.initialAdmitted.Load() {
		return nil
	}
	if h.internalRequests() {
		if h.admissionLifetime == nil {
			return h.node.EnsureInitialManagedAdmission(ctx)
		}
		scope, release := h.internalRequestContext(ctx)
		defer release()
		if h.admissionLifetime.Err() != nil {
			return network.ErrNotReady
		}
		err := h.node.EnsureInitialManagedAdmission(scope)
		err = errors.Join(err, scope.Err(), h.admissionLifetime.Err())
		if err == nil {
			h.initialAdmitted.Store(true)
		}
		return err
	}
	return nil
}

// A local read only needs the immutable Node pointer and lifecycle context.
// Holding h.mu here makes readiness and local reads wait behind quorum work.
func (h *Host) localReadNode(ctx context.Context) (context.Context, *node.Node, func(), error) {
	if h.node == nil || h.admissionLifetime != nil && h.admissionLifetime.Err() != nil {
		return ctx, nil, nil, fmt.Errorf("SQL host closed")
	}
	operationCtx, release := h.internalRequestContext(ctx)
	if err := h.ensureInitialRequestAdmission(operationCtx); err != nil {
		release()
		return ctx, nil, nil, exhaustedMembershipTransitionError(err)
	}
	return operationCtx, h.node, release, nil
}

type requestRecoveryHint struct {
	fingerprint [32]byte
	ambiguous   bool
	// Earliest known nonzero submission slot bounds the original's first
	// canonical position; duplicates may submit after that original position.
	knownAttemptSlot uint64
}

func (h requestRecoveryHint) matches(fingerprint [32]byte, canonicalSlot uint64) bool {
	return !h.ambiguous && h.fingerprint == fingerprint && canonicalSlot != 0 && (h.knownAttemptSlot == 0 || canonicalSlot <= h.knownAttemptSlot)
}

func originalFingerprint(p applicationOriginal) ([32]byte, error) {
	if p.kind == "sql" {
		r := p.sql
		return types.SQLFingerprint(types.SQLCommand{RequestID: r.RequestID, SQL: r.SQL, Args: r.Args, WantRows: r.WantRows, RequireOne: r.RequireOne, Statements: r.Statements, Migration: r.Migration})
	}
	if p.kind == "kv" {
		return types.ManagedKVFingerprint(p.kv)
	}
	if p.kind == "graph" {
		return types.ManagedGraphIntentFingerprint(p.graph)
	}
	return [32]byte{}, network.ErrInvalidRequest
}

func internalRequestOutcome(p applicationOriginal, receipt types.MutationReceipt, err error) error {
	if errors.Is(err, network.ErrCommitUnknown) {
		return applicationOutcomeUnknown(p, receipt, err)
	}
	return err
}

// The owned fingerprint identifies attempted intent; it is not original
// storage or execution authority.
func (h *Host) rememberRequestOutcome(p applicationOriginal, err error, actualReceipt types.MutationReceipt) {
	h.recoveryMu.Lock()
	defer h.recoveryMu.Unlock()
	h.rememberRequestOutcomeLocked(p, err, actualReceipt)
}

func (h *Host) rememberRequestOutcomeLocked(p applicationOriginal, err error, actualReceipt types.MutationReceipt) {
	var unknown *network.CommitUnknownError
	isUnknown := errors.As(err, &unknown)
	if err != nil && !isUnknown {
		return // Validation/admission/conflict must not mutate recovery hints.
	}
	selector := network.RequestStatusRequest{Kind: p.kind, RequestID: p.rawID()}
	fingerprint, fingerprintErr := originalFingerprint(p)
	if fingerprintErr != nil {
		h.recoveryTargetOverflow = true // never guess an unrepresentable hint
		h.recoveryVersion++
		return
	}
	if isUnknown {
		if h.recoveryTargets == nil {
			h.recoveryTargets = make(map[network.RequestStatusRequest]requestRecoveryHint)
		}
		if _, known := h.recoveryTargets[selector]; !known && len(h.recoveryTargets) == 2 {
			// Two already prove ambiguity. Do not grow a RAM history with
			// every uncertain request; overflow permanently requires a selector.
			h.recoveryTargetOverflow = true
			h.recoveryVersion++
			return
		}
		hint, known := h.recoveryTargets[selector]
		if known && hint.fingerprint != fingerprint {
			hint.ambiguous = true
		}
		if !known {
			hint.fingerprint = fingerprint
		}
		if !hint.ambiguous && unknown.Slot != 0 && (hint.knownAttemptSlot == 0 || uint64(unknown.Slot) < hint.knownAttemptSlot) {
			hint.knownAttemptSlot = uint64(unknown.Slot)
		}
		h.recoveryTargets[selector] = hint
		h.recoveryVersion++
	} else if err == nil {
		h.clearRequestHintLocked(selector, fingerprint, actualReceipt.Slot)
	}
}

func (h *Host) clearRequestHint(selector network.RequestStatusRequest, fingerprint [32]byte, canonicalSlot uint64) {
	h.recoveryMu.Lock()
	defer h.recoveryMu.Unlock()
	h.clearRequestHintLocked(selector, fingerprint, canonicalSlot)
}

func (h *Host) clearRequestHintLocked(selector network.RequestStatusRequest, fingerprint [32]byte, canonicalSlot uint64) {
	if hint, ok := h.recoveryTargets[selector]; ok && hint.matches(fingerprint, canonicalSlot) {
		delete(h.recoveryTargets, selector)
		h.recoveryVersion++
	}
}

// RecoverRequest resolves the engine's retained original for one exact selector.
// It never accepts a replacement payload or submits an application proposal.
func (h *Host) RecoverRequest(ctx context.Context, selector network.RequestStatusRequest) (RecoveryResult, error) {
	h.mu.Lock()
	closed := h.closed
	h.mu.Unlock()
	if closed || !h.internalRequests() {
		return RecoveryResult{}, fmt.Errorf("internal-request managed Host required")
	}
	scope, release := h.internalRequestContext(ctx)
	defer release()
	return h.recoverRequest(scope, selector, nil)
}

func (h *Host) recoverRequest(ctx context.Context, selector network.RequestStatusRequest, expected *[32]byte) (RecoveryResult, error) {
	h.recoveryMu.Lock()
	version := h.recoveryVersion
	h.recoveryMu.Unlock()
	kind := types.MutationSQL
	if selector.Kind == "kv" {
		kind = types.MutationKV
	} else if selector.Kind == "graph" && sqlpolicy.IsManagedGraphRequestApplicationProtocol(h.cfg.Plan.ApplicationProtocol) {
		kind = types.MutationGraph
	} else if selector.Kind != "sql" {
		return RecoveryResult{}, network.ErrInvalidRequest
	}
	if selector.RequestID == "" || len(selector.RequestID) > types.MaxRequestIDBytes {
		return RecoveryResult{}, network.ErrInvalidRequest
	}
	p := applicationOriginal{kind: selector.Kind, sql: ExecuteRequest{RequestID: selector.RequestID}, kv: types.KVCommand{RequestID: selector.RequestID}, graph: types.GraphCommand{RequestID: selector.RequestID}}
	if err := h.ensureInitialRequestAdmission(ctx); err != nil {
		logManagedHostRequestRecoveryFailure(err)
		return RecoveryResult{Kind: selector.Kind, RequestID: []byte(selector.RequestID)}, applicationOutcomeUnknown(p, types.MutationReceipt{}, err)
	}
	// The actual Node resolver owns quorum/replay, canonical lookup, barrier
	// and post-barrier binding/original checks in one fixed-target invocation.
	resolved, err := h.node.ResolveRequest(ctx, selector.Kind, selector.RequestID)
	result := RecoveryResult{Kind: selector.Kind, RequestID: []byte(selector.RequestID)}
	h.recoveryMu.Lock()
	hint, known := h.recoveryTargets[selector]
	intentMatches := version == h.recoveryVersion && known && hint.matches(resolved.Original.Fingerprint, resolved.Original.Slot)
	h.recoveryMu.Unlock()
	if expected != nil && resolved.Original.Slot != 0 && (resolved.Original.Fingerprint != *expected || !intentMatches) {
		return result, applicationOutcomeUnknown(p, types.MutationReceipt{}, errors.Join(fmt.Errorf("retained original differs from attempted recovery intent"), err))
	}
	if resolved.Receipt.Slot != 0 {
		if kind == types.MutationSQL {
			result.SQL = &ExecuteResponse{MutationReceipt: resolved.Receipt, Statements: resolved.Statements}
		} else if kind == types.MutationKV {
			result.KV = &network.KVMutationResponse{MutationReceipt: resolved.Receipt}
		} else {
			result.Graph = &network.GraphExecuteResponse{MutationReceipt: resolved.Receipt}
		}
	}
	if err != nil {
		return result, applicationOutcomeUnknown(p, resolved.Original.Receipt, err)
	}
	if resolved.Original.Kind != kind || resolved.Original.RequestID != selector.RequestID || resolved.Receipt.Slot == 0 || resolved.Receipt.Slot != resolved.Original.Slot {
		return result, applicationOutcomeUnknown(p, resolved.Original.Receipt, fmt.Errorf("retained original selector or result slot changed"))
	}
	h.clearRequestHint(selector, resolved.Original.Fingerprint, resolved.Original.Slot)
	return result, nil
}

func logManagedHostRequestRecoveryFailure(err error) {
	log.Printf("MANAGED_HOST_REQUEST_RECOVERY_FAILURE stage=request_recovery_admission cause=%s", managedRepairCauseClass(err))
}
