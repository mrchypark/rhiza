package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"reflect"
	"sync"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

const managedGraphInitialRootRetry = 3 * time.Second

// Core quorum callbacks can outlive their caller, including failed startup.
// Borrow before touching Node resources; shutdown cancels and drains borrowers.
type checkpointValidationLifetime struct {
	mu      sync.Mutex
	closing bool
	active  sync.WaitGroup
	ctx     context.Context
	cancel  context.CancelFunc
}

func newCheckpointValidationLifetime() *checkpointValidationLifetime {
	ctx, cancel := context.WithCancel(context.Background())
	return &checkpointValidationLifetime{ctx: ctx, cancel: cancel}
}

func (b *checkpointValidationLifetime) stop() {
	if b != nil {
		b.mu.Lock()
		b.closing = true
		b.cancel()
		b.mu.Unlock()
	}
}

func (b *checkpointValidationLifetime) borrow(ctx context.Context) (context.Context, func(), error) {
	if err := ctx.Err(); err != nil {
		return ctx, nil, err
	}
	if b == nil {
		return ctx, nil, fmt.Errorf("checkpoint validation lifetime unavailable")
	}
	b.mu.Lock()
	if b.closing {
		b.mu.Unlock()
		return ctx, nil, fmt.Errorf("checkpoint validation is closing: %w", context.Canceled)
	}
	b.active.Add(1)
	b.mu.Unlock()
	op, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(b.ctx, cancel)
	return op, func() { stop(); cancel(); b.active.Done() }, nil
}

func (n *Node) managedCheckpointPublisherDelay(interval time.Duration) time.Duration {
	delay := min(interval, time.Minute)
	if !n.managedGraphInitialRootComplete() {
		delay = min(delay, managedGraphInitialRootRetry)
	}
	return delay
}

func checkpointPublisherRetryDelay(base, interval time.Duration, failures int) time.Duration {
	if failures <= 0 {
		return base
	}
	maxDelay := max(base, min(interval, 5*time.Minute))
	delay := base
	for range failures {
		if delay >= maxDelay || delay > maxDelay/2 {
			return maxDelay
		}
		delay *= 2
	}
	return min(delay, maxDelay)
}

func isManagedAppendOnlyProtocol(protocol string) bool {
	return protocol == sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol || protocol == sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol
}

func isManagedGraphApplicationProtocol(protocol string) bool {
	return protocol == sqlpolicy.ManagedGraphRequestApplicationProtocol || protocol == sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol
}

func (n *Node) managedApplicationProtocol() string {
	if n == nil || n.managedStartup == nil {
		return ""
	}
	return n.managedStartup.Identity.ApplicationProtocol
}

// Empty preserves the old Graph install journal protocol. The explicit V1
// profile must be carried into both target inspection and pair installation.
func (n *Node) managedGraphInstallProtocol() string {
	if n == nil || n.materializationPolicy() != sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		return ""
	}
	if n.managedApplicationProtocol() == sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol {
		return sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol
	}
	// Inspection receives an explicit optional protocol, so preserve the old
	// Graph default as its exact value rather than passing an empty string.
	return sqlpolicy.ManagedGraphRequestApplicationProtocol
}

func (n *Node) managedAppendOnlyProfile() (*network.ManagedPeerProfile, error) {
	if n == nil || n.managedStartup == nil || !isManagedAppendOnlyProtocol(n.managedStartup.Identity.ApplicationProtocol) {
		return nil, nil
	}
	binding, err := n.managedVoterProfileFor(n.config)
	if err != nil {
		return nil, fmt.Errorf("managed append-only peer binding unavailable: %w", err)
	}
	if binding == nil {
		return nil, fmt.Errorf("managed append-only peer binding unavailable")
	}
	return &network.ManagedPeerProfile{ApplicationProtocol: binding.ApplicationProtocol, BootstrapPlanDigest: binding.BootstrapPlanDigest, Generation: binding.Generation}, nil
}

func (n *Node) managedAppendOnlyCoreConfig() (*quepaxa.ManagedAppendOnlyConfig, error) {
	profile, err := n.managedVoterProfileFor(n.config)
	if err != nil {
		return nil, fmt.Errorf("managed append-only voter binding unavailable: %w", err)
	}
	if profile == nil {
		return nil, fmt.Errorf("managed append-only voter binding unavailable")
	}
	identity, err := hex.DecodeString(n.managedStartupWALIdentity())
	if err != nil || len(identity) != 32 {
		return nil, fmt.Errorf("managed append-only WAL identity is invalid")
	}
	var walIdentity [32]byte
	copy(walIdentity[:], identity)
	lifetime := n.checkpointValidation.Load()
	return &quepaxa.ManagedAppendOnlyConfig{
		Binding: quepaxa.ManagedAppendOnlyBinding{
			ApplicationProtocol: profile.ApplicationProtocol,
			BootstrapPlanDigest: profile.BootstrapPlanDigest,
			MemberConfigDigest:  profile.MemberConfigDigest,
			Generation:          profile.Generation,
			WALIdentity:         walIdentity,
		},
		Verify: func(ctx context.Context, candidate quepaxa.ManagedCheckpointCandidate) error {
			return n.verifyManagedAppendOnlyCandidateWithLifetime(ctx, candidate, lifetime)
		},
	}, nil
}

func (n *Node) managedStartupWALIdentity() string {
	state, err := loadVoterIdentity(n.config)
	if err != nil || state.identity == nil || !state.identity.Registered {
		return ""
	}
	return state.identity.Nonce
}

func (n *Node) verifyManagedAppendOnlyCandidate(ctx context.Context, candidate quepaxa.ManagedCheckpointCandidate) error {
	if n == nil {
		return fmt.Errorf("managed append-only candidate verifier unavailable")
	}
	return n.verifyManagedAppendOnlyCandidateWithLifetime(ctx, candidate, n.checkpointValidation.Load())
}

const (
	maxVerifiedManagedCandidates     = 32
	maxInflightManagedCandidates     = 4
	managedCandidateContentVerifyMax = 30 * time.Second
)

type managedCandidateCacheKey struct {
	policy    sqlpolicy.MaterializationPolicy
	anchor    [32]byte
	index     uint64
	rootHash  [32]byte
	stateHash [32]byte
}

type managedCandidateVerifyCall struct {
	done chan struct{}
	err  error
}

func (n *Node) clearManagedCandidateCache() {
	n.managedCandidateMu.Lock()
	n.managedCandidateVerified = nil
	n.managedCandidateOrder = nil
	n.managedCandidateMu.Unlock()
}

func (n *Node) recordVerifiedManagedCandidate(key managedCandidateCacheKey) {
	n.managedCandidateMu.Lock()
	defer n.managedCandidateMu.Unlock()
	if n.managedCandidateVerified == nil {
		n.managedCandidateVerified = make(map[managedCandidateCacheKey]struct{})
	}
	if _, exists := n.managedCandidateVerified[key]; exists {
		return
	}
	if len(n.managedCandidateOrder) >= maxVerifiedManagedCandidates {
		oldest := n.managedCandidateOrder[0]
		n.managedCandidateOrder = n.managedCandidateOrder[1:]
		delete(n.managedCandidateVerified, oldest)
	}
	n.managedCandidateVerified[key] = struct{}{}
	n.managedCandidateOrder = append(n.managedCandidateOrder, key)
}

func (n *Node) isVerifiedManagedCandidate(key managedCandidateCacheKey) bool {
	n.managedCandidateMu.Lock()
	_, ok := n.managedCandidateVerified[key]
	n.managedCandidateMu.Unlock()
	return ok
}

func (n *Node) preVerifyManagedAppendOnlySeal(ctx context.Context, seal quepaxa.CheckpointSeal) error {
	if n == nil || n.config == nil || n.checkpoints == nil || n.managedStartup == nil || !isManagedAppendOnlyProtocol(n.managedStartup.Identity.ApplicationProtocol) {
		return fmt.Errorf("managed append-only candidate verifier unavailable")
	}
	if seal.Index == 0 || seal.GenerationAnchorHash != n.managedStartup.RecoveryAnchorHash {
		return fmt.Errorf("managed append-only candidate slot or anchor is invalid")
	}
	lifetime := n.checkpointValidation.Load()
	ctx, release, err := lifetime.borrow(ctx)
	if err != nil {
		return err
	}
	defer release()
	return n.verifyManagedAppendOnlyCandidateContent(ctx, lifetime, n.materializationPolicy(), n.managedStartup.RecoveryAnchorHash, uint64(seal.Index), seal.RootHash, seal.StateHash)
}

func managedCandidateVerifyContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if deadline, ok := ctx.Deadline(); ok {
		if time.Until(deadline) > managedCandidateContentVerifyMax {
			return context.WithDeadline(context.Background(), deadline)
		}
		return context.WithTimeout(context.Background(), managedCandidateContentVerifyMax)
	}
	// Callers without a deadline (e.g. cold startup root selection for large
	// checkpoints) must not be capped at 30s, but still inherit caller
	// cancellation so canceled callers never leak detached unbounded goroutines.
	return context.WithCancel(ctx)
}

func (n *Node) verifyManagedAppendOnlyCandidateContent(ctx context.Context, lifetime *checkpointValidationLifetime, policy sqlpolicy.MaterializationPolicy, anchor [32]byte, index uint64, rootHash, stateHash [32]byte) error {
	key := managedCandidateCacheKey{
		policy:    policy,
		anchor:    anchor,
		index:     index,
		rootHash:  rootHash,
		stateHash: stateHash,
	}
	n.managedCandidateMu.Lock()
	if _, ok := n.managedCandidateVerified[key]; ok {
		n.managedCandidateMu.Unlock()
		return nil
	}
	if n.managedCandidateInflight == nil {
		n.managedCandidateInflight = make(map[managedCandidateCacheKey]*managedCandidateVerifyCall)
	}
	call, running := n.managedCandidateInflight[key]
	if !running {
		if len(n.managedCandidateInflight) >= maxInflightManagedCandidates {
			n.managedCandidateMu.Unlock()
			return network.ErrOverloaded
		}
		call = &managedCandidateVerifyCall{
			done: make(chan struct{}),
			err:  fmt.Errorf("managed append-only candidate verification aborted"),
		}
		n.managedCandidateInflight[key] = call
		n.managedCandidateMu.Unlock()

		// Borrow the validation lifetime synchronously BEFORE spawning the
		// shared goroutine so Shutdown's validation.active.Wait() can never
		// return before the goroutine has registered its active reference.
		verifyBase, verifyCancel := managedCandidateVerifyContext(ctx)
		verifyCtx, verifyRelease, borrowErr := lifetime.borrow(verifyBase)
		if borrowErr != nil {
			verifyCancel()
			call.err = borrowErr
			n.managedCandidateMu.Lock()
			delete(n.managedCandidateInflight, key)
			n.managedCandidateMu.Unlock()
			close(call.done)
			return borrowErr
		}

		go func() {
			completed := false
			defer close(call.done)
			defer verifyRelease()
			defer verifyCancel()
			defer func() {
				n.managedCandidateMu.Lock()
				delete(n.managedCandidateInflight, key)
				if completed && call.err == nil {
					if n.managedCandidateVerified == nil {
						n.managedCandidateVerified = make(map[managedCandidateCacheKey]struct{})
					}
					if _, exists := n.managedCandidateVerified[key]; !exists {
						if len(n.managedCandidateOrder) >= maxVerifiedManagedCandidates {
							oldest := n.managedCandidateOrder[0]
							n.managedCandidateOrder = n.managedCandidateOrder[1:]
							delete(n.managedCandidateVerified, oldest)
						}
						n.managedCandidateVerified[key] = struct{}{}
						n.managedCandidateOrder = append(n.managedCandidateOrder, key)
					}
				}
				n.managedCandidateMu.Unlock()
			}()
			call.err = n.verifyManagedAppendOnlyCandidateContentOnce(verifyCtx, policy, index, rootHash, stateHash)
			completed = true
		}()
	} else {
		n.managedCandidateMu.Unlock()
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-call.done:
		return call.err
	}
}

func (n *Node) verifyManagedAppendOnlyCandidateContentOnce(ctx context.Context, policy sqlpolicy.MaterializationPolicy, index uint64, rootHash, stateHash [32]byte) error {
	root, err := n.checkpoints.OpenRoot(ctx, index, rootHash)
	if err != nil {
		return err
	}
	if root.SQLExecutionPolicy != int(policy) || root.Index != index || root.Generation != index || root.Hash != stateHash {
		return fmt.Errorf("managed append-only candidate root does not match its QCKP")
	}
	if policy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		if len(root.Files) != 2 || root.Files[0].Role != checkpoint.RoleSQLite || root.Files[1].Role != checkpoint.RoleGraphData {
			return fmt.Errorf("managed Graph candidate is not the exact immutable pair")
		}
	} else if policy == sqlpolicy.ManagedRequestMaterializationPolicy {
		if len(root.Files) != 1 || root.Files[0].Role != checkpoint.RoleSQLite {
			return fmt.Errorf("managed request candidate is not a SQLite-only root")
		}
	} else {
		return fmt.Errorf("unsupported managed append-only candidate policy")
	}
	stage, err := os.MkdirTemp(n.config.DataDir, ".rhiza-managed-append-only-candidate-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	// Single-pass download + SHA-256 block integrity verification + SQL policy
	// check (avoids downloading the entire checkpoint twice from object storage).
	files, err := n.checkpoints.DownloadAndVerifyRootFiles(ctx, root, stage)
	if err != nil {
		return fmt.Errorf("managed append-only immutable objects failed content verification: %w", err)
	}
	if err := n.validateCheckpointFiles(ctx, files, index); err != nil {
		return fmt.Errorf("managed append-only candidate contents are invalid: %w", err)
	}
	return ctx.Err()
}

func (n *Node) verifyManagedAppendOnlyCandidateWithLifetime(ctx context.Context, candidate quepaxa.ManagedCheckpointCandidate, lifetime *checkpointValidationLifetime) (resultErr error) {
	ctx, release, err := lifetime.borrow(ctx)
	if err != nil {
		return err
	}
	defer release()
	defer func() { resultErr = errors.Join(resultErr, ctx.Err(), lifetime.ctx.Err()) }()
	if n == nil || n.config == nil || n.checkpoints == nil || n.archive == nil || n.managedStartup == nil || !isManagedAppendOnlyProtocol(n.managedStartup.Identity.ApplicationProtocol) {
		return fmt.Errorf("managed append-only candidate verifier unavailable")
	}
	if candidate.DecisionSlot <= candidate.Seal.Index || candidate.Seal.GenerationAnchorHash != n.managedStartup.RecoveryAnchorHash {
		return fmt.Errorf("managed append-only candidate slot or anchor is invalid")
	}
	if err := n.verifyManagedAppendOnlyCandidateContent(ctx, lifetime, n.materializationPolicy(), n.managedStartup.RecoveryAnchorHash, uint64(candidate.Seal.Index), candidate.Seal.RootHash, candidate.Seal.StateHash); err != nil {
		return err
	}
	if n.core != nil {
		if err := n.verifyManagedAppendOnlyLocalHistory(ctx, candidate.Seal); err == nil {
			return ctx.Err()
		}
	}
	return n.verifyManagedAppendOnlyArchiveHistory(ctx, candidate.Seal, candidate.DecisionSlot)
}

func (n *Node) verifyManagedAppendOnlyLocalHistory(ctx context.Context, seal quepaxa.CheckpointSeal) error {
	core := n.core
	if core == nil {
		return fmt.Errorf("local Core history unavailable")
	}
	prefix, ok := core.PrefixHash(seal.Index)
	if !ok || prefix != seal.PrefixHash || core.ConfigIDForSlot(seal.Index+1) != seal.ConfigID {
		return fmt.Errorf("local certified cut prefix or config unavailable/mismatched")
	}
	next, following, err := core.CheckpointLeaderOrders(seal.Index)
	if err != nil || !reflect.DeepEqual(next, seal.NextLeaderOrder) || !reflect.DeepEqual(following, seal.FollowingLeaderOrder) {
		return fmt.Errorf("local certified cut leader order unavailable/mismatched: %w", err)
	}
	if n.config.EnableReconfiguration {
		_, err := core.CheckpointMembership(seal.Index)
		if err != nil || seal.Membership == nil {
			return fmt.Errorf("local certified cut membership unavailable/mismatched: %w", err)
		}
		if err := core.ValidateManagedCheckpointMembership(ctx, seal); err != nil {
			return err
		}
	} else if seal.Membership != nil {
		return fmt.Errorf("fixed-membership candidate carries an unexpected history proof")
	}
	return nil
}

// When a Core has compacted away the candidate cut, verify the archive suffix
// with a real passive Core using the trusted bootstrap membership. The
// temporary recovery base is an already-certified archive base, not candidate
// validity or application installation authority.
func (n *Node) verifyManagedAppendOnlyArchiveHistory(ctx context.Context, seal quepaxa.CheckpointSeal, decisionSlot quepaxa.Slot) (resultErr error) {
	if n == nil || n.archive == nil || n.config == nil || seal.Index == 0 {
		return fmt.Errorf("managed append-only archive history verifier unavailable")
	}
	stage, err := os.MkdirTemp(n.config.DataDir, ".rhiza-managed-append-only-history-*")
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, os.RemoveAll(stage)) }()
	wal, err := qlog.Open(stage)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, wal.Close()) }()
	observerID := quepaxa.NodeID("rhiza-append-only-history-observer")
	for _, member := range n.config.Members {
		if member.ID == observerID {
			observerID = "rhiza-append-only-history-observer-1"
			break
		}
	}
	var validateValue func([]byte) error
	if n.materializationPolicy() == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		validateValue = types.ValidateManagedGraphExecutionPolicy
	} else {
		validateValue = types.ValidateManagedKVExecutionPolicy
	}
	observer, err := quepaxa.NewObserver(quepaxa.Config{NodeID: observerID, Cluster: *n.loadClusterConfig(), WAL: wal, ValidateValue: validateValue, EnableReconfiguration: n.config.EnableReconfiguration})
	if err != nil {
		return fmt.Errorf("create archive membership verifier: %w", err)
	}
	observer.SetCheckpointValidator(func(ctx context.Context, base quepaxa.CheckpointSeal) error {
		return n.checkpoints.Verify(ctx, uint64(base.Index), base.RootHash, base.StateHash)
	})
	var base quepaxa.Slot
	anchor, anchored := n.archive.GenerationAnchor()
	baseSeal, baseDecision, hasBase := n.archive.RecoveryBase()
	if anchored {
		// Only the independently verified startup base can seed this passive
		// Core. Neither a candidate nor the archive reference supplies trust.
		if hasBase || n.managedStartup == nil || !n.managedStartup.ExperimentalGenerationGuard ||
			anchor == ([32]byte{}) || anchor != n.managedStartup.RecoveryAnchorHash || anchor != seal.GenerationAnchorHash {
			return fmt.Errorf("managed history requires the original pinned generation base")
		}
		b := n.managedStartup.recoveryBase
		if b.AnchorHash != anchor || b.Index > n.archive.Tip() {
			return fmt.Errorf("managed archive history differs from verified generation base")
		}
		if err := observer.InstallFencedGenerationBase(ctx, b); err != nil {
			return fmt.Errorf("install verified managed archive generation: %w", err)
		}
		base = b.Index
	} else if seal.GenerationAnchorHash != ([32]byte{}) || n.managedStartup != nil && n.managedStartup.RecoveryAnchorHash != ([32]byte{}) {
		return fmt.Errorf("managed archive history lost its generation anchor")
	} else if hasBase {
		if err := observer.RestoreCheckpointBase(ctx, baseSeal, baseDecision); err != nil {
			return fmt.Errorf("verify certified archive history base: %w", err)
		}
		base = baseSeal.Index
	}
	if seal.Index < base || seal.Index-base > 1<<20 {
		return fmt.Errorf("managed append-only candidate cut is outside bounded retained archive history")
	}
	for from := base + 1; from <= seal.Index; {
		limit := int(min(quepaxa.Slot(256), seal.Index-from+1))
		page, tip, pageErr := n.archive.DecisionsFrom(ctx, from, limit)
		if pageErr != nil {
			return fmt.Errorf("managed append-only archive proof page unavailable (from=%d limit=%d): %w", from, limit, pageErr)
		}
		if tip < seal.Index || len(page) != limit {
			return fmt.Errorf("managed append-only archive proof page incomplete (from=%d limit=%d got=%d tip=%d seal=%d)", from, limit, len(page), tip, seal.Index)
		}
		for i, decision := range page {
			if decision.Slot != from+quepaxa.Slot(i) || sha256.Sum256(decision.Value) != decision.Hash || len(decision.Certificate) == 0 {
				return fmt.Errorf("managed append-only archive proof identity invalid at slot %d", decision.Slot)
			}
		}
		if err := observer.AcceptCertifiedValues(page); err != nil {
			return fmt.Errorf("verify managed append-only certified archive prefix: %w", err)
		}
		from += quepaxa.Slot(len(page))
	}
	prefix, ok := observer.PrefixHash(seal.Index)
	if !ok || prefix != seal.PrefixHash || observer.ConfigIDForSlot(seal.Index+1) != seal.ConfigID {
		return fmt.Errorf("managed append-only certified archive cut prefix/config differs")
	}
	next, following, err := observer.CheckpointLeaderOrders(seal.Index)
	if err != nil || !reflect.DeepEqual(next, seal.NextLeaderOrder) || !reflect.DeepEqual(following, seal.FollowingLeaderOrder) {
		return fmt.Errorf("managed append-only certified archive leader order differs: %w", err)
	}
	if n.config.EnableReconfiguration {
		history, historyErr := observer.CheckpointMembership(seal.Index)
		if historyErr == nil && seal.Membership != nil {
			historyErr = observer.ValidateManagedCheckpointMembership(ctx, seal)
		}
		if historyErr != nil || seal.Membership == nil {
			log.Print(managedAppendOnlyMembershipFailureDiagnostic(seal, decisionSlot, base, observer.ConfigIDForSlot(seal.Index+1), history, historyErr))
			return errors.Join(fmt.Errorf("managed append-only certified archive membership differs"), historyErr)
		}
	} else if seal.Membership != nil {
		return fmt.Errorf("fixed-membership archive candidate carries an unexpected history proof")
	}
	return ctx.Err()
}

// Membership contents and errors can contain endpoints or arbitrary input; only
// fixed classifications, numeric boundaries and digests belong in this log.
func managedAppendOnlyMembershipFailureDiagnostic(seal quepaxa.CheckpointSeal, decisionSlot, archiveBase quepaxa.Slot, actualConfig uint, actual quepaxa.MembershipRecord, historyErr error) string {
	reason := "record_mismatch"
	if historyErr != nil {
		reason = "history_error"
	} else if seal.Membership == nil {
		reason = "membership_missing"
	} else if reflect.DeepEqual(actual, *seal.Membership) {
		return ""
	}
	expected := quepaxa.MembershipRecord{}
	if seal.Membership != nil {
		expected = *seal.Membership
	}
	firstTransition, transitionField := -1, "none"
	var expectedAnchorMembers, actualAnchorMembers []quepaxa.Member
	if expected.Anchor != nil {
		expectedAnchorMembers = expected.Anchor.Cluster.Members
	}
	if actual.Anchor != nil {
		actualAnchorMembers = actual.Anchor.Cluster.Members
	}
	for i := 0; i < min(len(expected.Transitions), len(actual.Transitions)); i++ {
		left, right := expected.Transitions[i], actual.Transitions[i]
		if reflect.DeepEqual(left, right) {
			continue
		}
		firstTransition = i
		transitionField = "representation"
		for j, pair := range [][2]quepaxa.DecidedValue{{left.Freeze, right.Freeze}, {left.Terminal, right.Terminal}} {
			prefix := "freeze_"
			if j == 1 {
				prefix = "terminal_"
			}
			switch {
			case pair[0].Slot != pair[1].Slot:
				transitionField = prefix + "slot"
			case pair[0].Hash != pair[1].Hash:
				transitionField = prefix + "hash"
			case !reflect.DeepEqual(pair[0].Value, pair[1].Value):
				transitionField = prefix + "value"
			case !reflect.DeepEqual(pair[0].Certificate, pair[1].Certificate):
				transitionField = prefix + "certificate"
			default:
				continue
			}
			break
		}
		break
	}
	return fmt.Sprintf("MANAGED_CHECKPOINT_MEMBERSHIP_FAILURE reason=%s candidate_index=%d candidate_decision_slot=%d expected_config=%d actual_config=%d archive_base=%d expected={%s} actual={%s} bootstrap_diff=%t bootstrap_identity_diff=%t transitions_diff=%t first_transition=%d transition_field=%s anchor_diff=%t anchor_identity_diff=%t abort_diff=%t",
		reason, uint64(seal.Index), uint64(decisionSlot), seal.ConfigID, actualConfig, uint64(archiveBase),
		managedAppendOnlyMembershipRecordDiagnostic(seal.Membership), managedAppendOnlyMembershipRecordDiagnostic(&actual),
		!reflect.DeepEqual(expected.Genesis, actual.Genesis), !managedAppendOnlyMemberIdentitiesEqual(expected.Genesis.Members, actual.Genesis.Members),
		!reflect.DeepEqual(expected.Transitions, actual.Transitions), firstTransition, transitionField,
		!reflect.DeepEqual(expected.Anchor, actual.Anchor), !managedAppendOnlyMemberIdentitiesEqual(expectedAnchorMembers, actualAnchorMembers), !reflect.DeepEqual(expected.Abort, actual.Abort))
}

func managedAppendOnlyMemberIdentitiesEqual(left, right []quepaxa.Member) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i].ID != right[i].ID || left[i].PublicKey != right[i].PublicKey || left[i].WALIdentity != right[i].WALIdentity {
			return false
		}
	}
	return true
}

func managedAppendOnlyMembershipRecordDiagnostic(record *quepaxa.MembershipRecord) string {
	if record == nil {
		return "present=false"
	}
	encoded, err := json.Marshal(record)
	var digest [32]byte
	if err == nil {
		digest = sha256.Sum256(encoded)
	}
	var terminal, anchorCut, abortSlot quepaxa.Slot
	var anchorConfig uint
	var anchorRetiredNil bool
	if len(record.Transitions) != 0 {
		terminal = record.Transitions[len(record.Transitions)-1].Terminal.Slot
	}
	if record.Anchor != nil {
		anchorCut, anchorConfig, anchorRetiredNil = record.Anchor.Through, record.Anchor.Cluster.ConfigID, record.Anchor.RetiredIDs == nil
	}
	if record.Abort != nil {
		abortSlot = record.Abort.Terminal.Slot
	}
	return fmt.Sprintf("present=true hash=%x hash_valid=%t genesis_config=%d transitions=%d transitions_nil=%t last_terminal=%d anchor_present=%t anchor_cut=%d anchor_config=%d anchor_retired_nil=%t abort_present=%t abort_slot=%d",
		digest, err == nil, record.Genesis.ConfigID, len(record.Transitions), record.Transitions == nil, uint64(terminal), record.Anchor != nil, uint64(anchorCut), anchorConfig, anchorRetiredNil, record.Abort != nil, uint64(abortSlot))
}

// managedCheckpointSelectionDiagnostic contains only fixed source reason codes and
// non-identifying runtime state; errors and object-store data never enter it.
func managedCheckpointSelectionDiagnostic(reason string, preparedReadonlyLearner, localVoter bool, localConfig uint) string {
	return fmt.Sprintf("MANAGED_CHECKPOINT_SELECT_FAILURE reason=%s prepared_readonly_learner=%t local_voter=%t local_config=%d", reason, preparedReadonlyLearner, localVoter, localConfig)
}

func (n *Node) managedCheckpointSelectionFailure(reason string, err error) error {
	var preparedReadonlyLearner, localVoter bool
	var localConfig uint
	if n != nil && n.core != nil {
		localVoter = n.core.IsVoter()
		localConfig = n.core.CurrentCluster().ConfigID
		preparedReadonlyLearner = n.config != nil && n.config.Learner != nil && !localVoter && n.managedStartup != nil &&
			(n.managedStartup.Prepared != nil || n.managedStartup.verifiedAdoption != nil)
	}
	log.Print(managedCheckpointSelectionDiagnostic(reason, preparedReadonlyLearner, localVoter, localConfig))
	return err
}

func (n *Node) selectManagedAppendOnlyRoot(ctx context.Context) (*checkpoint.Checkpoint, *quepaxa.SealedCheckpoint, error) {
	return n.selectManagedAppendOnlyRootWithGenesisCheck(ctx, false)
}

// selectManagedGraphStartupRoot checks for a first published root before
// allowing the caller to evaluate its local genesis guards.
func (n *Node) selectManagedGraphStartupRoot(ctx context.Context) (*checkpoint.Checkpoint, *quepaxa.SealedCheckpoint, error) {
	return n.selectManagedAppendOnlyRootWithGenesisCheck(ctx, true)
}

func (n *Node) selectManagedAppendOnlyRootWithGenesisCheck(ctx context.Context, confirmGraphGenesis bool) (*checkpoint.Checkpoint, *quepaxa.SealedCheckpoint, error) {
	if n == nil || n.core == nil || n.checkpoints == nil || n.archive == nil || !isManagedAppendOnlyProtocol(n.managedStartup.Identity.ApplicationProtocol) {
		return nil, nil, n.managedCheckpointSelectionFailure("selection_unavailable", fmt.Errorf("managed append-only checkpoint selection unavailable"))
	}
	sealed, ok, err := n.core.LatestManagedCheckpointSeal()
	if err != nil {
		return nil, nil, n.managedCheckpointSelectionFailure("local_seal_read", err)
	}
	// Prepared/adopted learners select local H certificates before any CURRENT-driven import.
	preparedReadonlyLearner := n.config.Learner != nil && !n.core.IsVoter() &&
		(n.managedStartup.Prepared != nil || n.managedStartup.verifiedAdoption != nil)
	locator, hasLocator, err := n.checkpoints.LoadManagedAppendOnlyLocator(ctx, n.materializationPolicy())
	if err != nil {
		return nil, nil, n.managedCheckpointSelectionFailure("current_read", err)
	}
	if confirmGraphGenesis && !ok && !hasLocator {
		// A first CURRENT can be published between selection and the genesis
		// check. Validate this exact observation like any other locator, rather
		// than refusing a legitimate publication or treating it as authority.
		locator, hasLocator, err = n.checkpoints.LoadManagedAppendOnlyLocator(ctx, n.materializationPolicy())
		if err != nil {
			return nil, nil, n.managedCheckpointSelectionFailure("current_read", err)
		}
	}
	if hasLocator && !preparedReadonlyLearner && (!ok || locator.Index > uint64(sealed.Index) || locator.Index == uint64(sealed.Index) && locator.SealDecisionSlot > uint64(sealed.DecisionSlot)) {
		// Another admitted voter may have advanced the shared append-only
		// archive after this startup's first archive snapshot. Refresh and
		// validate that certified prefix before treating CURRENT as a candidate
		// rank; the locator itself never supplies certificate authority.
		if err := n.refreshManagedAppendOnlyCertifiedPrefix(ctx); err != nil {
			return nil, nil, err
		}
		sealed, ok, err = n.core.LatestManagedCheckpointSeal()
		if err != nil {
			return nil, nil, n.managedCheckpointSelectionFailure("refreshed_local_seal_read", err)
		}
	}
	if !ok {
		if hasLocator && (!preparedReadonlyLearner || confirmGraphGenesis) {
			err := fmt.Errorf("managed append-only CURRENT has no certified QCKP")
			if confirmGraphGenesis {
				err = fmt.Errorf("managed Graph recovery requires an authenticated producer root: %w", err)
			}
			return nil, nil, n.managedCheckpointSelectionFailure("current_without_certified_qckp", err)
		}
		return nil, nil, nil
	}
	if hasLocator {
		if !preparedReadonlyLearner && (locator.Index > uint64(sealed.Index) || locator.Index == uint64(sealed.Index) && locator.SealDecisionSlot > uint64(sealed.DecisionSlot)) {
			return nil, nil, n.managedCheckpointSelectionFailure("current_ahead", fmt.Errorf("managed append-only CURRENT is ahead of actual local certified selection"))
		}
		if locator.Index == uint64(sealed.Index) && locator.SealDecisionSlot == uint64(sealed.DecisionSlot) && (locator.RootHash != sealed.RootHash) {
			return nil, nil, n.managedCheckpointSelectionFailure("current_rank_conflict", fmt.Errorf("managed append-only CURRENT conflicts at the selected certificate rank"))
		}
	}
	if err := n.archive.Load(ctx); err != nil {
		return nil, nil, n.managedCheckpointSelectionFailure("archive_load", fmt.Errorf("refresh managed append-only archive snapshot: %w", err))
	}
	if n.archive.Sealed() {
		return nil, nil, n.managedCheckpointSelectionFailure("archive_sealed", fmt.Errorf("managed append-only archive is sealed"))
	}
	if n.archive.Tip() < sealed.DecisionSlot {
		return nil, nil, n.managedCheckpointSelectionFailure("archive_tip_behind", fmt.Errorf("selected managed append-only QCKP remains beyond durable archive tip"))
	}
	if baseSeal, baseDecision, hasBase := n.archive.RecoveryBase(); hasBase {
		if baseSeal.Index > sealed.Index || baseSeal.Index == sealed.Index && baseDecision.Slot > sealed.DecisionSlot {
			return nil, nil, n.managedCheckpointSelectionFailure("archive_base_ahead", fmt.Errorf("managed append-only archive base is ahead of the selected QCKP"))
		}
		if err := n.core.ValidateCheckpointBase(ctx, baseSeal, baseDecision); err != nil {
			return nil, nil, n.managedCheckpointSelectionFailure("archive_base_invalid", fmt.Errorf("managed append-only archive base differs from local certified history: %w", err))
		}
	}
	d, tip, err := n.archive.DecisionsFrom(ctx, sealed.DecisionSlot, 1)
	if err != nil || tip < sealed.DecisionSlot || len(d) != 1 || d[0].Slot != sealed.DecisionSlot {
		return nil, nil, n.managedCheckpointSelectionFailure("archive_decision_unavailable", errors.Join(fmt.Errorf("selected managed append-only QCKP is absent from durable archive"), err))
	}
	decision := d[0]
	if value, found := n.core.CertifiedValue(sealed.DecisionSlot); !found || value.Hash != decision.Hash || !bytes.Equal(value.Value, decision.Value) || sha256.Sum256(decision.Value) != decision.Hash || len(decision.Certificate) == 0 {
		return nil, nil, n.managedCheckpointSelectionFailure("core_certificate_mismatch", fmt.Errorf("selected managed append-only QCKP certificate differs from Core"))
	}
	if err := n.core.ValidateCertifiedValue(ctx, decision); err != nil {
		return nil, nil, n.managedCheckpointSelectionFailure("archive_certificate_invalid", fmt.Errorf("selected managed append-only archive certificate is invalid: %w", err))
	}
	if err := n.core.ValidateManagedCheckpointRoot(ctx, quepaxa.ManagedCheckpointCandidate{
		Value: decision.Value, Hash: decision.Hash, Seal: sealed.CheckpointSeal,
		DecisionSlot: sealed.DecisionSlot, ConfigID: n.core.ConfigIDForSlot(sealed.DecisionSlot),
	}); err != nil {
		return nil, nil, n.managedCheckpointSelectionFailure("candidate_validation", err)
	}
	root, err := n.checkpoints.OpenRoot(ctx, uint64(sealed.Index), sealed.RootHash)
	if err != nil {
		return nil, nil, n.managedCheckpointSelectionFailure("root_open", err)
	}
	if root.Hash != sealed.StateHash || root.SQLExecutionPolicy != int(n.materializationPolicy()) {
		return nil, nil, n.managedCheckpointSelectionFailure("root_state_policy_mismatch", fmt.Errorf("selected managed append-only root differs from certified QCKP"))
	}
	if hasLocator && locator.Index == uint64(sealed.Index) && locator.SealDecisionSlot == uint64(sealed.DecisionSlot) && locator.SealDecisionHash != decision.Hash {
		return nil, nil, n.managedCheckpointSelectionFailure("current_certificate_hash_mismatch", fmt.Errorf("managed append-only CURRENT certificate hash differs"))
	}
	return root, &sealed, nil
}

type managedAppendOnlyRefreshAnchor struct {
	floor, tip                   quepaxa.Slot
	root, floorPrefix, tipPrefix [32]byte
}

func (n *Node) managedAppendOnlyRefreshAnchor() (managedAppendOnlyRefreshAnchor, error) {
	floor := n.core.CompactionFloor()
	f, root, exists := n.core.RecoveryRoot()
	tip := n.core.Tip()
	floorPrefix, floorOK := n.core.PrefixHash(floor)
	tipPrefix, tipOK := n.core.PrefixHash(tip)
	if !exists || f != floor || floor == 0 || floor > tip || root == ([32]byte{}) || !floorOK || !tipOK || floorPrefix == ([32]byte{}) || tipPrefix == ([32]byte{}) {
		return managedAppendOnlyRefreshAnchor{}, fmt.Errorf("managed append-only restored prefix anchor is unavailable")
	}
	return managedAppendOnlyRefreshAnchor{floor: floor, tip: tip, root: root, floorPrefix: floorPrefix, tipPrefix: tipPrefix}, nil
}

func (n *Node) verifyManagedAppendOnlyRefreshOverlap(ctx context.Context, anchor managedAppendOnlyRefreshAnchor) error {
	prefix := anchor.floorPrefix
	for from := anchor.floor + 1; from <= anchor.tip; {
		if err := ctx.Err(); err != nil {
			return n.managedCheckpointSelectionFailure("prefix_page_incomplete", err)
		}
		limit := int(min(quepaxa.Slot(256), anchor.tip-from+1))
		page, tip, err := n.archive.DecisionsFrom(ctx, from, limit)
		if err != nil || tip < anchor.tip || len(page) != limit {
			return n.managedCheckpointSelectionFailure("prefix_page_incomplete", fmt.Errorf("restored managed append-only archive overlap is incomplete: %w", err))
		}
		for i, decision := range page {
			if decision.Slot != from+quepaxa.Slot(i) || sha256.Sum256(decision.Value) != decision.Hash || len(decision.Certificate) == 0 {
				return n.managedCheckpointSelectionFailure("prefix_decision_identity", fmt.Errorf("restored managed append-only archive overlap identity is invalid"))
			}
			if err := n.validateExecutionPolicy(decision.Value); err != nil {
				return n.managedCheckpointSelectionFailure("prefix_decision_policy", err)
			}
			prefix = quepaxa.AdvancePrefixHash(prefix, decision.Slot, decision.Hash)
		}
		from += quepaxa.Slot(len(page))
	}
	if prefix != anchor.tipPrefix {
		return n.managedCheckpointSelectionFailure("prefix_overlap_mismatch", fmt.Errorf("restored managed append-only archive overlap differs from local certified prefix"))
	}
	current, err := n.managedAppendOnlyRefreshAnchor()
	if err != nil || current != anchor {
		return n.managedCheckpointSelectionFailure("prefix_anchor_changed", fmt.Errorf("restored managed append-only prefix anchor changed during verification"))
	}
	return nil
}

func (n *Node) refreshManagedAppendOnlyCertifiedPrefix(ctx context.Context) error {
	if n == nil || n.core == nil || n.archive == nil {
		return n.managedCheckpointSelectionFailure("prefix_refresh_unavailable", fmt.Errorf("managed append-only startup prefix refresh is unavailable"))
	}
	var anchor managedAppendOnlyRefreshAnchor
	anchored := n.core.CompactionFloor() != 0
	if anchored {
		var err error
		anchor, err = n.managedAppendOnlyRefreshAnchor()
		if err != nil {
			return n.managedCheckpointSelectionFailure("prefix_anchor_invalid", err)
		}
	}
	if err := n.archive.Load(ctx); err != nil {
		return n.managedCheckpointSelectionFailure("prefix_archive_load", fmt.Errorf("refresh managed append-only archive HEAD: %w", err))
	}
	if _, _, hasBase := n.archive.RecoveryBase(); hasBase {
		return n.managedCheckpointSelectionFailure("prefix_unexpected_base", fmt.Errorf("managed append-only archive unexpectedly has a recovery base"))
	}
	tip := n.archive.Tip()
	if anchored {
		if tip < anchor.tip {
			return n.managedCheckpointSelectionFailure("prefix_page_incomplete", fmt.Errorf("managed append-only archive is behind the restored certified tip"))
		}
		// Trust the actual restored floor, not archive history below it. Verify
		// the complete overlap before any suffix can mutate the live Core.
		if err := n.verifyManagedAppendOnlyRefreshOverlap(ctx, anchor); err != nil {
			return err
		}
	}
	for from := n.core.Tip() + 1; from <= tip; {
		page, observedTip, err := n.archive.DecisionsFrom(ctx, from, 256)
		if err != nil || observedTip < tip || len(page) == 0 {
			return n.managedCheckpointSelectionFailure("prefix_page_incomplete", fmt.Errorf("refreshed managed append-only archive prefix is incomplete: %w", err))
		}
		for i, decision := range page {
			if decision.Slot != from+quepaxa.Slot(i) || sha256.Sum256(decision.Value) != decision.Hash || len(decision.Certificate) == 0 {
				return n.managedCheckpointSelectionFailure("prefix_decision_identity", fmt.Errorf("refreshed managed append-only archive identity is invalid at slot %d", decision.Slot))
			}
			if err := n.validateExecutionPolicy(decision.Value); err != nil {
				return n.managedCheckpointSelectionFailure("prefix_decision_policy", fmt.Errorf("refreshed managed append-only decision policy is invalid at slot %d: %w", decision.Slot, err))
			}
		}
		if err := n.core.AcceptCertifiedValues(page); err != nil {
			return n.managedCheckpointSelectionFailure("prefix_certificate_accept", fmt.Errorf("accept refreshed managed append-only certified prefix: %w", err))
		}
		from += quepaxa.Slot(len(page))
	}
	return nil
}

func (n *Node) promoteManagedAppendOnlySeal(ctx context.Context, sealed quepaxa.SealedCheckpoint) error {
	if n == nil || n.core == nil || n.archive == nil || n.checkpoints == nil {
		return fmt.Errorf("managed append-only promotion unavailable")
	}
	if err := n.archive.SyncThrough(ctx, n.core, sealed.DecisionSlot); err != nil {
		return err
	}
	page, tip, err := n.archive.DecisionsFrom(ctx, sealed.DecisionSlot, 1)
	if err != nil || tip < sealed.DecisionSlot || len(page) != 1 {
		return fmt.Errorf("managed append-only certificate was not archived: %w", err)
	}
	d := page[0]
	if d.Slot != sealed.DecisionSlot || sha256.Sum256(d.Value) != d.Hash || d.Hash == (quepaxa.ValueHash{}) {
		return fmt.Errorf("managed append-only archived certificate identity differs")
	}
	decoded, checkpointValue, err := quepaxa.DecodeCheckpointSeal(d.Value)
	local, exists := n.core.CertifiedValue(sealed.DecisionSlot)
	if err != nil || !checkpointValue || decoded.Index != sealed.Index || decoded.RootHash != sealed.RootHash || !exists || local.Hash != d.Hash || !bytes.Equal(local.Value, d.Value) {
		return fmt.Errorf("managed append-only archive does not contain the selected exact QCKP")
	}
	if err := n.core.ValidateCertifiedValue(ctx, d); err != nil {
		return fmt.Errorf("managed append-only archive certificate is invalid: %w", err)
	}
	if err := n.core.ValidateManagedCheckpointRoot(ctx, quepaxa.ManagedCheckpointCandidate{
		Value: d.Value, Hash: d.Hash, Seal: sealed.CheckpointSeal,
		DecisionSlot: sealed.DecisionSlot, ConfigID: n.core.ConfigIDForSlot(sealed.DecisionSlot),
	}); err != nil {
		return err
	}
	locator := checkpoint.ManagedAppendOnlyLocator{Policy: int(n.materializationPolicy()), Index: uint64(sealed.Index), RootHash: sealed.RootHash, SealDecisionSlot: uint64(d.Slot), SealDecisionHash: d.Hash}
	if err := n.checkpoints.PromoteManagedAppendOnlyLocator(ctx, locator); err != nil {
		if !errors.Is(err, checkpoint.ErrStaleCheckpoint) {
			return err
		}
		// A concurrent admitted publisher may have advanced CURRENT after this
		// exact seal was verified. Revalidate that newer locator against Core and
		// the archive; never roll CURRENT back or treat the hint as authority.
		_, newer, verifyErr := n.selectManagedAppendOnlyRoot(ctx)
		if verifyErr != nil || newer == nil || newer.Index < sealed.Index || newer.Index == sealed.Index && newer.DecisionSlot <= sealed.DecisionSlot {
			return errors.Join(err, verifyErr, fmt.Errorf("newer managed append-only CURRENT is not a verified higher-rank seal"))
		}
		if n.material != nil {
			if replayErr := n.replayLocalDecisions(ctx); replayErr != nil {
				return errors.Join(err, replayErr)
			}
		}
		if _, latest, verifyErr := n.selectManagedAppendOnlyRoot(ctx); verifyErr != nil || latest == nil || latest.Index < newer.Index || latest.Index == newer.Index && latest.DecisionSlot < newer.DecisionSlot {
			return errors.Join(err, verifyErr, fmt.Errorf("verified managed append-only root changed during stale promotion"))
		}
	}
	n.compactManagedLocalCheckpoint(ctx, sealed)
	n.markManagedGraphInitialRootComplete()
	return nil
}

// A promoted QCKP is already durable in object storage and restored locally.
// Reclaim the WAL prefix it covers without trimming the shared archive.
func (n *Node) compactManagedLocalCheckpoint(ctx context.Context, sealed quepaxa.SealedCheckpoint) {
	if n == nil || n.core == nil || n.material == nil || n.wal == nil || n.managedStartup == nil || !isManagedAppendOnlyProtocol(n.managedStartup.Identity.ApplicationProtocol) || sealed.Index == 0 || sealed.DecisionSlot <= sealed.Index || uint64(sealed.Index) > n.material.Tip() {
		return
	}
	if !managedLocalWALCompactionDue(n.wal.Bytes(), n.wal.Capacity().Limit) {
		return
	}
	if err := n.core.EnsureDurableThrough(ctx, sealed.DecisionSlot); err != nil {
		log.Printf("managed local WAL compaction deferred through %d (durable seal %d): %v", sealed.Index, sealed.DecisionSlot, err)
		return
	}
	if err := n.core.CompactManagedThrough(sealed.Index, sealed.RootHash); err != nil {
		log.Printf("managed local WAL compaction deferred through %d: %v", sealed.Index, err)
	}
}

func managedLocalWALCompactionDue(used, limit int64) bool {
	if used <= 0 || limit <= 0 {
		return false
	}
	return used >= min(int64(256<<20), limit/2)
}

func (n *Node) startManagedAppendOnlyPublisher(ctx context.Context) {
	interval := n.config.CheckpointInterval
	if interval <= 0 {
		interval = 15 * time.Minute
	}
	tail := n.config.CheckpointTailBytes
	if tail <= 0 {
		tail = 512 << 20
	}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		if err := localtesthooks.HitBackgroundPublication(ctx, "checkpoint"); err != nil {
			return
		}
		var last time.Time
		failures := 0
		for {
			if last.IsZero() || time.Since(last) >= interval || n.wal.Bytes() >= tail {
				if err := n.publishManagedAppendOnlyCheckpoint(ctx); err != nil {
					failures++
					if ctx.Err() == nil {
						log.Printf("managed append-only checkpoint publication deferred (failures=%d): %v", failures, err)
					}
				} else {
					last = time.Now()
					failures = 0
				}
			}
			base := n.managedCheckpointPublisherDelay(interval)
			timer := time.NewTimer(checkpointPublisherRetryDelay(base, interval, failures))
			select {
			case <-ctx.Done():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				return
			case <-timer.C:
			}
		}
	}()
}

func (n *Node) publishManagedAppendOnlyCheckpoint(ctx context.Context) error {
	if n == nil || n.managedStartup == nil || !isManagedAppendOnlyProtocol(n.managedStartup.Identity.ApplicationProtocol) || n.core == nil || n.material == nil || n.checkpoints == nil || n.archive == nil {
		return fmt.Errorf("managed append-only checkpoint runtime unavailable")
	}
	n.compactionMu.Lock()
	defer n.compactionMu.Unlock()
	if err := n.ensureInitialManagedAdmission(ctx); err != nil {
		return err
	}
	if !n.core.IsVoter() {
		return fmt.Errorf("managed append-only checkpoint requires an active voter")
	}
	if sealed, ok, err := n.core.LatestManagedCheckpointSeal(); err != nil {
		return err
	} else if ok {
		if err := n.promoteManagedAppendOnlySeal(ctx, sealed); err != nil {
			return err
		}
		if uint64(sealed.Index) >= n.material.StateTip() {
			return nil
		}
	}
	// A fresh empty runtime or a cluster resting on a reconfiguration terminal
	// slot needs a positive non-boundary cut before capturing an immutable
	// snapshot pair; this control proposal is not an application write.
	if err := n.ensureManagedCheckpointCutReady(ctx); err != nil {
		return err
	}
	files, cut, cleanup, err := n.material.CheckpointFilesAt(ctx)
	if err != nil {
		return err
	}
	defer cleanup()
	if cut == 0 || cut > uint64(n.core.Tip()) {
		return fmt.Errorf("managed append-only snapshot cut lies outside certified history")
	}
	if n.config.EnableReconfiguration {
		if _, historyErr := n.core.CheckpointMembership(quepaxa.Slot(cut)); historyErr != nil {
			return historyErr
		}
	}
	actual := make([]checkpoint.File, 0, len(files))
	sources := make([]checkpoint.Source, 0, len(files))
	for _, file := range files {
		actual = append(actual, checkpoint.File{Role: string(file.Role), Path: file.Path})
		sources = append(sources, checkpoint.Source{Role: string(file.Role), Path: file.Path})
	}
	if err := n.validateCheckpointFiles(ctx, actual, cut); err != nil {
		return err
	}
	var root *checkpoint.Checkpoint
	reusedAnchor := false
	if base := n.managedStartup.recoveryBase; base.Index != 0 && cut == uint64(base.Index) {
		// Reuse the verified generation-anchor root at the exact anchor slot
		// instead of publishing a second root with generation-tagged block refs
		// that would conflict with InstallFencedGenerationBase on chained DR.
		root, err = n.checkpoints.OpenRoot(ctx, uint64(base.Index), base.RootHash)
		reusedAnchor = true
	} else {
		root, err = n.checkpoints.CreateManagedAppendOnlyCandidate(ctx, sources, cut)
	}
	if err != nil {
		return err
	}
	if !reusedAnchor {
		// Publisher already validated the exact local snapshot files and just
		// uploaded the content-addressed blocks and root. Seed the local cache
		// so the publisher's own Record path does not re-download from S3.
		n.recordVerifiedManagedCandidate(managedCandidateCacheKey{
			policy:    n.materializationPolicy(),
			anchor:    n.managedStartup.RecoveryAnchorHash,
			index:     cut,
			rootHash:  root.RootHash,
			stateHash: root.Hash,
		})
	}
	if err := n.archive.SyncThrough(ctx, n.core, quepaxa.Slot(cut)); err != nil {
		return err
	}
	prefix, ok := n.core.PrefixHash(quepaxa.Slot(cut))
	if !ok {
		return fmt.Errorf("managed append-only checkpoint prefix unavailable")
	}
	next, following, err := n.core.CheckpointLeaderOrders(quepaxa.Slot(cut))
	if err != nil {
		return err
	}
	seal := quepaxa.CheckpointSeal{ConfigID: n.core.ConfigIDForSlot(quepaxa.Slot(cut) + 1), Index: quepaxa.Slot(cut), RootHash: root.RootHash, StateHash: root.Hash, PrefixHash: prefix, NextLeaderOrder: next, FollowingLeaderOrder: following, GenerationAnchorHash: n.core.GenerationAnchorHash()}
	if n.config.EnableReconfiguration {
		history, historyErr := n.core.CheckpointMembership(seal.Index)
		if historyErr != nil {
			return historyErr
		}
		seal.Membership = &history
	}
	value, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		return err
	}
	// Best-effort pre-verify on voter peers BEFORE acquiring a consensus slot
	// so peers download and validate the checkpoint off the Record critical path.
	n.transportMu.RLock()
	transport := n.transport
	n.transportMu.RUnlock()
	if transport != nil {
		transport.PreVerifyCheckpoint(ctx, value)
	}
	if _, _, err := n.core.Propose(ctx, value); err != nil {
		return err
	}
	if err := n.replayLocalDecisions(ctx); err != nil {
		return err
	}
	sealed, exists, err := n.core.LatestManagedCheckpointSeal()
	if err != nil || !exists {
		return fmt.Errorf("managed append-only QCKP was not certified: %w", err)
	}
	return n.promoteManagedAppendOnlySeal(ctx, sealed)
}
