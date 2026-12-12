package node

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

const managedMembershipTransitionWait = 10 * time.Second

// The Host checks the exact immutable repair origin while the Node checks
// actual voter activation. A successful checker never grants admission.
type managedLearnerStartupChecker interface {
	ValidateManagedLearnerStartup(context.Context, ManagedStartupIdentity) error
}

// WaitForManagedLearnerPromotion keeps an actually adopted managed learner's
// peer runtime alive while the survivors install its voter terminal. It does
// not admit an application request, propose a value, or retry a failed check.
// Original members are unchanged. Only a verified adoption of this exact WAL
// may wait; retirement, runtime/authority errors and cancellation fail closed.
// A learner's startup checker must also implement ValidateManagedLearnerStartup
// to revalidate its exact repair origin while promotion is pending.
// The caller must still perform ordinary initial application admission.
func (n *Node) WaitForManagedLearnerPromotion(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if n == nil || n.config == nil {
		return network.ErrNotReady
	}
	if n.config.Learner == nil || n.managedInitiallyAdmitted.Load() {
		return nil
	}
	startup := n.managedStartup
	// Fresh adoption is verified and persisted by OpenManaged before this
	// pointer is installed. A retained restart additionally carries the loaded
	// origin digest; the fresh in-memory restore result does not contain it.
	if startup == nil || startup.verifiedAdoption == nil || startup.Checker == nil || n.core == nil ||
		startup.Identity.Fresh || startup.BootstrapMember || len(startup.RepairOrigin) == 0 ||
		startup.verifiedAdoption.Identity != startup.Identity.Member || startup.verifiedAdoption.WALIdentity != n.core.WALIdentity() ||
		startup.Prepared == nil && startup.verifiedAdoption.OriginDigest != managedRepairOriginDigest(startup.RepairOrigin) {
		return network.ErrNotReady
	}
	_, ctx, release, err := n.borrowInternalApplication(ctx)
	if err != nil {
		return err
	}
	defer release()
	checker, ok := startup.Checker.(managedLearnerStartupChecker)
	if !ok {
		return fmt.Errorf("managed learner startup checker unavailable")
	}
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := n.checkInternalApplicationRuntime(ctx); err != nil {
			return err
		}
		if err := startup.Checker.ValidateManagedStartup(ctx, startup.Identity); err != nil {
			return err
		}
		if n.core.IsRetired(n.config.NodeID) {
			return network.ErrNotReady
		}
		if n.core.CanParticipateReadIndex() {
			return ctx.Err()
		}
		if err := checker.ValidateManagedLearnerStartup(ctx, startup.Identity); err != nil {
			return err
		}
		if isRetainedClusterMember(n.core.CurrentCluster(), n.config.NodeID) {
			// The target may be installed before its terminal's local fsync.
			// Use the existing bounded retained-voter activation, not a second
			// learner poll or an application proposal.
			return n.waitForManagedVoterAdmission(ctx)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func isRetainedClusterMember(cluster quepaxa.Cluster, id quepaxa.NodeID) bool {
	for _, member := range cluster.Members {
		if string(member.ID) == string(id) {
			return true
		}
	}
	return false
}

// A retained voter can observe the certified target before its terminal is locally durable.
func (n *Node) waitForManagedLocalReadVoter(ctx context.Context) error {
	if n.core.IsVoter() {
		return nil
	}
	if err := n.waitForManagedVoterAdmission(ctx); err != nil {
		return err
	}
	if !n.core.IsVoter() {
		return network.ErrNotReady
	}
	return nil
}

// waitForManagedVoterAdmission keeps control-barrier and application
// admission behind the certified terminal. A stable non-voter fails without
// allocating a wait; only an actual retained transition uses the bounded poll.
func (n *Node) waitForManagedVoterAdmission(ctx context.Context) error {
	if n.core.CanParticipateReadIndex() {
		return nil
	}
	if err := n.WaitForManagedMembershipTransition(ctx); err != nil {
		return err
	}
	if !n.core.CanParticipateReadIndex() {
		// A certified terminal can be installed before its local fsync marker.
		// ReadIndex performs that exact bounded activation before proving quorum;
		// discard its view here so the ordinary admission still owns the barrier.
		if _, _, err := n.core.ReadIndex(ctx); err != nil {
			return err
		}
		if !n.core.CanParticipateReadIndex() {
			admissionErr := fmt.Errorf("internal application has no active voter admission")
			if pending, ok := n.core.PendingReconfiguration(); ok {
				if isRetainedClusterMember(pending, n.core.NodeID()) {
					return errors.Join(network.ErrNotReady, quepaxa.ErrReconfigurationDrain, admissionErr)
				}
				return network.ErrNotReady
			}
			return admissionErr
		}
	}
	return nil
}

// WaitForManagedMembershipTransition keeps a retained voter's client request
// outside runtime and mutation admission until the Core has installed the
// already-certified terminal. It never proposes, replays application values,
// or grants admission authority.
func (n *Node) WaitForManagedMembershipTransition(ctx context.Context) error {
	if n == nil || n.core == nil {
		return nil
	}
	pending, ok := n.core.PendingReconfiguration()
	if !ok {
		return nil
	}
	if !isRetainedClusterMember(pending, n.core.NodeID()) {
		return network.ErrNotReady
	}

	if n.lifetime != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(n.lifetime, cancel)
		defer stop()
	}
	recoveryCtx, cancel := context.WithTimeout(ctx, managedMembershipTransitionWait)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, pending := n.core.PendingReconfiguration(); !pending {
			return nil
		}
		if n.core.RecoverFrozenMembership(recoveryCtx) {
			return nil
		}
		select {
		case <-recoveryCtx.Done():
			if n.lifetime != nil && n.lifetime.Err() != nil {
				return network.ErrNotReady
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			return fmt.Errorf("managed membership transition did not finish: %w", quepaxa.ErrQuorumUnavailable)
		case <-ticker.C:
		}
	}
}
