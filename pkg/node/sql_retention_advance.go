package node

import (
	"context"
	"crypto/rand"
	"fmt"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// A single worker per node proposes at most one barrier per interval. Multiple
// live voters may propose concurrently; this is not a cluster-wide rate limit.
const sqlRetentionBarrierInterval = time.Second
const sqlRetentionBarrierTimeout = 5 * time.Second

// SQLRetentionBarrierStatus is a local, eventually updated worker snapshot.
type SQLRetentionBarrierStatus struct {
	LastTargetSlot     uint64
	Attempts           uint64
	Completed          uint64
	Errors             uint64
	QuorumCheckPending bool
}

// SQLRetentionBarriers reports maintenance attempts, not quorum availability.
func (n *Node) SQLRetentionBarriers() SQLRetentionBarrierStatus {
	return SQLRetentionBarrierStatus{
		LastTargetSlot:     n.sqlRetentionBarrierTarget.Load(),
		Attempts:           n.sqlRetentionBarrierAttempts.Load(),
		Completed:          n.sqlRetentionBarrierCompleted.Load(),
		Errors:             n.sqlRetentionBarrierErrors.Load(),
		QuorumCheckPending: n.sqlRetentionQuorumBlocked.Load(),
	}
}

// Worker-local pacing only. A missed cycle cannot carry an old success forward.
type retentionProgress struct {
	target uint64
	slot   quepaxa.Slot
}

func (p retentionProgress) forTarget(target uint64) quepaxa.Slot {
	if target == 0 || p.target != target {
		return 0
	}
	return p.slot
}

func (n *Node) runSQLRetentionBarriers(ctx context.Context) {
	n.runSQLRetentionBarriersAt(ctx, localtesthooks.RetentionInterval(sqlRetentionBarrierInterval))
}

func (n *Node) runSQLRetentionBarriersAt(ctx context.Context, interval time.Duration) {
	var previous retentionProgress
	runSQLRetentionBarrierLoop(ctx, interval, func(ctx context.Context) {
		previous = n.advanceSQLRetention(ctx, previous)
	})
}

func runSQLRetentionBarrierLoop(ctx context.Context, interval time.Duration, advance func(context.Context)) {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		advance(ctx)
		timer.Reset(interval)
	}
}

func (n *Node) advanceSQLRetention(ctx context.Context, previous retentionProgress) (next retentionProgress) {
	if localtesthooks.RetentionPaused() {
		return
	}
	localtesthooks.RecordRetentionCycle()
	if !n.ready.Load() || n.material == nil || n.core == nil || n.server == nil || !n.core.IsVoter() {
		return
	}
	operation, cancel := context.WithTimeout(ctx, sqlRetentionBarrierTimeout)
	defer cancel()
	applied := n.material.Tip()
	if n.sqlRetentionScanned.Load() && n.sqlRetentionScannedTip.Load() == applied && n.sqlRetentionBarrierTarget.Load() == 0 {
		return
	}
	target, err := n.material.SQLRetentionBarrierTarget(operation)
	if err != nil {
		n.observeSQLRetention("target-error", err)
		n.sqlRetentionBarrierErrors.Add(1)
		return
	}
	n.sqlRetentionBarrierTarget.Store(target)
	n.observeSQLRetention("scan", nil)
	n.sqlRetentionScannedTip.Store(applied)
	n.sqlRetentionScanned.Store(true)
	if target == 0 || !n.Ready() {
		return
	}
	if n.sqlRetentionQuorumBlocked.Load() {
		if _, _, err := n.core.ReadIndex(operation); err != nil {
			n.observeSQLRetention("read-index-error", err)
			return
		}
		n.sqlRetentionQuorumBlocked.Store(false)
	}
	slot := n.proposeSQLRetentionBarrier(operation, ctx, previous.forTarget(target))
	if slot == 0 {
		return
	}
	return retentionProgress{target: target, slot: slot}
}

func (n *Node) proposeSQLRetentionBarrier(operation, lifetime context.Context, previous quepaxa.Slot) quepaxa.Slot {
	// Preferred proposers get a head start, but no lease or exclusive ownership.
	if !waitRetentionProposer(operation, n.core.NodeID(), n.core.ProposerOrder(), n.core.Tip, previous) {
		return 0
	}
	var nonce [types.ReadBarrierNonceSize]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		n.observeSQLRetention("nonce-error", err)
		n.sqlRetentionBarrierErrors.Add(1)
		return 0
	}
	if operation.Err() != nil || lifetime.Err() != nil {
		return 0
	}
	n.sqlRetentionBarrierAttempts.Add(1)
	n.observeSQLRetention("proposal-start", nil)
	value := types.EncodeReadBarrier(nonce)
	var slot quepaxa.Slot
	var err error
	if n.core.LocalMode() {
		slot, err = n.server.ProposeLocalRetentionControl(lifetime, value)
	} else {
		slot, err = n.server.ProposeRetentionControl(operation, value)
	}
	n.observeSQLRetention("proposal-return", err)
	if err == nil {
		n.sqlRetentionBarrierCompleted.Add(1)
		return slot
	}
	n.sqlRetentionBarrierErrors.Add(1)
	n.sqlRetentionQuorumBlocked.Store(true)
	return 0
}

func waitRetentionProposer(ctx context.Context, local quepaxa.NodeID, order []quepaxa.NodeID, tip func() quepaxa.Slot, previous quepaxa.Slot) bool {
	start := tip()
	for rank, id := range order {
		if id != local {
			continue
		}
		if rank == 0 {
			return ctx.Err() == nil
		}
		stagger := 100 * time.Millisecond
		if previous != 0 && start == previous {
			stagger = 25 * time.Millisecond
		}
		delay := time.Duration(min(rank, 20)) * stagger
		wait := time.NewTimer(delay)
		defer wait.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-wait.C:
			if localtesthooks.Enabled {
				localtesthooks.ObserveRetention(localtesthooks.RetentionObservation{
					Stage: fmt.Sprintf("fallback-rank-%d-delay-%s", rank, delay),
				})
			}
			return ctx.Err() == nil && tip() == start
		}
	}
	return false
}
