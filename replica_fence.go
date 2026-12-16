package rhiza

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

const learnerFenceBudget = 5 * time.Second

// One worker serializes fence reads with ordinary certified catch-up. Only
// queued callers share a batch; no in-flight or completed proof is reusable.
type learnerFences struct {
	// Under syncMu, remember only the voter index, never its proof.
	preferred int
	request   func(context.Context, quepaxa.NodeID) (quepaxa.Slot, quepaxa.ValueHash, error)
	mu        sync.Mutex
	pending   *learnerFenceBatch
	wake      chan struct{}
}

type learnerFenceBatch struct {
	ctx     context.Context
	cancel  context.CancelFunc
	waiters int
	done    chan struct{}
	slot    quepaxa.Slot
	err     error
}

func (r *ReadReplica) learnerReadFence(ctx context.Context) (quepaxa.Slot, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	f := &r.fences
	if !r.ready.Load() || r.ctx.Err() != nil || f.request == nil {
		return 0, ErrNotReady
	}
	// Include queueing, waiting for ordinary sync, all peers and catch-up in
	// one budget. Preserve an earlier deadline or cancellation from the caller.
	wait, stop := context.WithTimeout(ctx, learnerFenceBudget)
	defer stop()
	f.mu.Lock()
	b := f.pending
	if b == nil {
		work, cancel := context.WithTimeout(r.ctx, learnerFenceBudget)
		b = &learnerFenceBatch{ctx: work, cancel: cancel, done: make(chan struct{})}
		f.pending = b
		select {
		case f.wake <- struct{}{}:
		default:
		}
	}
	b.waiters++
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		b.waiters--
		if b.waiters == 0 {
			if f.pending == b {
				f.pending = nil
			}
			b.cancel()
		}
		f.mu.Unlock()
	}()
	select {
	case <-wait.Done():
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, quepaxa.ErrQuorumUnavailable
	case <-r.ctx.Done():
		return 0, ErrNotReady
	case <-b.done:
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if wait.Err() != nil || errors.Is(b.err, context.DeadlineExceeded) {
			return 0, quepaxa.ErrQuorumUnavailable
		}
		return b.slot, b.err
	}
}

func (r *ReadReplica) runLearnerFences() {
	defer r.wg.Done()
	f := &r.fences
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-f.wake:
		}
		r.syncMu.Lock()
		f.mu.Lock()
		b := f.pending
		f.pending = nil
		f.mu.Unlock()
		if b != nil {
			b.slot, b.err = r.verifyLearnerFence(b.ctx)
			b.cancel()
			close(b.done)
		}
		r.syncMu.Unlock()
	}
}

// verifyLearnerFence runs under syncMu. A local prefix ahead of the voter's
// proof cannot be served: the extra suffix is not covered by that observation.
func (r *ReadReplica) verifyLearnerFence(ctx context.Context) (quepaxa.Slot, error) {
	if !r.ready.Load() {
		return 0, ErrNotReady
	}
	for offset := range len(r.config.Members) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		index := (r.fences.preferred + offset) % len(r.config.Members)
		voter := r.config.Members[index].ID
		deadline, _ := ctx.Deadline()
		remaining := len(r.config.Members) - offset
		attempt, cancel := context.WithTimeout(ctx, time.Until(deadline)/time.Duration(remaining))
		slot, hash, err := r.fences.request(attempt, voter)
		expired := attempt.Err() != nil
		cancel()
		if err != nil || expired {
			continue
		}
		if r.core.Tip() < slot {
			r.peerCursor = index
			err := r.syncPeerThrough(ctx, slot)
			if errors.Is(err, quepaxa.ErrCompacted) {
				if err = r.stopLearnerCheckpointJob(); err == nil && r.ready.Load() {
					err = r.syncObjectStore(ctx)
				}
			}
			if err != nil {
				return 0, fmt.Errorf("learner fence catch-up: %w", err)
			}
		}
		var local [32]byte
		if slot != 0 {
			var ok bool
			local, ok = r.core.PrefixHash(slot)
			if !ok {
				return 0, fmt.Errorf("%w: learner prefix unavailable", ErrNotReady)
			}
		}
		if local != hash {
			return 0, r.rejectLearnerHistory(fmt.Errorf("%w: learner fence history mismatch", ErrNotReady))
		}
		if r.core.Tip() != slot {
			return 0, fmt.Errorf("%w: learner prefix exceeds voter fence", ErrNotReady)
		}
		if err := r.applyCertified(ctx); err != nil {
			return 0, err
		}
		if !r.ready.Load() || r.material.Tip() != uint64(slot) {
			return 0, ErrNotReady
		}
		if slot > r.core.CompactionFloor() {
			last, ok := r.core.CertifiedValue(slot)
			if !ok {
				return 0, ErrNotReady
			}
			if err := r.material.ValidateTip(uint64(slot), last.Value); err != nil {
				return 0, r.rejectLearnerHistory(fmt.Errorf("%w: learner materialization: %w", ErrNotReady, err))
			}
		}
		if err := ctx.Err(); err != nil {
			return slot, err
		}
		r.fences.preferred = index
		return slot, nil
	}
	return 0, quepaxa.ErrQuorumUnavailable
}

// A conflicting proof invalidates the local view, unlike an unavailable
// peer or a stale fence. Stop replay and local service until reopen.
func (r *ReadReplica) rejectLearnerHistory(err error) error {
	r.latchLearnerCheckpointFailure(err)
	r.statusMu.Lock()
	r.status.LastError = err.Error()
	r.statusMu.Unlock()
	return err
}
