package quepaxa

import (
	"context"
	"runtime"
	"sync"
	"time"
)

// Only a round preparing its RPCs is joinable. There is no cache, queue behind
// a slow peer, or timer on the uncontended read path.
type readIndexRounds struct {
	mu      sync.Mutex
	active  int
	open    bool
	pending *readIndexBatch
	// Only the open owner with at least two earlier rounds can wait.
	wake      chan struct{}
	ownerDone <-chan struct{}
}

type readIndexBatch struct {
	waiters  int
	done     chan struct{}
	configID uint
	tip      Slot
	source   NodeID
	ok       bool
}

// The owner gets nil. Allocate a result only when a second caller joins.
func (r *readIndexRounds) enter(ctx context.Context) (*readIndexBatch, <-chan struct{}) {
	// Both owner and waiters must resolve Done before admission. A shared
	// context can run a nested read under sync.Once on the first Done call.
	done := ctx.Done()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.open {
		r.active++
		r.open = true
		if r.active >= 3 {
			r.wake = make(chan struct{}, 1)
			r.ownerDone = done
		}
		return nil, done
	}
	if r.pending == nil {
		r.pending = &readIndexBatch{done: make(chan struct{})}
	}
	if r.wake != nil {
		r.pending.waiters++
		if r.pending.waiters == 3 { // owner plus three waiters
			r.signal()
		}
	}
	return r.pending, done
}

// Called with mu held. Completion is only a scheduling hint, never evidence
// for the open round. Coalesce hints even if the owner hasn't reached seal.
func (r *readIndexRounds) signal() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *readIndexRounds) seal() *readIndexBatch {
	r.mu.Lock()
	if r.wake != nil {
		wake, done := r.wake, r.ownerDone
		r.mu.Unlock()
		timer := time.NewTimer(75 * time.Microsecond)
		select {
		case <-wake:
		case <-done:
		case <-timer.C:
		}
		timer.Stop()
		r.mu.Lock()
		r.wake, r.ownerDone = nil, nil
	} else if r.active > 1 {
		// Under contention, let already-runnable readers join this round.
		r.mu.Unlock()
		runtime.Gosched()
		r.mu.Lock()
	}
	b := r.pending
	r.open, r.pending = false, nil
	r.mu.Unlock()
	return b
}

func (r *readIndexRounds) finish() {
	r.mu.Lock()
	r.active--
	if r.wake != nil {
		r.signal()
	}
	r.mu.Unlock()
}
