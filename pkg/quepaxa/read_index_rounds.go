package quepaxa

import (
	"context"
	"runtime"
	"sync"
)

// Only a round preparing its RPCs is joinable. There is no cache, queue behind
// a slow peer, or timer on the uncontended read path.
type readIndexRounds struct {
	mu      sync.Mutex
	active  int
	open    bool
	pending *readIndexBatch
}

type readIndexBatch struct {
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
		return nil, done
	}
	if r.pending == nil {
		r.pending = &readIndexBatch{done: make(chan struct{})}
	}
	return r.pending, done
}

func (r *readIndexRounds) seal() *readIndexBatch {
	r.mu.Lock()
	if r.active > 1 {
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
	r.mu.Unlock()
}
