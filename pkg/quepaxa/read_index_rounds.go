package quepaxa

import (
	"context"
	"runtime"
	"sync"
)

// Only a round preparing its RPCs is joinable. There is no cache, queue behind
// a slow peer, or timer on the uncontended read path.
type readIndexRounds struct {
	mu        sync.Mutex
	active    int
	open      bool
	ownerDone <-chan struct{}
	pending   *readIndexBatch
}

type readIndexBatch struct {
	joined   int // protected by readIndexRounds.mu until seal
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
		r.ownerDone = done
		return nil, done
	}
	if r.pending == nil {
		r.pending = &readIndexBatch{done: make(chan struct{})}
	}
	r.pending.joined++
	return r.pending, done
}

func (r *readIndexRounds) seal(fixedThree bool) *readIndexBatch {
	return r.sealWithYield(fixedThree, runtime.Gosched)
}

func (r *readIndexRounds) sealWithYield(fixedThree bool, yield func()) *readIndexBatch {
	r.mu.Lock()
	// Keep the ordinary single yield for overlapping rounds. For a fixed
	// three-voter burst, extend only while new readers actually join.
	// Never wait for another round's RPC, or invoke context methods here.
	const maxYields = 4
collect:
	for i := 0; i < maxYields && (r.active > 1 || fixedThree && r.pending != nil); i++ {
		before := 0
		if r.pending != nil {
			before = r.pending.joined
		}
		if fixedThree {
			select {
			case <-r.ownerDone:
				break collect
			default:
			}
		}
		r.mu.Unlock()
		yield()
		r.mu.Lock()
		if !fixedThree || r.pending == nil || r.pending.joined == before {
			break
		}
	}
	b := r.pending
	r.open, r.pending, r.ownerDone = false, nil, nil
	r.mu.Unlock()
	return b
}

func (r *readIndexRounds) finish() {
	r.mu.Lock()
	r.active--
	r.mu.Unlock()
}
