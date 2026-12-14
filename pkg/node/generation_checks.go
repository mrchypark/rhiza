package node

import (
	"context"
	"sync"
	"time"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// Only responses that have passed their own durability checks may queue.
// A running read is never joinable: its HEAD may already be stale.
type generationChecks struct {
	mu      sync.Mutex
	running bool
	next    *generationBatch
}

type generationBatch struct {
	done    chan struct{}
	tip     quepaxa.Slot
	err     error
	waiters int
	cancel  context.CancelFunc
}

type generationRead func(context.Context) (quepaxa.Slot, error)

func (q *generationChecks) wait(ctx, lifetime context.Context, wg *sync.WaitGroup, check generationRead) (quepaxa.Slot, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	q.mu.Lock()
	if q.next == nil {
		q.next = &generationBatch{done: make(chan struct{})}
	}
	b := q.next
	b.waiters++
	if !q.running {
		q.running = true
		wg.Go(func() { q.run(lifetime, check) })
	}
	q.mu.Unlock()

	select {
	case <-ctx.Done():
		q.mu.Lock()
		b.waiters--
		if b.waiters == 0 {
			if q.next == b {
				q.next = nil
			} else {
				b.cancel()
			}
		}
		q.mu.Unlock()
		return 0, ctx.Err()
	case <-b.done:
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return b.tip, b.err
	}
}

func (q *generationChecks) run(lifetime context.Context, check generationRead) {
	if lifetime == nil {
		lifetime = context.Background()
	}
	q.mu.Lock()
	for q.next != nil {
		b := q.next
		q.next = nil
		ctx, cancel := context.WithTimeout(lifetime, 30*time.Second)
		b.cancel = cancel
		q.mu.Unlock()

		b.err = ctx.Err()
		if b.err == nil {
			b.tip, b.err = check(ctx)
			if b.err == nil {
				b.err = ctx.Err()
			}
		}
		cancel()

		q.mu.Lock()
		close(b.done)
	}
	q.running = false
	q.mu.Unlock()
}
