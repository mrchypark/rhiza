package node

import (
	"context"
	"sync"
	"time"
)

// admissionChecks coalesces concurrent managed write-admission checks into
// a single in-flight round, matching generationChecks' singleflight semantics.
// A running round is never joined directly so late callers see an updated cut.
type admissionChecks struct {
	mu      sync.Mutex
	running bool
	next    *admissionBatch
}

type admissionBatch struct {
	done        chan struct{}
	baseCtx     context.Context
	err         error
	waiters     int
	requireLive bool
	cancel      context.CancelFunc
}

type admissionFunc func(ctx context.Context, requireLive bool) error

func (q *admissionChecks) wait(ctx, lifetime context.Context, wg *sync.WaitGroup, requireLive bool, admit admissionFunc) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	if q.next == nil {
		q.next = &admissionBatch{
			done:    make(chan struct{}),
			baseCtx: context.WithoutCancel(ctx),
		}
	}
	b := q.next
	b.waiters++
	if requireLive {
		b.requireLive = true
	}
	if !q.running {
		q.running = true
		wg.Go(func() { q.run(lifetime, admit) })
	}
	q.mu.Unlock()

	select {
	case <-ctx.Done():
		q.mu.Lock()
		b.waiters--
		if b.waiters == 0 {
			if q.next == b {
				q.next = nil
			} else if b.cancel != nil {
				b.cancel()
			}
		}
		q.mu.Unlock()
		return ctx.Err()
	case <-b.done:
		if err := ctx.Err(); err != nil {
			return err
		}
		return b.err
	}
}

func (q *admissionChecks) run(lifetime context.Context, admit admissionFunc) {
	q.mu.Lock()
	for q.next != nil {
		b := q.next
		q.next = nil
		base := b.baseCtx
		if base == nil {
			base = context.Background()
		}
		ctx, cancel := context.WithTimeout(base, 30*time.Second)
		var stopLifetime func() bool
		if lifetime != nil {
			stopLifetime = context.AfterFunc(lifetime, cancel)
		}
		b.cancel = cancel
		requireLive := b.requireLive
		q.mu.Unlock()

		b.err = admit(ctx, requireLive)
		if b.err == nil {
			b.err = ctx.Err()
		}
		if stopLifetime != nil {
			stopLifetime()
		}
		cancel()

		q.mu.Lock()
		close(b.done)
	}
	q.running = false
	q.mu.Unlock()
}
