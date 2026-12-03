package rhiza_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrchypark/rhiza"
)

// Open's context owns the DB runtime too. Only initialization follows the
// current phase deadline; canceling a completed phase must not stop a live DB.
type embeddedHistoryPhase struct {
	runtime       context.Context
	cancelRuntime context.CancelFunc
	ctx           context.Context
	cancel        context.CancelFunc
	budget        time.Duration
	failed        error
	started       time.Time
}

func newEmbeddedHistoryPhase(t *testing.T, budget time.Duration) *embeddedHistoryPhase {
	t.Helper()
	runtime, cancelRuntime := context.WithCancel(context.Background())
	ctx, cancel := context.WithTimeout(runtime, budget)
	p := &embeddedHistoryPhase{runtime: runtime, cancelRuntime: cancelRuntime, ctx: ctx, cancel: cancel, budget: budget, started: time.Now()}
	t.Cleanup(func() {
		p.cancel()
		cancelRuntime()
	})
	return p
}

func (p *embeddedHistoryPhase) initialization() (context.Context, func(error) error) {
	done := make(chan struct{})
	stop := context.AfterFunc(p.ctx, func() {
		p.cancelRuntime()
		close(done)
	})
	return p.runtime, func(err error) error {
		if !stop() {
			<-done
		}
		if err != nil {
			p.failed = err
			p.cancelRuntime()
			return err
		}
		if err := p.ctx.Err(); err != nil {
			p.failed = err
			p.cancelRuntime()
			return err
		}
		return nil
	}
}

func (p *embeddedHistoryPhase) next() error {
	if p.failed != nil {
		return fmt.Errorf("previous fixture initialization failed: %w", p.failed)
	}
	if err := p.ctx.Err(); err != nil {
		return fmt.Errorf("previous fixture phase did not complete: %w", err)
	}
	p.cancel()
	p.ctx, p.cancel = context.WithTimeout(p.runtime, p.budget)
	p.started = time.Now()
	return nil
}

func newPhasedEmbeddedHistory(t *testing.T, cfg rhiza.Config, budget time.Duration) *embeddedHistory {
	t.Helper()
	p := newEmbeddedHistoryPhase(t, budget)
	t.Cleanup(func() { t.Logf("final fixture phase elapsed=%s context_error=%v", time.Since(p.started), p.ctx.Err()) })
	return initializeEmbeddedHistory(t, false, &embeddedHistory{ctx: p.ctx, cfg: cfg, phase: p})
}

func (h *embeddedHistory) nextPhase() {
	h.t.Helper()
	if h.db != nil {
		h.t.Fatal("fixture phase transition with open database")
	}
	h.t.Logf("preparation phase elapsed=%s context_error=%v", time.Since(h.phase.started), h.ctx.Err())
	if err := h.phase.next(); err != nil {
		h.t.Fatal(err)
	}
	h.ctx = h.phase.ctx
}

func TestEmbeddedHistoryPhaseLifetime(t *testing.T) {
	t.Run("initialization deadline cancels live runtime", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			p := newEmbeddedHistoryPhase(t, 5*time.Minute)
			runtime, finish := p.initialization()
			<-runtime.Done()
			if err := finish(nil); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("initialization error=%v", err)
			}
			if err := p.next(); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expired initialization restarted: %v", err)
			}
		})
	})
	t.Run("successful initialization survives phase cancellation", func(t *testing.T) {
		p := newEmbeddedHistoryPhase(t, 5*time.Minute)
		runtime, finish := p.initialization()
		if err := finish(nil); err != nil {
			t.Fatal(err)
		}
		previous := p.ctx
		if err := p.next(); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(previous.Err(), context.Canceled) || runtime.Err() != nil || p.ctx.Err() != nil {
			t.Fatalf("old phase=%v runtime=%v new phase=%v", previous.Err(), runtime.Err(), p.ctx.Err())
		}
		deadline, ok := p.ctx.Deadline()
		if !ok || time.Until(deadline) <= 4*time.Minute || time.Until(deadline) > 5*time.Minute {
			t.Fatalf("new phase deadline=%v exists=%v", deadline, ok)
		}
	})
	t.Run("expired initialization stops runtime and cannot restart", func(t *testing.T) {
		p := newEmbeddedHistoryPhase(t, -time.Second)
		runtime, finish := p.initialization()
		if err := finish(nil); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("initialization error=%v", err)
		}
		if !errors.Is(runtime.Err(), context.Canceled) {
			t.Fatalf("runtime error=%v", runtime.Err())
		}
		if err := p.next(); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expired phase restarted: %v", err)
		}
	})
	t.Run("initialization preserves failure", func(t *testing.T) {
		p := newEmbeddedHistoryPhase(t, 5*time.Minute)
		_, finish := p.initialization()
		failure := errors.New("initialization failed")
		if err := finish(failure); !errors.Is(err, failure) {
			t.Fatalf("initialization error=%v", err)
		}
		if err := p.next(); !errors.Is(err, failure) {
			t.Fatalf("failed initialization restarted: %v", err)
		}
	})
}
