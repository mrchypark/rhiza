package quepaxa

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Pause the owner at context.WithCancel, before it samples any tip. A joining
// reader calls Done when it starts waiting for the shared response.
type readRoundGate struct {
	context.Context
	entered chan struct{}
	resume  chan struct{}
	once    sync.Once
}

func (g *readRoundGate) Done() <-chan struct{} {
	g.once.Do(func() {
		close(g.entered)
		if g.resume != nil {
			select {
			case <-g.resume:
			case <-g.Context.Done():
			}
		}
	})
	return g.Context.Done()
}

type readRoundPeer struct {
	Transport
	calls            atomic.Int32
	started, release chan struct{}
}

func (p *readRoundPeer) ReadTip(ctx context.Context, to NodeID) (Slot, error) {
	if to != "n2" {
		return 0, ErrQuorumUnavailable
	}
	call := p.calls.Add(1)
	if call == 1 {
		close(p.started)
		select {
		case <-p.release:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return Slot(call), nil
}

func TestReadIndexSharesOnlyBeforeFirstObservation(t *testing.T) {
	for _, mode := range []string{"late", "cancel-owner", "cancel-waiter", "exclude"} {
		t.Run(mode, func(t *testing.T) {
			cores, transport := newTestCluster(t)
			c := cores["n1"]
			peer := &readRoundPeer{Transport: transport, started: make(chan struct{}), release: make(chan struct{})}
			c.transport = peer
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			read := func(g *readRoundGate) <-chan readIndexResult {
				result := make(chan readIndexResult, 1)
				go func() {
					tip, id, err := c.ReadIndex(g)
					result <- readIndexResult{tip, id, err}
				}()
				select {
				case <-g.entered:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				return result
			}
			ownerCtx, cancelOwner := context.WithCancel(ctx)
			defer cancelOwner()
			waiterCtx, cancelWaiter := context.WithCancel(ctx)
			defer cancelWaiter()
			gate := &readRoundGate{Context: ownerCtx, entered: make(chan struct{}), resume: make(chan struct{})}
			owner := read(gate)
			waiter := read(&readRoundGate{Context: waiterCtx, entered: make(chan struct{})})
			if mode == "exclude" {
				if _, _, err := c.ReadIndexExcluding(ctx, "n2"); !errors.Is(err, ErrQuorumUnavailable) {
					t.Fatalf("excluded voter supplied quorum: %v", err)
				}
			}
			close(gate.resume)
			select {
			case <-peer.started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			switch mode {
			case "cancel-owner":
				cancelOwner()
				// A canceled RPC can report its failure before the owner's
				// select sees cancellation. Neither failure belongs to waiter.
				if first, second := <-owner, <-waiter; (!errors.Is(first.err, context.Canceled) && !errors.Is(first.err, ErrQuorumUnavailable)) || second.err != nil || second.tip != 2 {
					t.Fatalf("owner=%+v waiter=%+v", first, second)
				}
				return
			case "cancel-waiter":
				cancelWaiter()
				if result := <-waiter; !errors.Is(result.err, context.Canceled) {
					t.Fatalf("waiter=%+v", result)
				}
			case "late":
				if tip, id, err := c.ReadIndex(ctx); err != nil || id != "n2" || tip != 2 {
					t.Fatalf("late reader did not start fresh round: %d %s %v", tip, id, err)
				}
			}
			close(peer.release)
			if result := <-owner; result.err != nil || result.tip != 1 || result.id != "n2" {
				t.Fatalf("owner=%+v", result)
			}
			if mode != "cancel-waiter" {
				if result := <-waiter; result.err != nil || result.tip != 1 || result.id != "n2" {
					t.Fatalf("waiter=%+v", result)
				}
			}
			want := int32(1)
			if mode == "late" {
				want++
			}
			if got := peer.calls.Load(); got != want {
				t.Fatalf("n2 calls=%d, want %d", got, want)
			}
		})
	}
}

func TestReadIndexWaiterRechecksVoterBeforeSharingSuccess(t *testing.T) {
	cores, _ := newTestCluster(t)
	c := cores["n1"]
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	gate := &readRoundGate{Context: ctx, entered: make(chan struct{})}
	configID := c.ConfigID()
	if c.readRounds.enter() != nil {
		t.Fatal("unexpected existing round")
	}
	result := make(chan error, 1)
	go func() {
		_, _, err := c.ReadIndex(gate)
		result <- err
	}()
	select {
	case <-gate.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	b := c.readRounds.seal()
	b.configID, b.tip, b.source, b.ok = configID, 99, "n2", true
	c.mu.Lock()
	c.observer = true
	c.mu.Unlock()
	close(b.done)
	c.readRounds.finish()
	if err := <-result; !errors.Is(err, ErrQuorumUnavailable) {
		t.Fatalf("observer accepted an old voter round: %v", err)
	}
}
