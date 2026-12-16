package quepaxa

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Signal when a nested read first consults the cancellation channel.
type readRoundGate struct {
	context.Context
	entered chan struct{}
	once    sync.Once
}

func (g *readRoundGate) Done() <-chan struct{} {
	g.once.Do(func() {
		close(g.entered)
	})
	return g.Context.Done()
}

type readRoundPeer struct {
	Transport
	calls            atomic.Int32
	started, release chan struct{}
}

type reentrantReadContext struct {
	context.Context
	once sync.Once
	read func()
}

func (ctx *reentrantReadContext) Done() <-chan struct{} {
	ctx.once.Do(ctx.read)
	return ctx.Context.Done()
}

func TestReadIndexContextCanReenterBeforeRPCs(t *testing.T) {
	cores, transport := newTestCluster(t)
	c := cores["n1"]
	peer := &readRoundPeer{Transport: transport, started: make(chan struct{}), release: make(chan struct{})}
	close(peer.release)
	c.transport = peer
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var inner readIndexResult
	outer := &reentrantReadContext{Context: ctx, read: func() {
		inner.tip, inner.id, inner.err = c.ReadIndex(ctx)
	}}
	tip, id, err := c.ReadIndex(outer)
	if inner.err != nil || inner.tip != 1 || inner.id != "n2" || err != nil || tip != 2 || id != "n2" {
		t.Fatalf("nested read=%+v outer tip=%d id=%s err=%v", inner, tip, id, err)
	}
}

func waitReadRoundJoin(t *testing.T, ctx context.Context, c *Core) {
	t.Helper()
	for {
		c.readRounds.mu.Lock()
		joined := c.readRounds.pending != nil
		c.readRounds.mu.Unlock()
		if joined {
			return
		}
		if ctx.Err() != nil {
			t.Fatal("no reader joined the open round")
		}
		runtime.Gosched()
	}
}

func TestReadIndexSharedContextNestedReadCannotWaitForOwner(t *testing.T) {
	cores, transport := newTestCluster(t)
	c := cores["n1"]
	peer := &readRoundPeer{Transport: transport, started: make(chan struct{}), release: make(chan struct{})}
	close(peer.release)
	c.transport = peer
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	nested := &readRoundGate{Context: ctx, entered: make(chan struct{})}
	var inner readIndexResult
	shared := &reentrantReadContext{Context: ctx, read: func() {
		inner.tip, inner.id, inner.err = c.ReadIndex(nested)
	}}
	configID, members, changed, _, _ := c.readIndexState()
	if b, _ := c.readRounds.enter(shared); b != nil {
		t.Fatal("unexpected existing round")
	}
	waiter := make(chan readIndexResult, 1)
	go func() {
		tip, id, err := c.ReadIndex(shared)
		waiter <- readIndexResult{tip, id, err}
	}()
	select {
	case <-nested.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	waitReadRoundJoin(t, ctx, c)
	tip, id, _, _, err := c.collectReadIndexRound(shared, peer, configID, members, "", changed, true, true)
	result := <-waiter
	if inner.err != nil || inner.tip != 1 || err != nil || tip != 2 || id != "n2" || result.err != nil || result.tip != tip || result.id != id {
		t.Fatalf("nested=%+v owner=%d/%s/%v waiter=%+v", inner, tip, id, err, result)
	}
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

func TestReadIndexBoundedAdmission(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		fixed, prior, joined, cancel bool
		arrivals, wantYields         int
	}{
		{name: "idle", fixed: true},
		{name: "stalled prior", fixed: true, prior: true, wantYields: 1},
		{name: "no progress", fixed: true, joined: true, arrivals: 2, wantYields: 3},
		{name: "continuous", fixed: true, prior: true, arrivals: 10, wantYields: 4},
		{name: "cancel", fixed: true, prior: true, arrivals: 10, cancel: true, wantYields: 1},
		{name: "other roster", prior: true, arrivals: 10, wantYields: 1},
		{name: "other roster no prior", joined: true, arrivals: 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r readIndexRounds
			if tc.prior {
				r.enter(t.Context())
				r.seal(tc.fixed)
				defer r.finish() // Prior RPC remains stalled until after the test.
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			r.enter(ctx)
			defer r.finish()
			var shared *readIndexBatch
			join := func() {
				b, _ := r.enter(t.Context())
				if b == nil || shared != nil && shared != b {
					t.Fatal("admission split before seal")
				}
				shared = b
			}
			if tc.joined {
				join()
			}
			yields := 0
			got := r.sealWithYield(tc.fixed, func() {
				yields++
				if yields <= tc.arrivals {
					join()
				}
				if tc.cancel {
					cancel()
				}
			})
			if got != shared || yields != tc.wantYields {
				t.Fatalf("shared=%v yields=%d want %d", got == shared, yields, tc.wantYields)
			}
			if late, _ := r.enter(t.Context()); late != nil {
				t.Fatal("late reader reused sealed observations")
			}
			r.seal(tc.fixed)
			r.finish()
		})
	}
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
			ownerCtx, cancelOwner := context.WithCancel(ctx)
			defer cancelOwner()
			waiterCtx, cancelWaiter := context.WithCancel(ctx)
			defer cancelWaiter()
			// Admit the owner explicitly so the waiter deterministically joins
			// before seal, without running a context callback in that window.
			configID, members, changed, _, _ := c.readIndexState()
			if b, _ := c.readRounds.enter(ownerCtx); b != nil {
				t.Fatal("unexpected existing round")
			}
			waiter := make(chan readIndexResult, 1)
			go func() {
				tip, id, err := c.ReadIndex(waiterCtx)
				waiter <- readIndexResult{tip, id, err}
			}()
			waitReadRoundJoin(t, ctx, c)
			if mode == "exclude" {
				if _, _, err := c.ReadIndexExcluding(ctx, "n2"); !errors.Is(err, ErrQuorumUnavailable) {
					t.Fatalf("excluded voter supplied quorum: %v", err)
				}
			}
			owner := make(chan readIndexResult, 1)
			go func() {
				tip, id, _, _, err := c.collectReadIndexRound(ownerCtx, peer, configID, members, "", changed, true, true)
				owner <- readIndexResult{tip, id, err}
			}()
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
	configID := c.ConfigID()
	if b, _ := c.readRounds.enter(ctx); b != nil {
		t.Fatal("unexpected existing round")
	}
	result := make(chan error, 1)
	go func() {
		_, _, err := c.ReadIndex(ctx)
		result <- err
	}()
	waitReadRoundJoin(t, ctx, c)
	b := c.readRounds.seal(false)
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
