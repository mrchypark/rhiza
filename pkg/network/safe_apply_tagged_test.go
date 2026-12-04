//go:build rhiza_local_testhooks

package network

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestProposalWorkContextUsesOrderedGraphAndStops(t *testing.T) {
	s, err := NewServerForPolicy(nil, nil, "cluster", false, nil, sqlpolicy.MaterializationPolicy(7))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	m, err := materializer.Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	var groups atomic.Int32
	restore := localtesthooks.Set(func(event string) {
		if event == "materializer:graph:ordered-group" {
			groups.Add(1)
		}
	})
	defer restore()
	ctx, cancel := s.proposalWorkContext(&proposalCall{})
	defer cancel()
	value, err := types.EncodeGraphBatch([]types.GraphCommand{{RequestID: "a", Cypher: `CREATE (:Item {id: 'a'})`}, {RequestID: "b", Cypher: `CREATE (:Item {id: 'b'})`}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1, value); err != nil {
		t.Fatal(err)
	}
	if groups.Load() != 1 {
		t.Fatalf("ordered groups=%d, want 1", groups.Load())
	}
	s.Close()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("server close did not cancel proposal")
	}
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatalf("shutdown error=%v", ctx.Err())
	}
}

func TestGraphBatcherSubmitThroughOrderedApply(t *testing.T) {
	core := mustCore(t, "n1", []quepaxa.Member{{ID: "n1"}}, nil, nil)
	m, err := materializer.Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(core, m, "cluster", true, nil)
	t.Cleanup(func() { s.Close(); _ = m.Close() })
	firstReceived, secondEnqueued, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var unblock sync.Once
	t.Cleanup(func() { unblock.Do(func() { close(release) }) })
	var enqueued, groups atomic.Int32
	restore := localtesthooks.Set(func(event string) {
		switch event {
		case "network:mutation-batcher:enqueued":
			if enqueued.Add(1) == 2 {
				close(secondEnqueued)
			}
		case "network:mutation-batcher:first-received":
			close(firstReceived)
			<-release
		case "materializer:graph:ordered-group":
			groups.Add(1)
		}
	})
	defer restore()
	type result struct {
		slot quepaxa.Slot
		err  error
	}
	results := make(chan result, 2)
	submit := func(id string) {
		slot, err := s.graphBatcher.submit(context.Background(), types.GraphCommand{RequestID: id, Cypher: `CREATE (:Item {id: $id})`, Args: map[string]any{"id": id}})
		results <- result{slot, err}
	}
	go submit("a")
	select {
	case <-firstReceived:
	case <-time.After(5 * time.Second):
		t.Fatal("first item not received")
	}
	go submit("b")
	select {
	case <-secondEnqueued:
	case <-time.After(5 * time.Second):
		t.Fatal("second item not queued")
	}
	unblock.Do(func() { close(release) })
	var slot quepaxa.Slot
	for i := 0; i < 2; i++ {
		select {
		case got := <-results:
			if got.err != nil {
				t.Fatal(got.err)
			}
			if i == 0 {
				slot = got.slot
			} else if got.slot != slot {
				t.Fatalf("slots differ: %d and %d", slot, got.slot)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("submit did not finish")
		}
	}
	if groups.Load() != 1 {
		t.Fatalf("ordered groups=%d want 1", groups.Load())
	}
	for _, id := range []string{"a", "b"} {
		_, found, err := m.GraphMutationReceipt(context.Background(), id)
		if err != nil || !found {
			t.Fatalf("receipt %s found=%v err=%v", id, found, err)
		}
	}
}

func TestProposalWorkContextPreservesDeadline(t *testing.T) {
	s, err := NewServerForPolicy(nil, nil, "cluster", false, nil, sqlpolicy.MaterializationPolicy(7))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	ctx, cancel := s.proposalWorkContext(&proposalCall{hasDeadline: true, deadline: time.Now().Add(-time.Second)})
	defer cancel()
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("deadline error=%v", ctx.Err())
	}
}

func TestProposalOrderedCancellationDuringTransaction(t *testing.T) {
	for _, mode := range []string{"deadline", "shutdown"} {
		t.Run(mode, func(t *testing.T) {
			s, err := NewServerForPolicy(nil, nil, "cluster", false, nil, sqlpolicy.MaterializationPolicy(7))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(s.Close)
			path := filepath.Join(t.TempDir(), "db")
			m, err := materializer.Open(path, 1, 1024)
			if err != nil {
				t.Fatal(err)
			}
			call := &proposalCall{}
			if mode == "deadline" {
				call.hasDeadline, call.deadline = true, time.Now().Add(200*time.Millisecond)
			}
			ctx, cancel := s.proposalWorkContext(call)
			defer cancel()
			entered := make(chan struct{})
			var once atomic.Bool
			restore := localtesthooks.Set(func(event string) {
				if event == "materializer:graph:ordered-callback" && once.CompareAndSwap(false, true) {
					close(entered)
					<-ctx.Done()
				}
			})
			defer restore()
			value, err := types.EncodeGraphBatch([]types.GraphCommand{{RequestID: "a", Cypher: `CREATE (:Item {id: 'a'})`}, {RequestID: "b", Cypher: `CREATE (:Item {id: 'b'})`}})
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- m.Apply(ctx, 1, value) }()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("ordered callback not reached")
			}
			if mode == "shutdown" {
				s.Close()
			}
			var applyErr error
			select {
			case applyErr = <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("apply did not stop")
			}
			want := error(context.Canceled)
			if mode == "deadline" {
				want = context.DeadlineExceeded
			}
			if !errors.Is(applyErr, want) {
				t.Fatalf("apply error=%v want=%v", applyErr, want)
			}
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
			m, err = materializer.Open(path, 1, 1024)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			for _, id := range []string{"a", "b"} {
				_, found, err := m.GraphMutationReceipt(context.Background(), id)
				if err != nil || found {
					t.Fatalf("receipt %s found=%v err=%v after canceled transaction", id, found, err)
				}
			}
		})
	}
}
