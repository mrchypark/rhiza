//go:build rhiza_local_testhooks

package network

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/safeapply"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestQUICLearnedGraphOrderedGroup(t *testing.T) {
	p := newForegroundAPIPeers(t, t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	commands := []types.GraphCommand{
		{RequestID: "a", Cypher: "CREATE (:Item {id: 'a'})"},
		{RequestID: "b", Cypher: "CREATE (:Item {id: 'b'})"},
	}
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	var groups atomic.Int32
	restore := localtesthooks.Set(func(event string) {
		if event == "materializer:graph:ordered-group" {
			groups.Add(1)
		}
	})
	defer restore()
	// Core.Propose sends Learned but never applies to the local materializer.
	slot, _, err := p.cores["n1"].Propose(ctx, value)
	if err != nil {
		t.Fatal(err)
	}
	if groups.Load() == 0 || p.materials["n1"].Tip() != 0 {
		t.Fatal("expected an ordered group on a remote learner")
	}
	for _, id := range []quepaxa.NodeID{"n2", "n3"} {
		m := p.materials[id]
		if m.Tip() != uint64(slot) {
			continue
		}
		for _, command := range commands {
			receipt, found, err := m.GraphMutationReceipt(ctx, command.RequestID)
			if err != nil || !found || !receipt.Applied || receipt.Status != types.MutationCommitted || receipt.Slot != uint64(slot) {
				t.Fatalf("remote receipt: %+v, found=%v err=%v", receipt, found, err)
			}
		}
		result, err := m.GraphQuery(ctx, "MATCH (n:Item) RETURN n.id", nil)
		if err != nil || len(result.Rows) != 2 {
			t.Fatalf("remote graph without schema setup: rows=%v err=%v", result.Rows, err)
		}
		return
	}
	t.Fatal("no learner applied the certified batch")
}

func TestQUICApplyCancellationIsSynchronous(t *testing.T) {
	p := newForegroundAPIPeers(t, t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tr := p.transports[0]
	conn, err := tr.connection(ctx, "n2")
	if err != nil {
		t.Fatal(err)
	}
	defer tr.release("n2", conn)
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.CancelRead(0)
	apply := safeapply.QUICStream(stream)
	if !safeapply.IsTrusted(apply) || apply.Done() != stream.Context().Done() || apply.Err() != nil {
		t.Fatal("stream cancellation was detached")
	}
	value, err := types.EncodeGraphBatch([]types.GraphCommand{
		{RequestID: "first", Cypher: "CREATE (:Item {id: 'first'})"},
		{RequestID: "last", Cypher: "CREATE (:Item {id: 'last'})"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	restore := localtesthooks.Set(func(event string) {
		if event == "materializer:graph:ordered-callback" && calls.Add(1) == 2 {
			stream.CancelWrite(1)
		}
	})
	defer restore()
	m := p.materials["n1"]
	if err := m.Apply(apply, 1, value); !errors.Is(err, context.Canceled) {
		t.Fatalf("apply error=%v, want cancellation", err)
	}
	if !errors.Is(apply.Err(), context.Canceled) || apply.Err() != stream.Context().Err() {
		t.Fatalf("cancellation was not synchronous: %v", apply.Err())
	}
	if m.Tip() != 0 {
		t.Fatal("canceled group advanced the materialized tip")
	}
	for _, id := range []string{"first", "last"} {
		if _, found, err := m.GraphMutationReceipt(ctx, id); err != nil || found {
			t.Fatalf("receipt after cancellation: found=%v err=%v", found, err)
		}
	}
}
