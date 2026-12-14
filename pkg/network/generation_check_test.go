package network

import (
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestGenerationGuardChecksPublishedSnapshotBeforeReturning(t *testing.T) {
	ctx := context.Background()
	s := &Server{}
	var through quepaxa.Slot
	s.SetDurabilityBarrier(func(_ context.Context, slot quepaxa.Slot) error {
		through = slot
		return nil
	})
	if got, err := finishRead(ctx, s, "linearizable", 3, "unguarded", nil); err != nil || got != "unguarded" || through != 0 {
		t.Fatalf("ordinary read gained a durability barrier: %q %v %d", got, err, through)
	}
	sealed := errors.New("generation sealed")
	s.SetGenerationCheck(func(_ context.Context, covered quepaxa.Slot) error {
		if through != 3 || covered != 3 {
			t.Fatalf("checked generation before confirming snapshot: %d", through)
		}
		return sealed
	})
	if got, err := finishRead(ctx, s, "local", 3, "local", nil); err != nil || got != "local" || through != 0 {
		t.Fatalf("local read was gated: %q %v %d", got, err, through)
	}
	if got, err := finishRead(ctx, s, "linearizable", 3, "private", nil); !errors.Is(err, sealed) || got != "" {
		t.Fatalf("sealed read returned data: %q %v", got, err)
	}
	through = 0
	if err := s.waitReceiptDurable(ctx, types.MutationReceipt{Slot: 3}, "retry"); !errors.Is(err, sealed) || !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("cached receipt bypassed generation check: %v", err)
	}
	s.SetDurabilityBarrier(func(context.Context, quepaxa.Slot) error { return errors.New("not published") })
	s.SetGenerationCheck(func(context.Context, quepaxa.Slot) error { return nil })
	if got, err := finishRead(ctx, s, "linearizable", 4, "unpublished", nil); !errors.Is(err, ErrDurabilityUnavailable) || got != "" {
		t.Fatalf("active generation exposed unpublished data: %q %v", got, err)
	}
}

func TestGenerationGuardAsyncResponses(t *testing.T) {
	ctx := t.Context()
	core := mustCore(t, "n1", []quepaxa.Member{{ID: "n1"}}, nil, nil)
	m, err := materializer.OpenManagedSQLKVGraphWithOriginals(t.TempDir()+"/state.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	s, err := NewServerForPolicy(core, m, "cluster", true, nil, sqlpolicy.ManagedGraphRequestMaterializationPolicy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	// Async waits for the local decision only. Do not model a publisher here.
	s.SetDurabilityBarrier(func(_ context.Context, slot quepaxa.Slot) error {
		return core.EnsureDurable(slot)
	})
	sealed := errors.New("sealed")
	s.SetGenerationCheck(func(context.Context, quepaxa.Slot) error { return sealed })
	sql := ExecuteRequest{RequestID: "sql", SQL: "CREATE TABLE guarded(id INTEGER)"}
	kv := KVMutationRequest{RequestID: "kv", Key: "key", Value: []byte("value")}
	graph := types.GraphCommand{RequestID: "graph", Cypher: "CREATE (:Guarded {n: 1})"}
	for _, tc := range []struct {
		kind    string
		write   func() error
		resolve func() (bool, error)
		read    func() error
	}{
		{"sql", func() error { _, err := s.Execute(ctx, sql); return err }, func() (bool, error) {
			r, err := s.ResolveExecute(ctx, sql)
			return r.Durability == ResolveExecuteDurabilityConfirmed, err
		}, func() error {
			_, err := s.Query(ctx, QueryRequest{SQL: "SELECT * FROM guarded", Consistency: "linearizable"})
			return err
		}},
		{"kv", func() error { _, err := s.KVPut(ctx, kv); return err }, func() (bool, error) {
			r, err := s.ResolveKV(ctx, "put", kv)
			return r.Durability == ResolveKVDurabilityConfirmed, err
		}, func() error {
			_, err := s.KVGet(ctx, KVGetRequest{Key: kv.Key, Consistency: "linearizable"})
			return err
		}},
		{"graph", func() error { _, err := s.GraphExecute(ctx, graph); return err }, func() (bool, error) {
			r, err := s.ResolveGraph(ctx, graph)
			return r.Durability == ResolveKVDurabilityConfirmed, err
		}, func() error {
			_, err := s.GraphQuery(ctx, GraphQueryRequest{Cypher: "MATCH (n:Guarded) RETURN n.n", Consistency: "linearizable"})
			return err
		}},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			if confirmed, err := tc.resolve(); !errors.Is(err, sealed) || confirmed {
				t.Fatalf("absent resolution: confirmed=%v err=%v", confirmed, err)
			}
			before := core.Tip()
			for attempt := 1; attempt <= 2; attempt++ {
				if err := tc.write(); !errors.Is(err, sealed) || !errors.Is(err, ErrCommitUnknown) {
					t.Fatalf("write %d: %v", attempt, err)
				}
			}
			if confirmed, err := tc.resolve(); !errors.Is(err, sealed) || !errors.Is(err, ErrCommitUnknown) || confirmed {
				t.Fatalf("retained resolution: confirmed=%v err=%v", confirmed, err)
			}
			status, err := s.RequestStatus(ctx, RequestStatusRequest{Kind: tc.kind, RequestID: tc.kind})
			if !errors.Is(err, sealed) || status.Receipt != nil || core.Tip() != before+1 {
				t.Fatalf("status=%+v err=%v tip=%d before=%d", status, err, core.Tip(), before)
			}
			if err := tc.read(); !errors.Is(err, sealed) {
				t.Fatalf("linearizable read: %v", err)
			}
		})
	}
}
