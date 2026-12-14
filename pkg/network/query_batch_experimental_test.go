package network

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestExperimentalBatchInFlightDurabilityFailureReturnsNoResults(t *testing.T) {
	core := mustCore(t, "n1", []quepaxa.Member{{ID: "n1"}}, nil, nil)
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = material.Close() })
	if _, _, err := core.Propose(context.Background(), policySQL(t, "CREATE TABLE durable_batch(v INTEGER)")); err != nil {
		t.Fatal(err)
	}
	server := NewServer(core, material, "cluster", true, nil)
	t.Cleanup(server.Close)
	entered, resume := make(chan struct{}), make(chan struct{})
	server.SetDurabilityBarrier(func(ctx context.Context, slot quepaxa.Slot) error {
		if slot == 0 {
			return errors.New("unexpected zero slot")
		}
		close(entered)
		select {
		case <-resume:
			return errors.New("durability changed")
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	server.SetGenerationCheck(func(context.Context, quepaxa.Slot) error { return nil })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	type outcome struct {
		result ExperimentalQueryBatchResponse
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		r, e := server.ExperimentalQueryBatch(ctx, []ExperimentalBatchQuery{{SQL: "SELECT COUNT(*) FROM durable_batch"}, {SQL: "SELECT 1"}})
		done <- outcome{r, e}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(resume)
	select {
	case got := <-done:
		if !errors.Is(got.err, ErrDurabilityUnavailable) || len(got.result.Results) != 0 || got.result.AppliedSlot != 0 {
			t.Fatalf("result=%+v err=%v", got.result, got.err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
