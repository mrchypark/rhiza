//go:build rhiza_local_testhooks

package materializer

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/types"
)

func TestExperimentalBatchOneSnapshotAcrossApply(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := m.Apply(ctx, 1, policySQL(t, "CREATE TABLE batch_values(v INTEGER)")); err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 2, policySQL(t, "INSERT INTO batch_values VALUES (1)")); err != nil {
		t.Fatal(err)
	}
	entered, resume := make(chan struct{}), make(chan struct{})
	restore := localtesthooks.Set(func(name string) {
		if name == "materializer:experimental-batch:after-first" {
			close(entered)
			<-resume
		}
	})
	defer restore()
	type outcome struct {
		results []types.SQLStatementResult
		slot    uint64
		err     error
	}
	done := make(chan outcome, 1)
	go func() {
		r, s, e := m.ExperimentalQueryBatchAt(ctx, []ExperimentalBatchQuery{{SQL: "SELECT v FROM batch_values"}, {SQL: "SELECT v FROM batch_values"}})
		done <- outcome{r, s, e}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		close(resume)
		t.Fatal(ctx.Err())
	}
	err = m.Apply(ctx, 3, policySQL(t, "UPDATE batch_values SET v=2"))
	close(resume)
	got := <-done
	if err != nil {
		t.Fatal(err)
	}
	if got.err != nil || got.slot != 2 || len(got.results) != 2 || got.results[0].Rows[0][0] != int64(1) || got.results[1].Rows[0][0] != int64(1) {
		t.Fatalf("batch=%+v slot=%d error=%v", got.results, got.slot, got.err)
	}
}

func TestExperimentalManagedBatchCancellationUnblocksConcurrentWriter(t *testing.T) {
	m := managedMaterializer(t)
	parent, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	entered, resume := make(chan struct{}), make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(resume) })
	restore := localtesthooks.Set(func(event string) {
		if event == "materializer:experimental-batch:after-first" {
			close(entered)
			select {
			case <-resume:
			case <-parent.Done():
			}
		}
	})
	defer restore()
	type batchOutcome struct {
		results []types.SQLStatementResult
		err     error
	}
	done := make(chan batchOutcome, 1)
	go func() {
		r, _, err := m.ExperimentalQueryBatchAt(ctx, []ExperimentalBatchQuery{{SQL: "SELECT 1"}, {SQL: "SELECT 2"}})
		done <- batchOutcome{r, err}
	}()
	select {
	case <-entered:
	case <-parent.Done():
		t.Fatal(parent.Err())
	}
	if m.mu.TryLock() {
		m.mu.Unlock()
		t.Fatal("managed snapshot did not hold apply lock")
	}
	value, err := types.EncodeManagedKVCommand(types.KVCommand{RequestID: "concurrent-batch-writer", Operation: "put", Key: "k", Value: []byte("v")})
	if err != nil {
		t.Fatal(err)
	}
	started, written := make(chan struct{}), make(chan error, 1)
	go func() { close(started); written <- m.Apply(parent, 1, value) }()
	<-started
	// RWMutex bars new readers once a writer is queued. Observe that state
	// while the snapshot still holds its read lock, rather than relying on a
	// scheduling delay as evidence that Apply reached lock contention.
	for {
		if !m.mu.TryRLock() {
			break
		}
		m.mu.RUnlock()
		select {
		case err := <-written:
			t.Fatalf("writer completed while snapshot held: %v", err)
		case <-parent.Done():
			t.Fatal("writer did not reach lock:", parent.Err())
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	release.Do(func() { close(resume) })
	select {
	case got := <-done:
		if got.results != nil || !errors.Is(got.err, context.Canceled) {
			t.Fatalf("canceled batch results=%v err=%v", got.results, got.err)
		}
	case <-parent.Done():
		t.Fatal(parent.Err())
	}
	select {
	case err := <-written:
		if err != nil {
			t.Fatalf("writer after cancellation: %v", err)
		}
	case <-parent.Done():
		t.Fatal("writer remained blocked:", parent.Err())
	}
	got, found, err := m.KVGet(parent, "k", time.Now())
	if err != nil || !found || string(got) != "v" {
		t.Fatalf("writer result=%q found=%v error=%v", got, found, err)
	}
}
