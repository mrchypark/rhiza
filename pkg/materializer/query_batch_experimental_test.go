package materializer

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestExperimentalQueryBatchReadOnlyAndAllOrError(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	ctx := context.Background()
	result, slot, err := m.ExperimentalQueryBatchAt(ctx, []ExperimentalBatchQuery{{SQL: "SELECT ? AS v", Args: []any{int64(9007199254740993)}}, {SQL: "WITH x(v) AS (SELECT 2) SELECT v FROM x"}})
	if err != nil || slot != 0 || len(result) != 2 || result[0].Rows[0][0] != int64(9007199254740993) || result[1].Rows[0][0] != int64(2) {
		t.Fatalf("result=%+v slot=%d err=%v", result, slot, err)
	}
	for _, sql := range []string{"SELECT 1e999", "CREATE TEMP TABLE x(v)", "PRAGMA user_version=1", "COMMIT", "ATTACH DATABASE ':memory:' AS other", "DELETE FROM sqlite_schema", "SELECT 1; COMMIT"} {
		got, _, err := m.ExperimentalQueryBatchAt(ctx, []ExperimentalBatchQuery{{SQL: "SELECT 1"}, {SQL: sql}})
		if err == nil || got != nil {
			t.Errorf("%q: got=%v err=%v", sql, got, err)
		}
	}
	result, _, err = m.ExperimentalQueryBatchAt(ctx, []ExperimentalBatchQuery{{SQL: "SELECT 3"}})
	if err != nil || len(result) != 1 {
		t.Fatalf("reader not restored: %v", err)
	}
}

func TestExperimentalBatchLockContentionCancellation(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	for _, graph := range []bool{false, true} {
		if graph {
			m.graph.mu.Lock()
		} else {
			m.mu.Lock()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		start := time.Now()
		result, _, err := m.ExperimentalQueryBatchAt(ctx, []ExperimentalBatchQuery{{SQL: "SELECT 1"}})
		cancel()
		if graph {
			m.graph.mu.Unlock()
		} else {
			m.mu.Unlock()
		}
		if result != nil || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
			t.Fatalf("graph=%v result=%v err=%v elapsed=%v", graph, result, err, time.Since(start))
		}
		if _, _, err := m.ExperimentalQueryBatchAt(context.Background(), []ExperimentalBatchQuery{{SQL: "SELECT 1"}}); err != nil {
			t.Fatalf("leaked lock after cancellation: %v", err)
		}
	}
}

func TestExperimentalBatchInputBoundsBeforeNormalization(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	for _, args := range [][]any{make([]any, MaxSQLArgs+1), {strings.Repeat("a", MaxCellBytes+1)}, {map[string]any{"$rhiza_blob": strings.Repeat("A", MaxCellBytes+1)}}} {
		if result, _, err := m.ExperimentalQueryBatchAt(context.Background(), []ExperimentalBatchQuery{{SQL: "SELECT 1", Args: args}}); err == nil || result != nil {
			t.Fatalf("oversized arguments accepted: %v", err)
		}
	}
	large := strings.Repeat("x", MaxCellBytes)
	args := make([]any, MaxResultBytes/MaxCellBytes+1)
	for i := range args {
		args[i] = large
	}
	if _, _, err := m.ExperimentalQueryBatchAt(context.Background(), []ExperimentalBatchQuery{{SQL: "SELECT 1", Args: args}}); err == nil {
		t.Fatal("aggregate argument bytes accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := m.ExperimentalQueryBatchAt(ctx, []ExperimentalBatchQuery{{SQL: "SELECT 1"}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled input accepted: %v", err)
	}
}

func TestExperimentalBatchManagedCancellationReleasesApplyLock(t *testing.T) {
	m := managedMaterializer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	result, _, err := m.ExperimentalQueryBatchAt(ctx, []ExperimentalBatchQuery{{SQL: "SELECT 1"}, {SQL: "WITH RECURSIVE x(v) AS (VALUES(0) UNION ALL SELECT v+1 FROM x WHERE v<1000000000) SELECT sum(v) FROM x"}})
	if result != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("result=%v err=%v", result, err)
	}
	if !m.mu.TryLock() {
		t.Fatal("managed apply lock remained held after cancellation")
	}
	m.mu.Unlock()
	if _, _, err := m.ExperimentalQueryBatchAt(context.Background(), []ExperimentalBatchQuery{{SQL: "SELECT 1"}}); err != nil {
		t.Fatalf("reader unavailable after cancellation: %v", err)
	}
}

func TestExperimentalQueryBatchLimitsAndCancellation(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	if _, _, err := m.ExperimentalQueryBatchAt(context.Background(), make([]ExperimentalBatchQuery, ExperimentalQueryBatchLimit+1)); err == nil {
		t.Fatal("count accepted")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	got, _, err := m.ExperimentalQueryBatchAt(ctx, []ExperimentalBatchQuery{{SQL: "SELECT 1"}, {SQL: "WITH RECURSIVE x(v) AS (VALUES(0) UNION ALL SELECT v+1 FROM x WHERE v<1000000000) SELECT sum(v) FROM x"}})
	if got != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got=%v err=%v", got, err)
	}
}
