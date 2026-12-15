package partition

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/mrchypark/rhiza/pkg/network"
)

func sample(slot uint64) Snapshot {
	return Snapshot{"src", "a", "items", slot, []string{"partition_id", "key", "value"}, [][]any{{"a", "k", []byte("one")}}}
}
func reader(t *testing.T, s Source) *Learner {
	t.Helper()
	l, err := NewLearner("a", "items", s)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := l.Close(); err != nil {
			t.Error(err)
		}
	})
	return l
}

func TestReadProjection(t *testing.T) {
	ctx := t.Context()
	s := sample(1)
	var failure error
	calls := 0
	l := reader(t, func(context.Context) (Snapshot, error) { calls++; return s, failure })
	if _, _, err := l.Get(ctx, "k", "local"); err == nil {
		t.Fatal("premature read")
	}
	if _, _, err := l.Get(ctx, "k", ""); err == nil {
		t.Fatal("implicit consistency")
	}
	v, ok, err := l.Get(ctx, "k", "linearizable")
	if err != nil || !ok || string(v) != "one" {
		t.Fatal(v, ok, err)
	}
	v[0] = 'x'
	s.Rows[0][2].([]byte)[0] = 'y'
	q := network.QueryRequest{SQL: "SELECT value FROM items WHERE key=?", Args: []any{"k"}, Consistency: "local"}
	for range 2 {
		got, err := l.Query(ctx, q)
		if err != nil || got.AppliedSlot != 1 || len(got.Rows) != 1 || string(got.Rows[0][0].([]byte)) != "one" {
			t.Fatal(got, err)
		}
		got.Rows[0][0].([]byte)[0] = 'z'
	}
	if calls != 1 {
		t.Fatal(calls)
	}
	failure = errors.New("no quorum")
	q.Consistency = "linearizable"
	if _, err := l.Query(ctx, q); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if _, _, err := l.Get(ctx, "k", "linearizable"); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if calls != 3 {
		t.Fatal(calls)
	}
	failure = nil
	s = sample(2)
	s.Rows = nil
	got, err := l.Query(ctx, q)
	if err != nil || len(got.Rows) != 0 || got.AppliedSlot != 2 {
		t.Fatal(got, err)
	}
	if _, ok, err := l.Get(ctx, "k", "local"); err != nil || ok {
		t.Fatal(ok, err)
	}
}

func TestRejectForeignView(t *testing.T) {
	s := sample(2)
	l := reader(t, func(context.Context) (Snapshot, error) { return s, nil })
	if err := l.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*Snapshot){
		func(x *Snapshot) { x.Partition = "b" },
		func(x *Snapshot) { x.Rows[0][0] = "b" },
		func(x *Snapshot) { x.Table = "other" },
		func(x *Snapshot) { x.SourceID = "other" },
		func(x *Snapshot) { x.Slot = 1 },
		func(x *Snapshot) { x.Slot = 2; x.Rows = nil },
		func(x *Snapshot) { x.Columns[0] = "other" },
	} {
		s = sample(3)
		change(&s)
		if err := l.Sync(t.Context()); err == nil {
			t.Fatal("accepted foreign projection")
		}
		if got, ok, err := l.Get(t.Context(), "k", "local"); err != nil || !ok || string(got) != "one" {
			t.Fatal(got, ok, err)
		}
	}
}

func TestReadScope(t *testing.T) {
	l := reader(t, func(context.Context) (Snapshot, error) { return sample(2), nil })
	if err := l.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{"PRAGMA user_version", "ATTACH ':memory:' AS x", "DROP TABLE items", "SELECT * FROM sqlite_schema", "SELECT * FROM other", "SELECT load_extension('x')", "SELECT randomblob(99)", "SELECT * FROM items; DELETE FROM items", "CREATE TEMP TABLE bad(n)", "SELECT * FROM pragma_table_info('items')"} {
		if _, err := l.Query(t.Context(), network.QueryRequest{SQL: q, Consistency: "local"}); err == nil {
			t.Errorf("allowed %s", q)
		}
	}
	q := network.QueryRequest{SQL: "SELECT count(*) FROM items", Consistency: "local"}
	if res, err := l.Query(t.Context(), q); err != nil || res.Rows[0][0] != int64(1) {
		t.Fatal(res, err)
	}
}

func TestProjectionResultBudget(t *testing.T) {
	s := sample(1)
	s.Rows[0][2] = []byte(strings.Repeat("x", 1<<20))
	l := reader(t, func(context.Context) (Snapshot, error) { return s, nil })
	if err := l.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, column := range []string{"value", "CAST(value AS TEXT)"} {
		// Eight 1 MiB cells plus row overhead exceed the total budget,
		// even though each cell is well below SQLite's individual limit.
		q := "SELECT " + strings.Repeat(column+",", 7) + column + " FROM items"
		got, err := l.Query(t.Context(), network.QueryRequest{SQL: q, Consistency: "local"})
		if err == nil || err.Error() != "partition result too large" || got.Rows != nil {
			t.Fatalf("%s: rows=%d err=%v", column, len(got.Rows), err)
		}
	}
	got, err := l.Query(t.Context(), network.QueryRequest{SQL: "SELECT length(value) FROM items", Consistency: "local"})
	if err != nil || got.Rows[0][0] != int64(1<<20) {
		t.Fatal(got, err)
	}
}

func TestConcurrentRefresh(t *testing.T) {
	entered := make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := true
	l := reader(t, func(ctx context.Context) (Snapshot, error) {
		if first {
			first = false
			return sample(1), nil
		}
		close(entered)
		<-ctx.Done()
		return Snapshot{}, ctx.Err()
	})
	if err := l.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- l.Sync(ctx) }()
	<-entered
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Go(func() {
			_, err := l.Query(ctx, network.QueryRequest{SQL: fmt.Sprintf("SELECT %d FROM items", i), Consistency: "local"})
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, _, err := l.Get(t.Context(), "k", "local"); err == nil {
		t.Fatal("served after close")
	}
}
