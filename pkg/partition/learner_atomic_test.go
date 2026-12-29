package partition

import (
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza/pkg/network"
)

func assertAtomicView(t *testing.T, l *Learner, slot uint64) {
	t.Helper()
	got, err := l.Query(t.Context(), network.QueryRequest{SQL: "SELECT key FROM items", Consistency: "local"})
	if err != nil || got.AppliedSlot != slot || len(got.Rows) != 1 || got.Rows[0][0] != "k" {
		t.Fatalf("wanted readable slot %d: %+v, %v", slot, got, err)
	}
}

type indexSwapContext struct {
	context.Context
	swap func()
}

func (c *indexSwapContext) Err() error {
	if swap := c.swap; swap != nil {
		c.swap = nil
		swap()
	}
	return c.Context.Err()
}

func TestSyncClosesActualIndexedView(t *testing.T) {
	for _, table := range []string{"items", "native_kv"} {
		t.Run(table, func(t *testing.T) {
			s := sample(1)
			if table == "native_kv" {
				s.SourceID, s.Table = "native-kv-v1:src", table
				s.Columns = append(s.Columns, "expires_at_unix_ms")
				s.Rows[0] = append(s.Rows[0], int64(0))
			}
			ctx := &indexSwapContext{Context: t.Context()}
			var swap func()
			l, err := NewLearner("a", table, func(context.Context) (Snapshot, error) {
				// The next cancellation check falls between loading the old
				// view and capturing the index configuration.
				ctx.swap = swap
				return s, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			if err := l.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			s.Slot++
			var indexed *view
			var release func() error
			swap = func() {
				if err := l.SetIndexes(IndexSpec{Name: "idx", Columns: []string{"key"}}); err != nil {
					t.Fatal(err)
				}
				indexed = l.current.Load()
				stmt, _, err := indexed.db.Prepare("SELECT key FROM " + table)
				if err != nil {
					t.Fatal(err)
				}
				release = stmt.Close
			}
			err = l.Sync(ctx)
			if release == nil {
				t.Fatal("index swap did not run")
			}
			if closeErr := release(); closeErr != nil {
				t.Fatal(closeErr)
			}
			if l.current.Load() != indexed || err == nil {
				_ = indexed.db.Close()
				t.Fatalf("refresh bypassed busy indexed view: %v", err)
			}
			swap = nil
			if err := l.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSetIndexesFailurePreservesView(t *testing.T) {
	s := sample(1)
	s.Rows = append(s.Rows, s.Rows[0])
	l := reader(t, func(context.Context) (Snapshot, error) { return s, nil })
	if err := l.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := l.SetIndexes(IndexSpec{Name: "uniq", Columns: []string{"key"}, Unique: true}); err == nil {
		t.Error("accepted unique index on duplicate keys")
	}
	for _, slot := range []uint64{1, 2} {
		s.Slot = slot
		if err := l.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		got, err := l.Query(t.Context(), network.QueryRequest{SQL: "SELECT key FROM items", Consistency: "local"})
		if err != nil || got.AppliedSlot != slot || len(got.Rows) != 2 {
			t.Fatalf("wanted readable slot %d: %+v, %v", slot, got, err)
		}
	}
}

func TestSetIndexesBusyClosePreservesView(t *testing.T) {
	l := reader(t, func(context.Context) (Snapshot, error) { return sample(1), nil })
	if err := l.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	old := l.current.Load()
	stmt, _, err := old.db.Prepare("SELECT key FROM items")
	if err != nil {
		t.Fatal(err)
	}
	err = l.SetIndexes(IndexSpec{Name: "idx", Columns: []string{"key"}})
	if closeErr := stmt.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err == nil || l.current.Load() != old || l.indexes.Load() != nil {
		t.Fatalf("busy close changed view or indexes: %v", err)
	}
	assertAtomicView(t, l, 1)
}

func TestAtomicViewRejectsFailedBuildAndBusyClose(t *testing.T) {
	s := sample(1)
	l := reader(t, func(context.Context) (Snapshot, error) { return s, nil })
	if err := l.SetIndexes(IndexSpec{Name: "uniq", Columns: []string{"key"}, Unique: true}); err != nil {
		t.Fatal(err)
	}
	if err := l.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	old := l.current.Load()
	if old.db == nil {
		t.Fatal("published before SQLite was ready")
	}
	s = sample(2)
	s.Rows = append(s.Rows, s.Rows[0])
	if err := l.Sync(t.Context()); err == nil || old != l.current.Load() {
		t.Fatalf("unique index build failure changed view: %v", err)
	}
	assertAtomicView(t, l, 1)
	s = sample(3)
	stmt, _, err := old.db.Prepare("SELECT key FROM items")
	if err != nil {
		t.Fatal(err)
	}
	err = l.Sync(t.Context())
	if closeErr := stmt.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err == nil || old != l.current.Load() {
		t.Fatalf("busy SQLite close changed view: %v", err)
	}
	assertAtomicView(t, l, 1)
	if err := l.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertAtomicView(t, l, 3)
}

func TestAtomicViewCanceledWhileReaderHoldsGate(t *testing.T) {
	f := initialGuardFixture()
	l := f.learner(t)
	if err := l.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	old := l.current.Load()
	f.slot++
	prepared := make(chan struct{})
	release := make(chan struct{})
	get := l.guard.get
	l.guard.get = func(ctx context.Context, path string, out any) error {
		if f.calls == 2 {
			close(prepared)
			<-release
		}
		return get(ctx, path, out)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- l.Sync(ctx) }()
	select {
	case <-prepared:
	case err := <-result:
		t.Fatalf("refresh ended before selection check: %v", err)
	}
	q := network.QueryRequest{SQL: "SELECT key FROM items", Consistency: "local"}
	got, readErr := l.Query(t.Context(), q)
	l.sqlGate <- struct{}{}
	close(release)
	cancel()
	err := <-result
	<-l.sqlGate
	if readErr != nil || got.AppliedSlot != old.Slot {
		t.Fatalf("local reader during refresh: %+v, %v", got, readErr)
	}
	if !errors.Is(err, context.Canceled) || old != l.current.Load() {
		t.Fatalf("canceled refresh did not preserve old view: %v", err)
	}
	got, err = l.Query(t.Context(), q)
	if err != nil || got.AppliedSlot != old.Slot {
		t.Fatalf("local reader after cancellation: %+v, %v", got, err)
	}
}
