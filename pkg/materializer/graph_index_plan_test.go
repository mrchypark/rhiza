package materializer

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
	"github.com/mrchypark/rhiza/internal/types"
)

func TestManagedGraphIndexResumePartialDDL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sqlite.db")
	indexes := []types.GraphNodePropertyIndex{{Label: "Item", Property: "id"}, {Label: "Item", Property: "code"}}
	withOpen := func(run func(*Materializer)) {
		t.Helper()
		m, err := OpenManagedSQLKVGraphWithAppendOnlyOriginals(path, 1, 1024)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
		}()
		run(m)
	}
	// Persist the state between the first and second DDL, before any replay.
	withOpen(func(m *Materializer) {
		if err := m.bindManagedGraphIndexes(indexes, true); err != nil {
			t.Fatal(err)
		}
		if err := ensureGraphNodePropertyIndexes(m.graph, indexes[:1]); err != nil {
			t.Fatal(err)
		}
	})
	withOpen(func(m *Materializer) {
		if err := m.ConfigureLocalGraphNodePropertyIndexes(indexes[:1]); err == nil {
			t.Fatal("accepted the physical subset instead of the bound declaration at tip zero")
		}
	})
	withOpen(func(m *Materializer) {
		if err := m.ConfigureLocalGraphNodePropertyIndexes(indexes); err != nil {
			t.Fatal(err)
		}
		ctx := t.Context()
		for i := range 256 {
			value := graphOriginalValue(t, types.GraphCommand{RequestID: fmt.Sprint(i), Cypher: fmt.Sprintf("CREATE (:Item {id: %d, code: %d})", i, 255-i)})
			if err := m.Apply(ctx, uint64(i+1), value); err != nil {
				t.Fatal(err)
			}
		}
		// A scan exceeds this budget. Both indexes must find the same node.
		options := graphQueryOptions()
		options.MaxWork = 128
		if err := m.graph.db.View(func(tx *latticedb.Tx) error {
			var node uint64
			for i, index := range indexes {
				starts, err := managedGraphStarts(ctx, tx, index.Label, index.Property, []int64{42, 213}[i], options)
				if err != nil {
					return fmt.Errorf("lookup by %s: %w", index.Property, err)
				}
				if len(starts) != 1 || i > 0 && starts[0] != node {
					return fmt.Errorf("unexpected starts by %s: %v", index.Property, starts)
				}
				node = starts[0]
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestManagedGraphIndexPlanAndRestore(t *testing.T) {
	ctx := t.Context()
	indexes := []types.GraphNodePropertyIndex{{Label: "Item", Property: "id"}, {Label: "Item", Property: "name"}}
	open := func(path string, policy []types.GraphNodePropertyIndex) *Materializer {
		t.Helper()
		m, err := OpenManagedSQLKVGraphWithAppendOnlyOriginals(path, 1, 1024)
		if err != nil {
			t.Fatal(err)
		}
		if err := m.ConfigureLocalGraphNodePropertyIndexes(policy); err != nil {
			t.Fatal(errors.Join(err, m.Close()))
		}
		return m
	}
	check := func(m *Materializer, indexed bool) GraphHistory {
		t.Helper()
		history, err := m.ManagedGraphHistory(ctx)
		if err != nil || history.LastGraphSlot != 256 {
			t.Fatalf("history=%+v err=%v", history, err)
		}
		options := graphQueryOptions()
		options.MaxWork = 128
		err = m.graph.db.View(func(tx *latticedb.Tx) error {
			starts, err := managedGraphStarts(ctx, tx, "Item", "id", int64(42), options)
			if err == nil && len(starts) != 2 {
				return fmt.Errorf("got %d starts, want both matches", len(starts))
			}
			return err
		})
		if indexed && err != nil || !indexed && !errors.Is(err, ErrGraphResourceLimit) {
			t.Fatalf("indexed=%t err=%v", indexed, err)
		}
		return history
	}
	path := filepath.Join(t.TempDir(), "sqlite.db")
	source := open(path, indexes)
	control := open(filepath.Join(t.TempDir(), "sqlite.db"), nil)
	defer control.Close()
	for i := range 256 {
		id := i
		if i == 255 {
			id = 42
		}
		value := graphOriginalValue(t, types.GraphCommand{RequestID: fmt.Sprint(i), Cypher: fmt.Sprintf("CREATE (:Item {id: %d})", id)})
		for _, m := range []*Materializer{source, control} {
			if err := m.Apply(ctx, uint64(i+1), value); err != nil {
				t.Fatal(err)
			}
		}
	}
	history := check(source, true)
	if check(control, false) != history {
		t.Fatal("index DDL changed authenticated history")
	}
	if err := control.ConfigureLocalGraphNodePropertyIndexes(indexes); err == nil {
		t.Fatal("enabled indexes after unindexed replay")
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := open(path, indexes)
	defer reopened.Close()
	for _, changed := range [][]types.GraphNodePropertyIndex{nil, indexes[:1], {indexes[1], indexes[0]}, {indexes[0], indexes[0], indexes[1]}} {
		if err := reopened.ConfigureLocalGraphNodePropertyIndexes(changed); err == nil {
			t.Fatalf("accepted changed policy %v", changed)
		}
	}
	if check(reopened, true) != history {
		t.Fatal("reopen changed history")
	}
	files, _, cleanup, err := reopened.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if err := control.RestoreCheckpoint(ctx, files); err == nil {
		t.Fatal("accepted indexed checkpoint without policy")
	}
	check(control, false)
	restored := open(filepath.Join(t.TempDir(), "sqlite.db"), indexes)
	defer restored.Close()
	if err := restored.RestoreCheckpoint(ctx, files); err != nil {
		t.Fatal(err)
	}
	if check(restored, true) != history {
		t.Fatal("restore changed history")
	}
}

func TestGraphIndexedDuplicateLookupAfterReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "graph.db")
	options := graphQueryOptions()
	// Keep the budget below a full label scan, with room for both matches.
	options.MaxWork = 128
	queries := []string{
		"MATCH (n:BenchmarkNode {id: 42}) RETURN n.id",
		"MATCH (n:BenchmarkNode) WHERE n.id = 42 RETURN n.id",
	}
	checkQueries := func(m *Materializer, phase string) {
		t.Helper()
		tx, err := m.graph.db.BeginRead()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		for _, query := range queries {
			result, err := tx.QueryContext(ctx, query, nil, options)
			if phase == "unindexed" {
				if !errors.Is(err, latticedb.ErrResourceLimit) {
					t.Fatalf("unindexed %s: expected work limit, got %v", query, err)
				}
				continue
			}
			if err != nil {
				t.Fatalf("%s %s: %v", phase, query, err)
			}
			rows, err := collectLatticeRows(result)
			if err != nil || len(rows.Rows) != 2 || rows.Rows[0][0] != int64(42) || rows.Rows[1][0] != int64(42) {
				t.Fatalf("%s %s: rows=%v err=%v", phase, query, rows.Rows, err)
			}
		}
	}
	check := func(phase string) {
		t.Helper()
		m, err := Open(path, 1)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
		}()
		if phase == "initial" {
			if err := m.graph.db.Update(func(tx *latticedb.Tx) error {
				for i := range 256 {
					id := int64(i)
					if i == 255 {
						id = 42
					}
					if _, err := tx.CreateNode(latticedb.CreateNodeOptions{
						Labels:     []string{"BenchmarkNode"},
						Properties: map[string]latticedb.Value{"id": id},
					}); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			checkQueries(m, "unindexed")
			if err := m.ConfigureLocalGraphNodePropertyIndexes([]types.GraphNodePropertyIndex{{Label: "BenchmarkNode", Property: "id"}}); err != nil {
				t.Fatal(err)
			}
		}
		// On reopen rely only on the persisted index, not reconciliation.
		checkQueries(m, phase)
	}
	check("initial")
	check("reopen")
}
