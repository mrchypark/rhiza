package materializer

import (
	"errors"
	"path/filepath"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
	"github.com/mrchypark/rhiza/internal/types"
)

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
