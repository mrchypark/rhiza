package partition

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/mrchypark/rhiza/pkg/managedsql"
)

func TestManagedSourceRejectsUnsafeSelectors(t *testing.T) {
	for _, table := range []string{"", "_rhiza_meta", "SQLite_Schema", "native_KV", "main.items", "x;delete", "x\" --", "a\n"} {
		if _, err := ManagedSource(nil, "A", table); err == nil || err.Error() != "invalid partition source table" {
			t.Fatalf("unsafe table %q: %v", table, err)
		}
	}
	for _, p := range []string{"", "A\x00", "\xff"} {
		if _, err := ManagedSource(nil, p, "items"); err == nil || err.Error() != "invalid partition id" {
			t.Fatalf("invalid partition %q: %v", p, err)
		}
	}
}

func TestQuerySourceSingleStrongSnapshot(t *testing.T) {
	const p = "A' OR 1=1 --"
	result := managedsql.QueryResponse{
		Columns: []string{"key", "partition_id", "value"},
		Rows:    [][]any{{"item", p, []byte{0, 255}}}, AppliedSlot: 7, ConsensusTip: 10,
	}
	var calls int
	var queryErr error
	source := querySource(func(_ context.Context, req managedsql.QueryRequest) (managedsql.QueryResponse, error) {
		calls++
		if req.Consistency != "linearizable" || req.SQL != "SELECT * FROM \"items\" WHERE partition_id COLLATE BINARY = ? ORDER BY rowid" ||
			!reflect.DeepEqual(req.Args, []any{p}) {
			t.Fatalf("unexpected query: %+v", req)
		}
		return result, queryErr
	}, "source", p, "items")
	got, err := source(t.Context())
	if err != nil || calls != 1 || got.Slot != 7 || got.SourceID != "source" || got.Partition != p ||
		got.Table != "items" || !reflect.DeepEqual(got.Rows, result.Rows) || !reflect.DeepEqual(got.Columns, result.Columns) {
		t.Fatalf("snapshot=%+v err=%v calls=%d", got, err, calls)
	}
	queryErr = errors.New("query refused")
	if got, err := source(t.Context()); !errors.Is(err, queryErr) || got.Rows != nil || calls != 2 {
		t.Fatalf("source returned cached or partial data: %+v err=%v", got, err)
	}
}

func TestQuerySourceRejectsAmbiguousAndMixedRows(t *testing.T) {
	for _, result := range []managedsql.QueryResponse{
		{Columns: []string{"key"}},
		{Columns: []string{"PARTITION_ID"}},
		{Columns: []string{"partition_id", "partition_id"}},
		{Columns: []string{"partition_id", "PARTITION_ID"}},
		{Columns: []string{"partition_id"}, Rows: [][]any{{"A"}, {"a"}}},
		{Columns: []string{"partition_id"}, Rows: [][]any{{[]byte("A")}}},
		{Columns: []string{"partition_id"}, Rows: [][]any{{}}},
	} {
		if _, err := copyView(Snapshot{Partition: "A", Columns: result.Columns, Rows: result.Rows}); err == nil {
			t.Fatal("learner accepted invalid projection")
		}
		source := querySource(func(context.Context, managedsql.QueryRequest) (managedsql.QueryResponse, error) {
			return result, nil
		}, "source", "A", "items")
		if got, err := source(t.Context()); err == nil || got.Rows != nil {
			t.Fatalf("accepted invalid snapshot: %+v", got)
		}
	}
}
