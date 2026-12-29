package partition

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/mrchypark/rhiza/internal/partitionread"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/materializer"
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
	}, "source", p, "items", nil)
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
		}, "source", "A", "items", nil)
		if got, err := source(t.Context()); err == nil || got.Rows != nil {
			t.Fatalf("accepted invalid snapshot: %+v", got)
		}
	}
}

func TestManagedSourceLimits(t *testing.T) {
	for _, bad := range [][2]int{{0, 1}, {1, 0}, {1_000_001, 1}, {1, 64<<20 + 1}} {
		if _, err := ManagedSourceWithLimits(nil, "A", "items", bad[0], bad[1]); err == nil || err.Error() != "invalid partition source limits" {
			t.Fatalf("limits %v: %v", bad, err)
		}
	}
	ctx := t.Context()
	m, err := materializer.Open(filepath.Join(t.TempDir(), "source.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	for i, sql := range []string{
		"CREATE TABLE items (partition_id TEXT, val INTEGER)",
		"INSERT INTO items WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<10001) SELECT 'A', n FROM seq",
		"INSERT INTO items VALUES ('B', 0)",
	} {
		raw, err := types.EncodeSQLBatch([]types.SQLCommand{{SQL: sql}})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, uint64(i+1), raw); err != nil {
			t.Fatal(err)
		}
	}
	calls := 0
	query := func(ctx context.Context, req managedsql.QueryRequest) (managedsql.QueryResponse, error) {
		calls++
		if req.Consistency != "linearizable" {
			t.Fatal("missing strong read")
		}
		if _, ok := partitionread.ForQuery(ctx, req.SQL, []any{"B"}); ok {
			t.Fatal("limits crossed partition")
		}
		if _, ok := partitionread.ForQuery(ctx, "SELECT 1", req.Args); ok {
			t.Fatal("limits crossed query")
		}
		r, slot, err := m.QueryResultAt(ctx, req.SQL, req.Args)
		return managedsql.QueryResponse{Columns: r.Columns, Rows: r.Rows, AppliedSlot: slot}, err
	}
	for _, limits := range []*partitionread.Limits{nil, {Rows: 9999, Bytes: 64 << 20}, {Rows: 10001, Bytes: 1024}} {
		s, err := querySource(query, "id", "A", "items", limits)(ctx)
		if err == nil || s.Rows != nil {
			t.Fatalf("limits %v: rows=%d err=%v", limits, len(s.Rows), err)
		}
	}
	calls = 0
	s, err := querySource(query, "id", "A", "items", &partitionread.Limits{Rows: 10001, Bytes: 4 << 20})(ctx)
	if err != nil || calls != 1 || s.Slot != 3 || len(s.Rows) != 10001 || s.Rows[10000][1] != int64(10001) {
		t.Fatalf("calls=%d slot=%d rows=%d err=%v", calls, s.Slot, len(s.Rows), err)
	}
}
