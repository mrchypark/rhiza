package materializer

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
)

func TestExperimentalBatchCountAndSQLBudget(t *testing.T) {
	var count ExperimentalBatchBudget
	for range 64 {
		if err := count.Add("SELECT 1", nil); err != nil {
			t.Fatal(err)
		}
	}
	if count.Add("SELECT 1", nil) == nil {
		t.Fatal("accepted 65 statements")
	}
	var sql ExperimentalBatchBudget
	for range 2 {
		if err := sql.Add(strings.Repeat("x", 128<<10), nil); err != nil {
			t.Fatal(err)
		}
	}
	if sql.Add("x", nil) == nil {
		t.Fatal("exceeded 256 KiB of SQL")
	}
	if new(ExperimentalBatchBudget).Add("SELECT 1", make([]any, 1000)) == nil {
		t.Fatal("accepted 1,000 arguments in one statement")
	}
	if ExperimentalBatchWireBytes != 17<<20 {
		t.Fatal("unexpected batch wire limit")
	}
}

func TestExperimentalBatchDistinctTypedValues(t *testing.T) {
	text := strings.Repeat("a", 1<<20)
	blob := []byte(text)
	var b ExperimentalBatchBudget
	if err := b.Add("SELECT ?, ?", []any{text, blob}); err != nil {
		t.Fatal(err)
	}
	// A mutable caller buffer must not be retained as the distinct-value key.
	blob[0] = 'x'
	if err := b.Add("SELECT ?, ?, ?", []any{strings.Clone(text), []byte(text), int64(3)}); err != nil {
		t.Fatalf("equal payloads charged twice: %v", err)
	}
	if b.Add("SELECT ?", []any{"a"}) == nil {
		t.Fatal("string and blob with equal bytes were charged as one")
	}
	var tagged ExperimentalBatchBudget
	raw := []byte(text[:1<<19])
	wire := map[string]any{"$rhiza_blob": base64.StdEncoding.EncodeToString(raw)}
	if err := tagged.Add("SELECT ?, ?, ?, ?", []any{wire, raw, text, string(raw)}); err != nil {
		t.Fatalf("tagged bytes not deduplicated with raw blob: %v", err)
	}
	if tagged.Add("SELECT ?", []any{[]byte("b")}) == nil {
		t.Fatal("accepted more than 2 MiB of distinct values")
	}
}

func TestExperimentalBatchExpandedBudget(t *testing.T) {
	value := strings.Repeat("a", 1<<20)
	var b ExperimentalBatchBudget
	for range 16 {
		if err := b.Add("SELECT ?", []any{value}); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Add("SELECT ?, ?, ?", []any{nil, true, float64(1)}); err != nil {
		t.Fatal(err)
	}
	if b.Add("SELECT ?", []any{json.Number("1")}) == nil {
		t.Fatal("number spelling exceeded 16 MiB expanded budget")
	}
	for _, v := range []any{value + "x", []byte(value + "x"), json.Number(value + "1"),
		map[string]any{"$rhiza_blob": value + "AAAA"}, map[string]any{"$rhiza_blob": "invalid!"}} {
		if new(ExperimentalBatchBudget).Add("SELECT ?", []any{v}) == nil {
			t.Fatalf("accepted oversized or malformed %T", v)
		}
	}
}

func TestExperimentalBatchActualArgumentBoundary(t *testing.T) {
	m := managedMaterializer(t)
	var queries []ExperimentalBatchQuery
	for left := 16_384; left > 0; {
		n := min(999, left)
		args := make([]any, n)
		for i := range args {
			args[i] = int64(1)
		}
		queries = append(queries, ExperimentalBatchQuery{
			SQL: "SELECT 1 WHERE 1 IN (" + strings.Repeat("?,", n-1) + "?)", Args: args,
		})
		left -= n
	}
	got, _, err := m.ExperimentalQueryBatchAt(t.Context(), queries)
	if err != nil || len(got) != len(queries) {
		t.Fatalf("16,384 arguments: results=%d err=%v", len(got), err)
	}
	for i, result := range got {
		if len(result.Rows) != 1 || result.Rows[0][0] != int64(1) {
			t.Fatalf("statement %d: unexpected rows", i)
		}
	}
	queries = append(queries, ExperimentalBatchQuery{SQL: "SELECT ?", Args: []any{int64(1)}})
	if got, _, err := m.ExperimentalQueryBatchAt(t.Context(), queries); err == nil || got != nil {
		t.Fatal("accepted 16,385 arguments or returned partial results")
	}
}
