package materializer

import (
	"math"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
)

func TestQueryJSONFitsTypes(t *testing.T) {
	type customString string
	for _, tc := range []struct {
		cell any
		fits bool
	}{
		{nil, true}, {true, true}, {int64(math.MinInt64), true},
		{math.SmallestNonzeroFloat64, true}, {math.MaxFloat64, true},
		{[]byte(nil), true}, {[]byte{255}, true},
		{strings.Repeat("\xff\x00<&>\u2028\u2029\"\\", 128), true},
		{math.NaN(), false}, {math.Inf(1), false}, {math.Inf(-1), false},
		{customString("abc"), false}, {make(chan int), false},
	} {
		result := types.SQLStatementResult{Columns: []string{"<&\xff"}, Rows: [][]any{{tc.cell}}}
		used := sqlResultWorkingBytes(types.SQLCommandResult{Statements: []types.SQLStatementResult{result}})
		budget := queryResultBudget(MaxReturningRows)
		budget.bytes = MaxResultBytes - used
		if got := queryJSONFits(result, budget); got != tc.fits {
			t.Fatalf("%T fits=%v want %v", tc.cell, got, tc.fits)
		}
		if n, err := encodedJSONSize(result); tc.fits && (err != nil || n > 6*used) {
			t.Fatalf("%T encoded=%d bound=%d err=%v", tc.cell, n, 6*used, err)
		}
	}
}

func TestQueryJSONFitsBoundary(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	const query = "SELECT ?1 AS v UNION ALL SELECT ?1 UNION ALL SELECT ?2"
	const fixed = maxSQLStatementCharge + maxSQLColumnCharge + 1 + 3*(maxSQLRowCharge+maxSQLCellCharge)
	const tail = MaxResultBytes/6 - fixed - 2*MaxCellBytes
	full := strings.Repeat("<", MaxCellBytes)
	for _, extra := range []int{0, 1} {
		args := []any{full, full[:tail+extra]}
		rows, err := m.Query(t.Context(), query, args...)
		if err != nil {
			t.Fatal(err)
		}
		budget := queryResultBudget(MaxReturningRows)
		result, err := collectRowsWithBudget(rows, &budget, nil)
		rows.Close()
		if err != nil {
			t.Fatal(err)
		}
		used := MaxResultBytes - budget.bytes
		if used != MaxResultBytes/6+extra || queryJSONFits(result, budget) != (extra == 0) {
			t.Fatalf("extra=%d charged=%d", extra, used)
		}
		if n, err := encodedJSONSize(result); err != nil || n > 6*used || n > MaxResultBytes {
			t.Fatalf("encoded=%d bound=%d err=%v", n, 6*used, err)
		}
		if _, _, err := m.QueryResultAt(t.Context(), query, args); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := m.QueryResultAt(t.Context(), query, []any{full, full}); err == nil || !strings.Contains(err.Error(), "encoded bytes") {
		t.Fatalf("expected encoded size error, got %v", err)
	}
}
