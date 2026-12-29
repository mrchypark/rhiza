package materializer

import (
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
)

func TestQueryJSONBudget(t *testing.T) {
	for _, result := range []types.SQLStatementResult{
		{},
		{RowsAffected: math.MinInt64, LastInsertID: math.MinInt64, Columns: []string{"<&>", "\xff"}, Rows: [][]any{
			nil, {}, {nil, false, int64(math.MinInt64), math.SmallestNonzeroFloat64, -1.2345678901234567e-6},
			{[]byte(nil), []byte{}, []byte{1}, strings.Repeat("\x00", 1024), strings.Repeat("\xff", 512)},
		}},
		{Rows: [][]any{{strings.Repeat("a", 4096)}}},
	} {
		wire, err := json.Marshal(result)
		if err != nil {
			t.Fatal(err)
		}
		if !queryJSONFits(result, MaxResultBytes) {
			t.Fatal("expected fast path")
		}
		if err := checkQueryJSONBudget(result, len(wire)); err != nil {
			t.Fatal(err)
		}
		if err := checkQueryJSONBudget(result, len(wire)-1); err == nil {
			t.Fatal("accepted oversized JSON")
		}
	}
	for _, bad := range []any{math.NaN(), math.Inf(-1), make(chan int)} {
		if err := checkQueryJSONBudget(types.SQLStatementResult{Rows: [][]any{{bad}}}, MaxResultBytes); err == nil {
			t.Fatal("accepted non-JSON value")
		}
	}
}

func BenchmarkQueryJSONBudget(b *testing.B) {
	result := types.SQLStatementResult{Columns: []string{"key", "value"}, Rows: [][]any{{"key", make([]byte, MaxResultBytes/2)}}}
	b.Run("encode", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := encodedJSONSize(result); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("bounded", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := checkQueryJSONBudget(result, MaxResultBytes); err != nil {
				b.Fatal(err)
			}
		}
	})
}
