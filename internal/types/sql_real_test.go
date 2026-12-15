package types_test

import (
	"math"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
)

func TestReplicatedSQLRealArgument(t *testing.T) {
	for _, v := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := types.EncodeSQLBatchItem(types.SQLCommand{SQL: "SELECT ?", Args: []any{v}}); err == nil {
			t.Fatalf("encoded non-finite SQL REAL %v", v)
		}
	}
	for _, real := range []float64{1, -42, 0, math.Copysign(0, -1), 1 << 53, 1.25, 1e21} {
		args := []any{real, int64(1)}
		cmds := []types.SQLCommand{
			{RequestID: "single", SQL: "SELECT typeof(?), typeof(?)", Args: args},
			{RequestID: "multi", Statements: []types.SQLStatement{{SQL: "SELECT typeof(?), typeof(?)", Args: args}}},
		}
		wire, err := types.EncodeSQLBatch(cmds)
		if err != nil {
			t.Fatal(err)
		}
		got, ok, err := types.DecodeSQLBatch(wire)
		if err != nil || !ok || len(got) != 2 || len(got[1].Statements) != 1 {
			t.Fatalf("decode: ok=%v err=%v", ok, err)
		}
		for i, decoded := range [][]any{got[0].Args, got[1].Statements[0].Args} {
			bound, err := materializer.NormalizeSQLArgs(decoded)
			if err != nil || len(bound) != 2 {
				t.Fatalf("normalize: %v", err)
			}
			v, ok := bound[0].(float64)
			if !ok || math.Float64bits(v) != math.Float64bits(real) || bound[1] != int64(1) {
				t.Fatalf("command %d: expected REAL %v and INTEGER 1, got %T(%v), %T(%v)", i, real, bound[0], bound[0], bound[1], bound[1])
			}
			before, err := types.SQLFingerprint(cmds[i])
			if err != nil {
				t.Fatal(err)
			}
			if after, err := types.SQLFingerprint(got[i]); err != nil || after != before {
				t.Fatalf("command %d: fingerprint changed on replay: %v", i, err)
			}
		}
	}
}
