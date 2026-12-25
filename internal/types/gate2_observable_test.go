package types

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
)

func TestEncodeSQLBatchItemWithFingerprintDifferential(t *testing.T) {
	zeroNeg := math.Copysign(0, -1)
	colZero := 0
	colOne := 1
	rowsZero := int64(0)
	rowsMax := int64(math.MaxInt64)
	retMin := int64(math.MinInt64)

	boundaryCases := []SQLCommand{
		{},
		{SQL: "SELECT 1"},
		{RequestID: "req-neg-zero", SQL: "SELECT ?", Args: []any{zeroNeg, float64(0), 1.0, 1e-12, 1e20}},
		{RequestID: "req-int-bounds", SQL: "SELECT ?, ?", Args: []any{int64(math.MinInt64), int64(math.MaxInt64)}},
		{RequestID: "req-unicode", SQL: "INSERT INTO t VALUES (?)", Args: []any{"한글-🚀-\x00-quote'\"\\"}},
		{RequestID: string(bytes.Repeat([]byte{'a'}, 300)), SQL: "UPDATE t SET v = ?", Args: []any{[]byte{}}, WantRows: true, RequireOne: true},
		{
			RequestID: "req-nested",
			SQL:       "INSERT INTO t VALUES (?)",
			Args: []any{
				map[string]any{
					"blob": map[string]any{"$rhiza_blob": base64.StdEncoding.EncodeToString([]byte{0, 1, 255})},
					"arr":  []any{nil, true, false, int64(7), 2.5, "s"},
				},
			},
		},
		{
			RequestID: "req-multi-stmt-bounds",
			Statements: []SQLStatement{
				{SQL: "INSERT INTO p VALUES (?) RETURNING id", Args: []any{"p1"}, WantRows: true, ExpectedReturnedRows: &retMin},
				{
					SQL:                  "INSERT INTO c VALUES (?, ?)",
					Args:                 []any{nil, []byte{9, 8, 7}},
					ExpectedRowsAffected: &rowsMax,
					OutputRefs: []SQLStatementOutputRef{
						{ArgIndex: 0, StatementIndex: 0, ColumnName: "id", ColumnIndex: &colZero},
						{ArgIndex: 1, StatementIndex: 0, ColumnName: "other", ColumnIndex: &colOne},
					},
				},
				{SQL: "DELETE FROM p WHERE id = 0", ExpectedRowsAffected: &rowsZero},
			},
		},
		{
			RequestID:  "req-mig-empty",
			Statements: []SQLStatement{{SQL: "CREATE TABLE m(id INTEGER PRIMARY KEY)"}},
			Migration:  &SQLMigration{Version: 0, Name: "", Checksum: ""},
		},
	}

	assertMatch := func(t *testing.T, name string, cmd SQLCommand) {
		t.Helper()
		wantEncoded, err1 := EncodeSQLBatchItem(cmd)
		wantFP, err2 := SQLFingerprint(cmd)
		gotEncoded, gotFP, gotErr := EncodeSQLBatchItemWithFingerprint(cmd)
		if err1 != nil || err2 != nil {
			if gotErr == nil {
				t.Fatalf("%s: expected error (encode=%v fp=%v), got nil", name, err1, err2)
			}
			return
		}
		if gotErr != nil {
			t.Fatalf("%s: unexpected error: %v", name, gotErr)
		}
		if !bytes.Equal(gotEncoded, wantEncoded) {
			t.Fatalf("%s: encoded mismatch:\n got=%x\nwant=%x", name, gotEncoded, wantEncoded)
		}
		if gotFP != wantFP {
			t.Fatalf("%s: fingerprint mismatch: got=%x want=%x", name, gotFP, wantFP)
		}
	}

	for i, cmd := range boundaryCases {
		assertMatch(t, fmt.Sprintf("boundary-%d", i), cmd)
	}

	rng := rand.New(rand.NewPCG(20261225, 42))
	randArg := func() any {
		switch rng.IntN(9) {
		case 0:
			return nil
		case 1:
			return rng.IntN(2) == 1
		case 2:
			return int64(rng.Uint64())
		case 3:
			if rng.IntN(4) == 0 {
				return math.Copysign(0, -1)
			}
			return float64(rng.IntN(10000)) / 13.0
		case 4:
			return fmt.Sprintf("str-%d-%x", rng.IntN(1000), rng.Uint32())
		case 5:
			b := make([]byte, rng.IntN(32))
			for j := range b {
				b[j] = byte(rng.IntN(256))
			}
			return b
		case 6:
			b := make([]byte, rng.IntN(16))
			for j := range b {
				b[j] = byte(rng.IntN(256))
			}
			return map[string]any{"$rhiza_blob": base64.StdEncoding.EncodeToString(b)}
		case 7:
			return []any{int64(rng.IntN(100)), "x", nil}
		default:
			return map[string]any{"a": int64(rng.IntN(50)), "b": []any{true, "nested"}}
		}
	}

	for i := range 250 {
		var cmd SQLCommand
		if rng.IntN(5) != 0 {
			cmd.RequestID = fmt.Sprintf("rand-%d-%s", i, string(bytes.Repeat([]byte{'r'}, rng.IntN(180))))
		}
		cmd.WantRows = rng.IntN(2) == 1
		cmd.RequireOne = rng.IntN(3) == 0
		if rng.IntN(2) == 0 {
			cmd.SQL = fmt.Sprintf("INSERT INTO t_%d VALUES (?, ?)", i)
			nArgs := rng.IntN(6)
			cmd.Args = make([]any, nArgs)
			for j := range cmd.Args {
				cmd.Args[j] = randArg()
			}
		} else {
			nStmts := 1 + rng.IntN(4)
			cmd.Statements = make([]SQLStatement, nStmts)
			for s := range cmd.Statements {
				st := SQLStatement{
					SQL:      fmt.Sprintf("UPDATE t_%d SET v = ?", s),
					WantRows: rng.IntN(2) == 1,
				}
				nArgs := rng.IntN(4)
				st.Args = make([]any, nArgs)
				for j := range st.Args {
					st.Args[j] = randArg()
				}
				if rng.IntN(3) == 0 {
					v := int64(rng.IntN(10))
					st.ExpectedRowsAffected = &v
				}
				if rng.IntN(3) == 0 {
					v := int64(rng.IntN(10))
					st.ExpectedReturnedRows = &v
				}
				if s > 0 && nArgs > 0 && rng.IntN(2) == 0 {
					ref := SQLStatementOutputRef{
						ArgIndex:       rng.IntN(nArgs),
						StatementIndex: rng.IntN(s),
						ColumnName:     "col",
					}
					if rng.IntN(2) == 0 {
						c := rng.IntN(3)
						ref.ColumnIndex = &c
					}
					st.OutputRefs = []SQLStatementOutputRef{ref}
				}
				cmd.Statements[s] = st
			}
		}
		if rng.IntN(7) == 0 {
			cmd.Migration = &SQLMigration{
				Version:  int64(i + 1),
				Name:     fmt.Sprintf("mig-%d", i),
				Checksum: fmt.Sprintf("chk-%x", rng.Uint64()),
			}
		}
		assertMatch(t, fmt.Sprintf("rand-%d", i), cmd)
	}
}
