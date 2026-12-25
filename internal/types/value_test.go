package types

import (
	"bytes"
	"testing"
)

func TestExecutionPolicySQLCommandsDetached(t *testing.T) {
	value, err := EncodeSQLBatch([]SQLCommand{{RequestID: "id", SQL: "SELECT ?", Args: []any{[]byte{1, 2, 3}}}})
	if err != nil {
		t.Fatal(err)
	}
	commands, err := ValidateExecutionPolicyWithSQL(value)
	if err != nil || len(commands) != 1 {
		t.Fatalf("commands=%d err=%v", len(commands), err)
	}
	clear(value)
	if commands[0].RequestID != "id" || commands[0].SQL != "SELECT ?" || !bytes.Equal(commands[0].Args[0].([]byte), []byte{1, 2, 3}) {
		t.Fatal("decoded SQL retained input bytes")
	}
	if commands, err := ValidateExecutionPolicyWithSQL(EncodeReadBarrier([ReadBarrierNonceSize]byte{1})); err != nil || commands != nil {
		t.Fatalf("read barrier: commands=%v err=%v", commands, err)
	}
}

func TestTypedBatchDecodersRejectTrailingData(t *testing.T) {
	sql, err := EncodeSQLBatch([]SQLCommand{{RequestID: "sql", SQL: "SELECT 1"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := DecodeSQLBatch(append(sql, []byte(" true")...)); err == nil {
		t.Fatal("SQL batch trailing value was accepted")
	}
	graph, err := EncodeGraphBatch([]GraphCommand{{RequestID: "graph", Cypher: "RETURN 1"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := DecodeGraphBatch(append(graph, []byte(" {}")...)); err == nil {
		t.Fatal("graph batch trailing value was accepted")
	}
}

func TestSQLBatchPreservesBlobArguments(t *testing.T) {
	want := []byte{0, 1, 2, 255}
	encoded, err := EncodeSQLBatch([]SQLCommand{{
		RequestID: "blob",
		SQL:       "INSERT INTO blobs VALUES (?)",
		Args:      []any{want},
		Statements: []SQLStatement{{
			SQL:  "INSERT INTO blobs VALUES (?)",
			Args: []any{want},
		}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	commands, ok, err := DecodeSQLBatch(encoded)
	if err != nil || !ok {
		t.Fatalf("decode ok=%v err=%v", ok, err)
	}
	if got := commands[0].Args[0].([]byte); !bytes.Equal(got, want) {
		t.Fatalf("top-level blob=%v", got)
	}
	if got := commands[0].Statements[0].Args[0].([]byte); !bytes.Equal(got, want) {
		t.Fatalf("statement blob=%v", got)
	}
	if _, _, err := DecodeSQLBatch(append(append([]byte(nil), sqlBatchMagic...), []byte(`[{"request_id":"bad","sql":"SELECT ?","args":[{"$rhiza_blob":"!"}]}]`)...)); err == nil {
		t.Fatal("invalid blob argument was accepted")
	}
}

func TestSQLFingerprintIncludesStatementPreconditions(t *testing.T) {
	one, two := int64(1), int64(2)
	command := SQLCommand{RequestID: "same", Statements: []SQLStatement{{SQL: "UPDATE t SET value = 1", ExpectedRowsAffected: &one}}}
	first, err := SQLFingerprint(command)
	if err != nil {
		t.Fatal(err)
	}
	command.Statements[0].ExpectedRowsAffected = &two
	second, err := SQLFingerprint(command)
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("statement precondition did not change request fingerprint")
	}
}

func TestEncodeSQLBatchItemWithFingerprintEquivalence(t *testing.T) {
	rowsOne, retTwo := int64(1), int64(2)
	colIdx := 0
	longReqID := string(bytes.Repeat([]byte{'r'}, 200))
	cases := []struct {
		name string
		cmd  SQLCommand
	}{
		{
			name: "empty-request-id",
			cmd:  SQLCommand{SQL: "INSERT INTO t VALUES (1, 'a')"},
		},
		{
			name: "non-empty-request-id-with-params",
			cmd: SQLCommand{
				RequestID: "req-123",
				SQL:       "INSERT INTO t VALUES (?, ?, ?, ?, ?)",
				Args: []any{
					int64(42),
					3.14,
					float64(0),
					[]byte{0x00, 0xff, 0x10},
					map[string]any{"k": []any{true, nil, map[string]any{"$rhiza_blob": "AQID"}}},
				},
				WantRows:   true,
				RequireOne: true,
			},
		},
		{
			name: "long-request-id-multibyte-uvarint",
			cmd: SQLCommand{
				RequestID: longReqID,
				SQL:       "DELETE FROM t WHERE id = ?",
				Args:      []any{"abc"},
			},
		},
		{
			name: "statements-with-preconditions-and-output-refs",
			cmd: SQLCommand{
				RequestID: "tx-req",
				Statements: []SQLStatement{
					{
						SQL:                  "INSERT INTO parent(name) VALUES (?) RETURNING id",
						Args:                 []any{"alice"},
						WantRows:             true,
						ExpectedReturnedRows: &retTwo,
					},
					{
						SQL:                  "INSERT INTO child(parent_id, payload) VALUES (?, ?)",
						Args:                 []any{nil, []byte{1, 2, 3}},
						ExpectedRowsAffected: &rowsOne,
						OutputRefs: []SQLStatementOutputRef{
							{ArgIndex: 0, StatementIndex: 0, ColumnName: "id", ColumnIndex: &colIdx},
							{ArgIndex: 0, StatementIndex: 0, ColumnName: "fallback"},
						},
					},
				},
			},
		},
		{
			name: "migration",
			cmd: SQLCommand{
				RequestID: "mig-1",
				Statements: []SQLStatement{
					{SQL: "CREATE TABLE t (id INTEGER PRIMARY KEY)"},
				},
				Migration: &SQLMigration{
					Version:  1,
					Name:     "init",
					Checksum: "deadbeef",
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wantEncoded, err := EncodeSQLBatchItem(tc.cmd)
			if err != nil {
				t.Fatalf("EncodeSQLBatchItem: %v", err)
			}
			wantFP, err := SQLFingerprint(tc.cmd)
			if err != nil {
				t.Fatalf("SQLFingerprint: %v", err)
			}
			gotEncoded, gotFP, err := EncodeSQLBatchItemWithFingerprint(tc.cmd)
			if err != nil {
				t.Fatalf("EncodeSQLBatchItemWithFingerprint: %v", err)
			}
			if !bytes.Equal(gotEncoded, wantEncoded) {
				t.Fatalf("encoded bytes mismatch:\n got=%x\nwant=%x", gotEncoded, wantEncoded)
			}
			if gotFP != wantFP {
				t.Fatalf("fingerprint mismatch: got=%x want=%x", gotFP, wantFP)
			}
		})
	}

	t.Run("error-cases", func(t *testing.T) {
		badCases := []SQLCommand{
			{RequestID: "bad-type", Args: []any{make(chan int)}},
			{RequestID: "bad-blob", Args: []any{map[string]any{"$rhiza_blob": "!!!"}}},
			{RequestID: "too-many-stmts", Statements: make([]SQLStatement, commandSQLStatements+1)},
		}
		for _, bad := range badCases {
			if _, _, err := EncodeSQLBatchItemWithFingerprint(bad); err == nil {
				t.Fatalf("expected error for %q", bad.RequestID)
			}
		}
	})
}
