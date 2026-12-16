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
