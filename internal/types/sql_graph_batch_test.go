package types

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
)

func TestBinarySQLCommandMetadataAndIdentity(t *testing.T) {
	one, zero, col := int64(1), int64(0), 0
	c := SQLCommand{RequestID: "a", SQL: "select ?", Args: []any{json.Number("9007199254740993"), []byte{0xff, 0}, false, nil}, WantRows: true, RequireOne: true,
		Statements: []SQLStatement{
			{SQL: "insert", WantRows: true, ExpectedReturnedRows: &one},
			{SQL: "update", Args: []any{nil, nil}, ExpectedRowsAffected: &zero, OutputRefs: []SQLStatementOutputRef{{ArgIndex: 0, StatementIndex: 0, ColumnIndex: &col}, {ArgIndex: 1, StatementIndex: 0, ColumnName: "id"}}}},
		Migration: &SQLMigration{Version: math.MaxInt64, Name: "name", Checksum: "checksum"}}
	item, err := EncodeSQLBatchItem(c)
	if err != nil {
		t.Fatal(err)
	}
	items := [][]byte{item, item}
	value, err := EncodeSQLBatch([]SQLCommand{c, c})
	if err != nil || !bytes.Equal(value, AssembleSQLBatch(items)) || len(value) != SQLBatchEncodedSize(items) || len(value) != len(AssembleSQLBatch(nil))+2*len(item)+1 {
		t.Fatalf("assembly mismatch: %v", err)
	}
	got, ok, err := DecodeSQLBatch(value)
	if err != nil || !ok || !reflect.DeepEqual(got, []SQLCommand{c, c}) {
		t.Fatalf("decoded %+v: %v", got, err)
	}
	fp, err := SQLFingerprint(c)
	if err != nil {
		t.Fatal(err)
	}
	c.RequestID = "b"
	c.Args[0] = int64(9007199254740993)
	c.Args[1] = map[string]any{"$rhiza_blob": "/wA="}
	if same, err := SQLFingerprint(c); err != nil || same != fp {
		t.Fatal("identity depends on id or numeric/blob spelling", err)
	}
	c.Migration.Checksum = "other"
	if other, err := SQLFingerprint(c); err != nil || other == fp {
		t.Fatal("migration omitted", err)
	}
}

func TestBinaryGraphCommandMetadataAndIdentity(t *testing.T) {
	c := GraphCommand{RequestID: "a", Cypher: "RETURN $x", Args: map[string]any{"z": true, "a": []any{json.Number("1e0"), json.Number("-0"), json.Number("1.00"), []byte{0, 255}}}, Events: []GraphStreamEvent{{Stream: "stream", Kind: "event", Payload: map[string]any{"z": nil, "a": []any{}}}}}
	cmds := []GraphCommand{c, {RequestID: "b", StreamOffset: &GraphStreamOffsetMutation{Stream: "s", Consumer: "c", Sequence: math.MaxUint64}}, {RequestID: "c", StreamTrim: &GraphStreamTrimMutation{Stream: "s", ThroughSequence: math.MaxUint64}}}
	value, err := EncodeGraphBatch(cmds)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := DecodeGraphBatch(value)
	if err != nil || !ok || !reflect.DeepEqual(got, cmds) {
		t.Fatalf("decoded %+v: %v", got, err)
	}
	fp, err := GraphFingerprint(c)
	if err != nil {
		t.Fatal(err)
	}
	c.RequestID = "another"
	c.Args = map[string]any{"a": c.Args["a"], "z": true}
	if same, err := GraphFingerprint(c); err != nil || same != fp {
		t.Fatal("unstable graph intent", err)
	}
	c.Args["a"].([]any)[0] = json.Number("1")
	if other, err := GraphFingerprint(c); err != nil || other == fp {
		t.Fatal("lost number lexeme", err)
	}
}

func TestBinaryCommandsRejectMalformed(t *testing.T) {
	sql, err := EncodeSQLBatch([]SQLCommand{{SQL: "x"}, {SQL: "y"}})
	if err != nil {
		t.Fatal(err)
	}
	graph, err := EncodeGraphCommand(GraphCommand{Args: map[string]any{"a": true, "b": false}})
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range [][]byte{sql, graph} {
		for i := 0; i < len(value); i++ {
			if ValidateExecutionPolicy(value[:i]) == nil {
				t.Fatalf("accepted prefix %x", value[:i])
			}
		}
		for _, tail := range []string{"[]", "[{}]", "null"} {
			if err := ValidateExecutionPolicy(append(bytes.Clone(value[:5]), tail...)); !errors.Is(err, sqlpolicy.ErrIncompatible) {
				t.Fatal("accepted old batch", err)
			}
		}
		for _, count := range []byte{0, 65, 255} {
			bad := bytes.Clone(value)
			bad[6] = count
			if ValidateExecutionPolicy(bad) == nil {
				t.Fatal("accepted count", count)
			}
		}
	}
	for _, key := range []byte{'a', '0'} {
		bad := bytes.Clone(graph)
		bad[bytes.IndexByte(bad, 'b')] = key
		if ValidateExecutionPolicy(bad) == nil {
			t.Fatal("accepted duplicate or unordered key")
		}
	}
	for _, item := range [][]byte{
		{graphItemTag, 0, 0, 0, 0, 0, 0},
		{sqlItemTag, 0x80, 0, 0, 0, 0, 0, 0, 0},
		{sqlItemTag, 0, 0, 0xff, 0xff, 0xff, 0xff, 0x0f},
		{sqlItemTag, 0, 0, 1, commandNumber, 2, '0', '1', 0, 0, 0, 0},
		{sqlItemTag, 0, 0, 1, commandList, 0xff, 0xff, 0xff, 0xff, 0x0f},
		{sqlItemTag, 0, 0, 0, 2, 0, 0, 0},
	} {
		if out, ok, err := DecodeSQLBatch(AssembleSQLBatch([][]byte{item})); err == nil || !ok || out != nil {
			t.Fatalf("accepted invalid item %x", item)
		}
	}
	cycle := map[string]any{}
	cycle["self"] = cycle
	for _, v := range []any{cycle, json.Number("1 2"), math.NaN(), math.Inf(1), make([]any, maxCommandNodes+1)} {
		if _, err := EncodeGraphCommand(GraphCommand{Args: map[string]any{"x": v}}); err == nil {
			t.Fatalf("accepted %T", v)
		}
	}
}
