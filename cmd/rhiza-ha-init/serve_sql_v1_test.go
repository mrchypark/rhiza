package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestSQLV1RejectsInvalidWire(t *testing.T) {
	h, err := managedHandler(&managedsql.Host{}, "secret")
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		path, auth, body string
		status           int
	}{
		{"/v1/sql/query", "", `{}`, 401},
		{"/v1/sql/query", "Bearer secret", `null`, 400},
		{"/v1/sql/query", "Bearer secret", `{"sql":"SELECT 1","consistency":"linearizable","consistency":"local"}`, 400},
		{"/v1/sql/query", "Bearer secret", `{"sql":"SELECT 1","Consistency":"local"}`, 400},
		{"/v1/sql/query", "Bearer secret", `{"sql":"SELECT ?","args":[1]}`, 400},
		{"/v1/sql/query", "Bearer secret", `{"sql":"SELECT ?","args":[{"type":"int64","value":"9223372036854775808"}]}`, 400},
		{"/v1/sql/query", "Bearer secret", `{"sql":"SELECT ?","args":[{"type":"int64","value":"01"}]}`, 400},
		{"/v1/sql/query", "Bearer secret", `{"sql":"SELECT ?","args":[{"type":"bytes","value":"!"}]}`, 400},
		{"/v1/sql/query", "Bearer secret", `{"sql":"SELECT ?","args":[{"type":"null","value":null}]}`, 400},
		{"/v1/sql/query", "Bearer secret", `{"sql":"SELECT ?","args":[{"type":"text","value":"x","type":"bytes"}]}`, 400},
		{"/v1/sql/execute", "Bearer secret", `{"request_id":"x","statements":[{"sql":"SELECT ?","args":[{"type":"uint64","value":"1"}]}]}`, 400},
		{"/v1/sql/execute", "Bearer secret", `{"request_id":"x","Request_ID":"y"}`, 400},
		{"/v1/sql/recover", "", `{}`, 401},
		{"/v1/sql/recover", "Bearer secret", `{"kind":"kv","request_id":"x"}`, 400},
		{"/v1/sql/recover", "Bearer secret", `{"kind":"sql","request_id":"x","request_id":"y"}`, 400},
		{"/v1/sql/query", "Bearer secret", strings.Repeat(" ", network.MaxRequestBodyBytes) + `{}`, 400},
	}
	for _, tc := range cases {
		r := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
		r.Header.Set("Authorization", tc.auth)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Fatalf("%s status=%d want=%d", tc.path, w.Code, tc.status)
		}
	}
}

func TestSQLV1ManagedRoundTrip(t *testing.T) {
	_, _, server, _, _ := managedHTTPQuorum(t)
	code, body := managedHTTPPost(t, server, "/v1/sql/execute", map[string]any{"request_id": "v1-schema", "sql": "CREATE TABLE v1_values (n INTEGER, b BLOB, t TEXT, z INTEGER)"})
	if code != 200 {
		t.Fatalf("schema %d %s", code, body)
	}
	cells := []any{map[string]any{"type": "int64", "value": "9007199254740993"}, map[string]any{"type": "bytes", "value": "AP+A"}, map[string]any{"type": "text", "value": "AP+A"}, map[string]any{"type": "null"}}
	code, body = managedHTTPPost(t, server, "/v1/sql/execute", map[string]any{"request_id": "v1-insert", "sql": "INSERT INTO v1_values VALUES (?, ?, ?, ?) RETURNING n,b,t,z", "args": cells, "want_rows": true})
	if code != 200 {
		t.Fatalf("insert %d %s", code, body)
	}
	var write struct {
		Slot       uint64 `json:"slot"`
		Statements []struct {
			Rows [][]sqlV1Cell `json:"rows"`
		} `json:"statements"`
	}
	if err := json.Unmarshal(body, &write); err != nil || write.Slot == 0 || len(write.Statements) != 1 || len(write.Statements[0].Rows) != 1 {
		t.Fatalf("receipt %s err %v", body, err)
	}
	want := `[{"type":"int64","value":"9007199254740993"},{"type":"bytes","value":"AP+A"},{"type":"text","value":"AP+A"},{"type":"null"}]`
	if !bytes.Contains(body, []byte(want)) {
		t.Fatalf("returning cells: %s", body)
	}
	first := append([]byte(nil), body...)
	code, body = managedHTTPPost(t, server, "/v1/sql/recover", map[string]any{"kind": "sql", "request_id": "v1-insert"})
	if code != 200 || !bytes.Equal(body, first) {
		t.Fatalf("recovery differs: status=%d recovery=%s original=%s", code, body, first)
	}
	code, body = managedHTTPPost(t, server, "/v1/sql/recover", map[string]any{"kind": "sql", "request_id": "never-submitted"})
	if code != 503 || string(body) != "operation unavailable\n" {
		t.Fatalf("unknown recovery: %d %s", code, body)
	}
	code, body = managedHTTPPost(t, server, "/v1/sql/query", map[string]any{"sql": "SELECT n,b,t,z FROM v1_values WHERE n=? AND b=?", "args": cells[:2], "consistency": "linearizable"})
	if code != 200 || !bytes.Contains(body, []byte(want)) || !bytes.Contains(body, []byte(`"applied_slot":`)) {
		t.Fatalf("query %d %s", code, body)
	}
	code, body = managedHTTPPost(t, server, "/v1/sql/execute", map[string]any{"request_id": "v1-update", "statements": []any{map[string]any{"sql": "UPDATE v1_values SET z=? WHERE n=?", "args": []any{map[string]any{"type": "bool", "value": true}, cells[0]}}}})
	if code != 200 || !bytes.Contains(body, []byte(`"rows_affected":1`)) {
		t.Fatalf("update %d %s", code, body)
	}
}

func TestSQLV1RejectsInvalidUTF8Results(t *testing.T) {
	_, _, server, _, _ := managedHTTPQuorum(t)
	code, body := managedHTTPPost(t, server, "/v1/sql/query", map[string]any{"sql": "SELECT CAST(X'80' AS TEXT)", "consistency": "linearizable"})
	if code != 503 || string(body) != "operation unavailable\n" {
		t.Fatalf("query invalid UTF-8: %d %s", code, body)
	}
	code, body = managedHTTPPost(t, server, "/v1/sql/execute", map[string]any{"request_id": "utf8-schema", "sql": "CREATE TABLE utf8_values (value TEXT)"})
	if code != 200 {
		t.Fatalf("schema: %d %s", code, body)
	}
	code, body = managedHTTPPost(t, server, "/v1/sql/execute", map[string]any{"request_id": "utf8-insert", "sql": "INSERT INTO utf8_values VALUES (CAST(X'80' AS TEXT)) RETURNING value", "want_rows": true})
	if code != 503 || string(body) != "operation unavailable\n" {
		t.Fatalf("RETURNING invalid UTF-8: %d %s", code, body)
	}
	code, body = managedHTTPPost(t, server, "/v1/sql/recover", map[string]any{"kind": "sql", "request_id": "utf8-insert"})
	if code != 503 || string(body) != "operation unavailable\n" {
		t.Fatalf("recovered invalid UTF-8: %d %s", code, body)
	}
}

func TestSQLV1ScalarCodec(t *testing.T) {
	raw := `[{"type":"int64","value":"-9223372036854775808"},{"type":"bytes","value":""},{"type":"text","value":""},{"type":"null"},{"type":"bool","value":false},{"type":"float","value":1.5}]`
	var cells []sqlV1Cell
	if err := json.Unmarshal([]byte(raw), &cells); err != nil {
		t.Fatal(err)
	}
	args, err := sqlV1Args(cells)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := sqlV1Rows([][]any{args})
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(rows[0])
	if err != nil || string(encoded) != raw {
		t.Fatalf("codec round trip %s: %v", encoded, err)
	}
}
