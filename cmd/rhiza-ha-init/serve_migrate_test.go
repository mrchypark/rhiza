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

func TestMigrateWireValidationAndAuthentication(t *testing.T) {
	h, err := managedHandler(&managedsql.Host{}, "secret")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, auth, body string
		want               int
	}{
		{"POST", "", `{}`, 401},
		{"POST", "Bearer wrong", `{}`, 401},
		{"GET", "Bearer secret", `{}`, 405},
		{"POST", "Bearer secret", `{}`, 400},
		{"POST", "Bearer secret", `{"migrations":null}`, 400},
		{"POST", "Bearer secret", `{"migrations":[],"migrations":[]}`, 400},
		{"POST", "Bearer secret", `{"migrations":[],"extra":1}`, 400},
		{"POST", "Bearer secret", `{"migrations":[{"version":1,"name":"x","statements":[],"extra":1}]}`, 400},
		{"POST", "Bearer secret", `{"migrations":[]} {}`, 400},
		{"POST", "Bearer secret", strings.Repeat(" ", network.MaxRequestBodyBytes) + `{"migrations":[]}`, 400},
	} {
		r := httptest.NewRequest(tc.method, "/migrate", strings.NewReader(tc.body))
		r.Header.Set("Authorization", tc.auth)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.want || strings.Contains(w.Body.String(), "secret") {
			t.Fatalf("%s status=%d body=%q", tc.method, w.Code, w.Body.String())
		}
	}
}

func TestSQLWireRejectsAmbiguousFields(t *testing.T) {
	h, err := managedHandler(&managedsql.Host{}, "secret")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ path, body string }{
		{"/query", `{"sql":"SELECT 1","consistency":"linearizable","consistency":"local"}`},
		{"/query", `{"sql":"SELECT 1","consistency":"linearizable","Consistency":"local"}`},
		{"/query", `{"sql":"SELECT 1","Consistency":"local"}`},
		{"/execute", `{"request_id":"one","request_id":"two","sql":"SELECT 1"}`},
		{"/execute", `{"request_id":"one","Request_ID":"two","sql":"SELECT 1"}`},
		{"/execute", `{"request_id":"one","statements":[{"sql":"SELECT 1","SQL":"SELECT 2"}]}`},
		{"/query", `{"sql":"SELECT 1"} {}`},
		{"/query", strings.Repeat(" ", network.MaxRequestBodyBytes) + `{}`},
	} {
		r := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
		r.Header.Set("Authorization", "Bearer secret")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("%s body %s: status %d", tc.path, tc.body[:min(len(tc.body), 120)], w.Code)
		}
	}
}

func TestManagedHTTPMigrationAndExactSQLNumbers(t *testing.T) {
	_, _, server, _, _ := managedHTTPQuorum(t)
	plan := map[string]any{"migrations": []any{map[string]any{"version": 1, "name": "initial", "statements": []any{map[string]any{"sql": "CREATE TABLE exact_values (n INTEGER, nullable INTEGER)"}}}}}
	for i := 0; i < 2; i++ {
		if code, body := managedHTTPPost(t, server, "/migrate", plan); code != http.StatusNoContent || len(body) != 0 {
			t.Fatalf("migrate status=%d body=%s", code, body)
		}
	}
	large := int64(9007199254740993)
	write := managedsql.ExecuteRequest{RequestID: "exact-integer", SQL: "INSERT INTO exact_values VALUES (?, ?) RETURNING n, nullable", Args: []any{large, nil}, WantRows: true}
	code, body := managedHTTPPost(t, server, "/execute", write)
	if code != http.StatusOK || !bytes.Contains(body, []byte(`9007199254740993`)) || !bytes.Contains(body, []byte(`null`)) {
		t.Fatalf("execute status=%d body=%s", code, body)
	}
	var receipt managedsql.ExecuteResponse
	d := json.NewDecoder(bytes.NewReader(body))
	d.UseNumber()
	if err := d.Decode(&receipt); err != nil || len(receipt.Statements) != 1 || len(receipt.Statements[0].Rows) != 1 || receipt.Statements[0].Rows[0][0] != json.Number("9007199254740993") || receipt.Statements[0].Rows[0][1] != nil {
		t.Fatalf("receipt=%+v err=%v", receipt, err)
	}
	code, body = managedHTTPPost(t, server, "/query", managedsql.QueryRequest{SQL: "SELECT n, nullable FROM exact_values WHERE n = ?", Args: []any{large}, Consistency: "linearizable"})
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"rows":[[9007199254740993,null]]`)) {
		t.Fatalf("query status=%d body=%s", code, body)
	}
	// The second version fails after the first has been committed: 503 says
	// nothing about plan-level progress, and never includes SQL or secrets.
	failed := map[string]any{"migrations": []any{map[string]any{"version": 1, "name": "initial", "statements": []any{map[string]any{"sql": "CREATE TABLE exact_values (n INTEGER, nullable INTEGER)"}}}, map[string]any{"version": 2, "name": "prefix", "statements": []any{map[string]any{"sql": "CREATE TABLE prefix_applied (id INTEGER)"}}}, map[string]any{"version": 3, "name": "bad", "statements": []any{map[string]any{"sql": "CREATE TABLE private_marker ("}}}}}
	code, body = managedHTTPPost(t, server, "/migrate", failed)
	if code != http.StatusServiceUnavailable || string(body) != "operation unavailable\n" {
		t.Fatalf("failed migrate status=%d body=%s", code, body)
	}
	code, body = managedHTTPPost(t, server, "/query", managedsql.QueryRequest{SQL: "SELECT COUNT(*) FROM prefix_applied", Consistency: "linearizable"})
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"rows":[[0]]`)) {
		t.Fatalf("prefix query status=%d body=%s", code, body)
	}
}
