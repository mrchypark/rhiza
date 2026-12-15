package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/partition"
)

func TestManagedPartitionLearner(t *testing.T) {
	// The existing fixture opens two voting Hosts in a three-voter roster.
	host, _, _, _, _ := managedHTTPQuorum(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	const table = "read_items"
	const token = "test-only-partition"
	const foreign = "other"
	if err := host.Migrate(ctx, []managedsql.Migration{{
		Version: 1, Name: "partition-items",
		Statements: []rhiza.SQLStatement{{SQL: "CREATE TABLE read_items (partition_id TEXT NOT NULL COLLATE NOCASE, key TEXT NOT NULL, value BLOB NOT NULL, PRIMARY KEY(partition_id,key))"}},
	}}); err != nil {
		t.Fatal(err)
	}
	write := func(step, sql string) {
		t.Helper()
		req := managedsql.ExecuteRequest{RequestID: "partition-fixture-" + step, SQL: sql}
		if step == "update" || step == "delete" {
			req.RequireOne = true
			// The original fixture set RequireOne without requesting rows.
			// Validation must reject this before reserving the request ID.
			_, err := host.Execute(ctx, req)
			var rejected *managedsql.SQLNotSubmittedError
			if !errors.As(err, &rejected) || rejected.Stage != managedsql.SQLStageValidation || !errors.Is(err, network.ErrInvalidRequest) {
				t.Fatalf("%s malformed request: %v", step, err)
			}
			req.WantRows = true
			req.SQL += " RETURNING key"
		}
		resp, err := host.Execute(ctx, req)
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		if resp.Status != rhiza.MutationCommitted || (req.RequireOne && (len(resp.Statements) != 1 ||
			len(resp.Statements[0].Rows) != 1 || len(resp.Statements[0].Rows[0]) != 1 || resp.Statements[0].Rows[0][0] != "item")) {
			t.Fatalf("%s: unexpected mutation result: %+v", step, resp)
		}
	}
	write("seed", "INSERT INTO read_items VALUES ('A','item',CAST('first' AS BLOB)),('B','item',CAST('other' AS BLOB))")
	write("case", "INSERT INTO read_items VALUES ('a','case',CAST('other' AS BLOB))")
	src, err := partition.ManagedSource(host, "A", table)
	if err != nil {
		t.Fatal(err)
	}
	handler := partition.SnapshotHandler(token, src)
	var truncate atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, r)
		body := rec.Body.Bytes()
		if bytes.Contains(body, []byte(foreign)) {
			t.Error("another partition reached the transport")
		}
		for k, values := range rec.Header() {
			w.Header()[k] = values
		}
		if truncate.Load() && len(body) > 0 {
			body = body[:len(body)-1]
		}
		w.WriteHeader(rec.Code)
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)
	remote, err := partition.RemoteSource(server.URL+"/partition", token)
	if err != nil {
		t.Fatal(err)
	}
	wrong, err := partition.NewLearner("B", table, remote)
	if err != nil {
		t.Fatal(err)
	}
	defer wrong.Close()
	if err := wrong.Sync(ctx); err == nil {
		t.Fatal("learner accepted the wrong partition")
	}
	l, err := partition.NewLearner("A", table, remote)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	check := func(mode, want string) {
		t.Helper()
		value, found, err := l.Get(ctx, "item", mode)
		if err != nil || found != (want != "") || string(value) != want {
			t.Fatalf("KV %s want=%q found=%t err=%v", mode, want, found, err)
		}
		resp, err := l.Query(ctx, network.QueryRequest{SQL: "SELECT value FROM read_items", Consistency: mode})
		if err != nil {
			t.Fatal(err)
		}
		if want == "" && len(resp.Rows) == 0 {
			return
		}
		if want == "" || len(resp.Rows) != 1 || len(resp.Rows[0]) != 1 {
			t.Fatalf("unexpected SQL row count %d", len(resp.Rows))
		}
		if v, ok := resp.Rows[0][0].([]byte); !ok || string(v) != want {
			t.Fatalf("SQL %s want=%q, got type %T", mode, want, resp.Rows[0][0])
		}
	}
	if err := l.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	check("local", "first")
	check("linearizable", "first")
	write("update", "UPDATE read_items SET value=CAST('second' AS BLOB) WHERE partition_id='A' AND key='item'")
	truncate.Store(true)
	if _, _, err := l.Get(ctx, "item", "linearizable"); err == nil {
		t.Fatal("strong read accepted a truncated snapshot or fell back to local")
	}
	check("local", "first")
	truncate.Store(false)
	check("linearizable", "second")
	check("local", "second")
	write("delete", "DELETE FROM read_items WHERE partition_id='A' AND key='item'")
	check("local", "second")
	check("linearizable", "")
	check("local", "")
	resp, err := host.Query(ctx, network.QueryRequest{SQL: "SELECT value FROM read_items WHERE partition_id='B' AND key='item'", Consistency: "linearizable"})
	if err != nil || len(resp.Rows) != 1 || len(resp.Rows[0]) != 1 {
		t.Fatalf("missing B at source: %v", err)
	}
	if v, ok := resp.Rows[0][0].([]byte); !ok || string(v) != foreign {
		t.Fatal("foreign partition changed")
	}
}
