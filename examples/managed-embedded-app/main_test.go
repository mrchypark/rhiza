package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

type fakeDB struct {
	managedruntime.App
	ready          error
	write          rhiza.ExecuteRequest
	migrationError error
	migrations     []rhiza.Migration
}

func TestInvalidModeOrPVCNeverFallsBack(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "voter.json")
	t.Setenv("RHIZA_DATA_DIR", filepath.Join(dir, "unexpected"))
	for _, mode := range []string{"wrong", "managed", "direct"} {
		t.Setenv("RHIZA_APP_MODE", mode)
		t.Setenv("RHIZA_PVC_CONFIG", path)
		if db, err := managedruntime.OpenAppFromEnvironment(t.Context()); err == nil {
			_ = db.Close()
			t.Fatalf("accepted missing PVC file in mode %q", mode)
		}
	}
	for _, body := range []string{"null", "{}", "{\"Local\":true}", "{\"unknown\":true}", "{}{}"} {
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		if db, err := managedruntime.OpenAppFromEnvironment(t.Context()); err == nil {
			_ = db.Close()
			t.Fatalf("accepted invalid config %s", body)
		}
	}
}

func TestDirectSchemaAndReopen(t *testing.T) {
	for _, env := range os.Environ() {
		key, _, _ := strings.Cut(env, "=")
		if strings.HasPrefix(key, "RHIZA_") || key == "POD_NAME" || key == "POD_UID" || key == "POD_NAMESPACE" {
			t.Setenv(key, "")
			if err := os.Unsetenv(key); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Setenv("RHIZA_APP_MODE", "direct")
	t.Run("local", func(t *testing.T) {
		t.Setenv("RHIZA_LOCAL", "true")
		if cfg, err := rhiza.ConfigFromEnv(); err != nil || !cfg.Local || cfg.PeerAddr != "" {
			t.Fatalf("local mode must not start a peer: %v", err)
		}
		checkDirectSchemaAndReopen(t)
	})
	t.Run("single-voter", func(t *testing.T) {
		t.Setenv("RHIZA_BIND_ADDR", "127.0.0.1:0")
		t.Setenv("RHIZA_PEER_ADDR", "127.0.0.1:0")
		checkDirectSchemaAndReopen(t)
	})
}

func checkDirectSchemaAndReopen(t *testing.T) {
	t.Helper()
	t.Setenv("RHIZA_DATA_DIR", t.TempDir())
	receipts := make(map[rhiza.RequestStatusRequest]rhiza.MutationReceipt)
	for i := 0; i < 2; i++ {
		func() {
			db, err := managedruntime.OpenAppFromEnvironment(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := db.Close(); err != nil {
					t.Error(err)
				}
			}()
			h, err := application(t.Context(), db)
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(h)
			defer server.Close()
			request := func(path, body string) string {
				t.Helper()
				method := http.MethodPost
				if path == "/readyz" {
					method = http.MethodGet
				}
				req, err := http.NewRequestWithContext(t.Context(), method, server.URL+path, strings.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Content-Type", "application/json")
				resp, err := server.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				data, err := io.ReadAll(resp.Body)
				if err != nil || resp.StatusCode != http.StatusOK {
					t.Fatalf("%s returned %d: %v", path, resp.StatusCode, err)
				}
				return string(data)
			}
			request("/readyz", "")
			write := func(kind, id, path, body string) {
				t.Helper()
				var receipt rhiza.MutationReceipt
				if err := json.Unmarshal([]byte(request(path, body)), &receipt); err != nil || receipt.Status != rhiza.MutationCommitted {
					t.Fatalf("%s receipt: %+v err=%v", path, receipt, err)
				}
				selector := rhiza.RequestStatusRequest{Kind: kind, RequestID: id}
				if _, duplicate := receipts[selector]; duplicate {
					t.Fatalf("duplicate request: %+v", selector)
				}
				receipts[selector] = receipt
			}
			if i == 0 {
				write("sql", "w1", "/execute", "{\"request_id\":\"w1\",\"sql\":\"INSERT INTO application_items VALUES (1, 'ok', 'note-v2')\"}")
				write("sql", "large-sql", "/execute", "{\"request_id\":\"large-sql\",\"sql\":\"INSERT INTO application_items VALUES (?, 'large', 'exact')\",\"args\":[9007199254740993]}")
				write("graph", "large-graph", "/graph/execute", "{\"request_id\":\"large-graph\",\"cypher\":\"CREATE (:Large {key: $id})\",\"args\":{\"id\":9007199254740993}}")
				write("kv", "k1", "/kv/put", "{\"request_id\":\"k1\",\"key\":\"color\",\"value\":\"cmVk\"}")
				write("kv", "k2", "/kv/cas", "{\"request_id\":\"k2\",\"key\":\"color\",\"expected_exists\":true,\"expected\":\"cmVk\",\"value\":\"Ymx1ZQ==\"}")
				write("graph", "g1", "/graph/execute", "{\"request_id\":\"g1\",\"cypher\":\"CREATE (:Item {name: $name})\",\"args\":{\"name\":\"tea\"},\"events\":[{\"stream\":\"items\",\"kind\":\"added\",\"payload\":\"tea\"}]}")
				write("graph", "g2", "/graph/execute", "{\"request_id\":\"g2\",\"stream_offset\":{\"stream\":\"items\",\"consumer\":\"worker\",\"sequence\":1}}")
			}
			var local struct{ Rows [][]int64 }
			body := request("/query", "{\"sql\":\"SELECT id FROM application_items WHERE id=1\",\"consistency\":\"local\"}")
			if err := json.Unmarshal([]byte(body), &local); err != nil || len(local.Rows) != 1 || len(local.Rows[0]) != 1 || local.Rows[0][0] != 1 {
				t.Fatalf("local SQL read: %+v, err=%v", local, err)
			}
			// 2^53+1 cannot survive an intermediate float64 conversion. Check
			// persisted values, not just whether a similarly rounded filter matches.
			for path, body := range map[string]string{
				"/query":       "{\"sql\":\"SELECT id FROM application_items WHERE value='large'\",\"consistency\":\"linearizable\"}",
				"/graph/query": "{\"cypher\":\"MATCH (n:Large) RETURN n.key\",\"consistency\":\"linearizable\"}",
			} {
				var result struct {
					Rows [][]int64
				}
				if err := json.Unmarshal([]byte(request(path, body)), &result); err != nil || len(result.Rows) != 1 || len(result.Rows[0]) != 1 || result.Rows[0][0] != 9007199254740993 {
					t.Fatalf("%s lost integer precision: %+v err=%v", path, result, err)
				}
			}
			if !strings.Contains(request("/kv/get", "{\"key\":\"color\",\"consistency\":\"linearizable\"}"), "Ymx1ZQ==") {
				t.Fatal("missing CAS value")
			}
			if !strings.Contains(request("/graph/query", "{\"cypher\":\"MATCH (n:Item) RETURN n.name\",\"consistency\":\"linearizable\"}"), "tea") {
				t.Fatal("missing graph node")
			}
			if !strings.Contains(request("/graph/stream/read", "{\"stream\":\"items\",\"limit\":10}"), "added") {
				t.Fatal("missing graph event")
			}
			if !strings.Contains(request("/graph/stream/offset", "{\"stream\":\"items\",\"consumer\":\"worker\"}"), "\"sequence\":1") {
				t.Fatal("missing stream offset")
			}
			if !strings.Contains(request("/graph/changes", "{\"limit\":10}"), "node.insert") {
				t.Fatal("missing graph change")
			}
			if i == 1 {
				write("kv", "k3", "/kv/delete", "{\"request_id\":\"k3\",\"key\":\"color\"}")
				if !strings.Contains(request("/kv/get", "{\"key\":\"color\",\"consistency\":\"linearizable\"}"), "\"found\":false") {
					t.Fatal("deleted key still found")
				}
				write("graph", "g3", "/graph/execute", "{\"request_id\":\"g3\",\"stream_trim\":{\"stream\":\"items\",\"through_sequence\":1}}")
				var stream rhiza.GraphStreamReadResponse
				if err := json.Unmarshal([]byte(request("/graph/stream/read", "{\"stream\":\"items\",\"limit\":10}")), &stream); err != nil || len(stream.Records) != 0 {
					t.Fatalf("after trim: %+v err=%v", stream, err)
				}
			}
			for selector, receipt := range receipts {
				body, err := json.Marshal(selector)
				if err != nil {
					t.Fatal(err)
				}
				var status rhiza.RequestStatusResponse
				if err := json.Unmarshal([]byte(request("/request/status", string(body))), &status); err != nil || status.State != string(receipt.Status) || status.Receipt == nil || *status.Receipt != receipt {
					t.Fatalf("status for %+v: %+v err=%v", selector, status, err)
				}
			}
			if !strings.Contains(request("/query", "{\"sql\":\"SELECT note FROM application_items\",\"consistency\":\"linearizable\"}"), "note-v2") {
				t.Fatal("missing v2 row")
			}
		}()
	}
}

func (db *fakeDB) Migrate(_ context.Context, plan []rhiza.Migration) error {
	db.migrations = plan
	return db.migrationError
}

func TestApplicationRequiresSchemaInitialization(t *testing.T) {
	failed := errors.New("migration failed")
	db := &fakeDB{migrationError: failed}
	if h, err := application(context.Background(), db); !errors.Is(err, failed) || h != nil {
		t.Fatalf("application exposed before schema success: handler=%v err=%v", h, err)
	}
	if len(db.migrations) != 2 || db.migrations[0].Version != 1 || db.migrations[1].Version != 2 {
		t.Fatalf("startup plan changed: %+v", db.migrations)
	}
	db.migrationError = nil
	h, err := application(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("initialized app status=%d", w.Code)
	}
	db.ready = errors.New("quorum unavailable")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("runtime readiness lost after startup: status=%d", w.Code)
	}
}

func (db *fakeDB) Ready(context.Context) error { return db.ready }
func (db *fakeDB) Execute(_ context.Context, req rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
	db.write = req
	return rhiza.ExecuteResponse{}, nil
}
func (db *fakeDB) Query(context.Context, rhiza.QueryRequest) (rhiza.QueryResponse, error) {
	return rhiza.QueryResponse{}, nil
}

type selectorProbe struct {
	fakeDB
	start any
}

func (db *selectorProbe) GraphReachable(_ context.Context, req rhiza.GraphReachableRequest) (rhiza.GraphReachableResult, error) {
	db.start = req.StartValue
	return rhiza.GraphReachableResult{}, nil
}

func TestReachablePreservesIntegerSelector(t *testing.T) {
	probe := &selectorProbe{}
	h := handler(probe)
	for _, n := range []string{"1", "9007199254740993", "9223372036854775808"} {
		// The backend must see the literal, including overflow, to apply its
		// own range and exact-type checks. This probe captures the input only.
		req := httptest.NewRequest(http.MethodPost, "/graph/reachable", strings.NewReader("{\"start_value\":"+n+"}"))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != http.StatusOK || probe.start != json.Number(n) {
			t.Fatalf("selector %s: %d got %T(%v)", n, w.Code, probe.start, probe.start)
		}
	}
}

type deniedSQL struct {
	fakeDB
	err error
}

func (db *deniedSQL) Execute(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
	return rhiza.ExecuteResponse{}, db.err
}

func (db *deniedSQL) Query(context.Context, rhiza.QueryRequest) (rhiza.QueryResponse, error) {
	return rhiza.QueryResponse{}, db.err
}

func TestGuardSQLDenialRequiresTypedSeal(t *testing.T) {
	const unavailable = "operation failed or outcome unknown\n"
	for _, tc := range []struct {
		err  error
		want string
	}{
		{fmt.Errorf("%w: private details: %w", rhiza.ErrDurabilityUnavailable, recovery.ErrArchiveSealed), "archive sealed\n"},
		{fmt.Errorf("%w: %v", rhiza.ErrDurabilityUnavailable, recovery.ErrArchiveSealed), unavailable},
		{errors.Join(rhiza.ErrCommitUnknown, rhiza.ErrDurabilityUnavailable, recovery.ErrArchiveSealed), unavailable},
		{recovery.ErrArchiveSealed, unavailable},
		{rhiza.ErrQuorumUnavailable, unavailable},
		{context.DeadlineExceeded, unavailable},
	} {
		h := handler(&deniedSQL{err: tc.err})
		for route, body := range map[string]string{
			"/query":   "{\"sql\":\"SELECT 1\",\"consistency\":\"linearizable\"}",
			"/execute": "{\"request_id\":\"stale\",\"sql\":\"INSERT INTO t VALUES (2)\"}",
		} {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, route, strings.NewReader(body)))
			if w.Code != http.StatusServiceUnavailable || w.Body.String() != tc.want {
				t.Fatalf("%s: %v: got %d %q, want 503 %q", route, tc.err, w.Code, w.Body.String(), tc.want)
			}
		}
	}
}

func TestReadinessAndWriteIdentity(t *testing.T) {
	db := &fakeDB{ready: errors.New("not ready")}
	h := handler(db)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("unready status = %d", w.Code)
	}
	db.ready = nil
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("ready status = %d", w.Code)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/execute", strings.NewReader(`{"request_id":"stable-id","sql":"INSERT INTO t VALUES (1)"}`)))
	if w.Code != http.StatusOK || db.write.RequestID != "stable-id" {
		t.Fatalf("write status = %d, request = %+v", w.Code, db.write)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/execute", strings.NewReader(`{"sql":"INSERT INTO t VALUES (1)"}`)))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("missing ID status = %d", w.Code)
	}
}
