package main

import (
	"bytes"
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
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fake func(*http.Request) (*http.Response, error)

func (f fake) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func response(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

func TestActualManagedHTTPAuthAndPhysicalPaths(t *testing.T) {
	c := cfg(t)
	token := "private-auth-sentinel-2026"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			http.Error(w, "unauthorized", 401)
			return
		}
		switch r.URL.Path {
		case "/execute":
			body := jsonBody(t, r)
			if body["request_id"] != "write-id" || body["sql"] != "INSERT" || body["consistency"] != nil {
				t.Error("invalid managed execute body")
				http.Error(w, "invalid", 400)
				return
			}
			io.WriteString(w, "{\"slot\":3,\"status\":\"committed\",\"rows_affected\":1,\"retry_through_slot\":9}")
		case "/query":
			body := jsonBody(t, r)
			if body["consistency"] != "linearizable" || body["request_id"] != nil {
				t.Error("invalid managed query body")
				http.Error(w, "invalid", 400)
				return
			}
			io.WriteString(w, "{\"columns\":[\"id\",\"payload\"],\"rows\":[],\"applied_slot\":3}")
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	c.URLs = server.URL
	client, err := newClient(c, nil)
	if err != nil {
		t.Fatal(err)
	}
	op, _ := call(context.Background(), client, "write", "write-id", "p", "INSERT", []any{"id"})
	if !op.Success || op.Attempts[0].URL != server.URL+"/execute" {
		t.Fatalf("managed write %+v", op)
	}
	read, _ := call(context.Background(), client, "read", "read-id", "", "SELECT", nil)
	if !read.Success || read.Attempts[0].URL != server.URL+"/query" {
		t.Fatalf("managed read %+v", read)
	}
	req, _ := http.NewRequest("POST", server.URL+"/sql/execute", strings.NewReader("{}"))
	req.Header.Set("Authorization", "Bearer "+token)
	legacy, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	legacy.Body.Close()
	if legacy.StatusCode != 404 {
		t.Fatal("fake incorrectly accepted public-service route")
	}
	t.Log("authenticated legacy /sql/execute is HTTP 404; physical managed routes are /execute and /query")
}

func TestPrivateTokenValidationAndRedaction(t *testing.T) {
	for _, test := range []struct {
		name, contents string
		mode           os.FileMode
		missing        bool
	}{
		{"not-provided", "", 0600, true}, {"empty", "", 0600, false}, {"newline-injection", "private\r\nX-Evil: yes", 0600, false},
		{"whitespace", "Bearer private", 0600, false}, {"too-large", strings.Repeat("x", 4097), 0600, false}, {"public-file", "private-secret", 0644, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := cfg(t)
			if test.missing {
				c.TokenFile = ""
			} else {
				c.TokenFile = filepath.Join(t.TempDir(), "bad-token")
				if err := os.WriteFile(c.TokenFile, []byte(test.contents), test.mode); err != nil {
					t.Fatal(err)
				}
			}
			var calls int
			if _, err := newClient(c, fake(func(*http.Request) (*http.Response, error) { calls++; return nil, nil })); err == nil {
				t.Fatal("invalid authentication accepted")
			}
			if calls != 0 {
				t.Fatal("invalid token reached network")
			}
		})
	}
	t.Run("projected-secret-symlink", func(t *testing.T) {
		c := cfg(t)
		target := c.TokenFile
		if err := os.Chmod(target, 0440); err != nil {
			t.Fatal(err)
		}
		c.TokenFile = filepath.Join(t.TempDir(), "mounted-token")
		if err := os.Symlink(target, c.TokenFile); err != nil {
			t.Fatal(err)
		}
		if _, err := newClient(c, fake(func(*http.Request) (*http.Response, error) { return nil, errors.New("not called") })); err != nil {
			t.Fatal(err)
		}
	})
	for _, echo := range []bool{false, true} {
		t.Run(fmt.Sprintf("redaction-%t", echo), func(t *testing.T) {
			c := cfg(t)
			token := "private-auth-sentinel-2026"
			client, err := newClient(c, fake(func(r *http.Request) (*http.Response, error) {
				if echo {
					return response(503, fmt.Sprintf("{\"code\":%q,\"status\":%q,\"error_code\":%q}", token, token, token)), nil
				}
				return nil, fmt.Errorf("transport echoed Authorization %s", r.Header.Get("Authorization"))
			}))
			if err != nil {
				t.Fatal(err)
			}
			op, _ := call(context.Background(), client, "write", "id", "p", "INSERT", nil)
			data, err := json.Marshal(map[string]any{"config": c, "operation": op})
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(data, []byte(token)) {
				t.Fatal("token leaked into config or operation evidence")
			}
			if !bytes.Contains(data, []byte("[REDACTED]")) {
				t.Fatal("echo was not redacted")
			}
		})
	}
	if _, err := parse([]string{"init", "--urls", "http://x", "--run-id", "r", "--output", "out"}); err == nil {
		t.Fatal("CLI accepted missing token-file")
	}
	t.Run("redact-before-snippet-truncation", func(t *testing.T) {
		c := cfg(t)
		token := strings.Repeat("x", 4096)
		if err := os.WriteFile(c.TokenFile, []byte(token), 0600); err != nil {
			t.Fatal(err)
		}
		client, err := newClient(c, fake(func(*http.Request) (*http.Response, error) {
			raw, _ := json.Marshal(map[string]string{"code": token})
			return response(503, string(raw)), nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		op, _ := call(context.Background(), client, "write", "id", "p", "INSERT", nil)
		raw, _ := json.Marshal(op)
		if bytes.Contains(raw, []byte(strings.Repeat("x", 32))) {
			t.Fatal("partial token leaked from truncated response")
		}
	})
}

func TestSentinelPointReadValidationAndSeedFailure(t *testing.T) {
	for _, kind := range []string{"valid", "missing", "foreign", "invalid"} {
		t.Run(kind, func(t *testing.T) {
			c := cfg(t)
			c.WritePercent = 0
			id, payload := sentinel(c)
			transport := fake(func(r *http.Request) (*http.Response, error) {
				body := jsonBody(t, r)
				if r.URL.Path != "/query" || body["sql"] != "SELECT id,run_id,payload FROM ha_managed_load WHERE id = ?" || body["consistency"] != "linearizable" {
					t.Fatal("read cost or consistency changed")
				}
				args := body["args"].([]any)
				if len(args) != 1 || args[0] != id {
					t.Fatal("not a fixed primary-key read")
				}
				var rows [][]any
				if kind != "missing" {
					rows = [][]any{{id, c.RunID, payload}}
				}
				if kind == "foreign" {
					rows[0][1] = "other-cluster"
				}
				if kind == "invalid" {
					rows[0][2] = "wrong-payload"
				}
				raw, _ := json.Marshal(map[string]any{"columns": []string{"id", "run_id", "payload"}, "rows": rows, "applied_slot": 3})
				return response(200, string(raw)), nil
			})
			if err := execute(context.Background(), c, transport); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(c.Output, "summary.json"))
			if err != nil {
				t.Fatal(err)
			}
			var summary struct {
				Read struct{ Attempts, Success, Errors int }
			}
			if err := json.Unmarshal(data, &summary); err != nil {
				t.Fatal(err)
			}
			if summary.Read.Attempts == 0 {
				t.Fatal("sentinel read not exercised")
			}
			if kind == "valid" && summary.Read.Success != summary.Read.Attempts || kind != "valid" && summary.Read.Errors != summary.Read.Attempts {
				t.Fatal(summary)
			}
		})
	}
	t.Run("seed-unknown-is-terminal", func(t *testing.T) {
		c := cfg(t)
		c.Mode = "init"
		calls := 0
		err := execute(context.Background(), c, fake(func(r *http.Request) (*http.Response, error) {
			calls++
			body := jsonBody(t, r)
			if strings.HasPrefix(body["sql"].(string), "CREATE") {
				return response(200, "{\"slot\":1,\"status\":\"committed\",\"retry_through_slot\":9}"), nil
			}
			return response(503, "operation unavailable"), nil
		}))
		if err == nil || calls != 2 {
			t.Fatalf("seed was retried or accepted: calls=%d err=%v", calls, err)
		}
		if data, err := os.ReadFile(filepath.Join(c.Output, "acks.jsonl")); err != nil || len(data) != 0 {
			t.Fatal("failed sentinel produced ACK")
		}
		if _, err := os.Stat(filepath.Join(c.Output, "finished.json")); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("failed seed marked finished")
		}
	})
}

func TestBatchReadbackBoundsAndFailsClosed(t *testing.T) {
	for _, kind := range []string{"normal", "duplicate", "external", "query-error", "wrong-value"} {
		t.Run(kind, func(t *testing.T) {
			c := cfg(t)
			c.Mode = "verify"
			c.ACKFiles = filepath.Join(t.TempDir(), "acks")
			var ledger bytes.Buffer
			for i := 0; i < 65; i++ {
				json.NewEncoder(&ledger).Encode(ack{fmt.Sprintf("id-%03d", i), "p", 3})
			}
			if err := os.WriteFile(c.ACKFiles, ledger.Bytes(), 0600); err != nil {
				t.Fatal(err)
			}
			calls := 0
			err := execute(context.Background(), c, fake(func(r *http.Request) (*http.Response, error) {
				calls++
				body := jsonBody(t, r)
				args := body["args"].([]any)
				if len(args) < 1 || len(args) > 64 || !strings.Contains(body["sql"].(string), "WHERE id IN (") || body["consistency"] != "linearizable" {
					t.Fatal("unbounded or non-PK readback")
				}
				if kind == "query-error" {
					return response(503, "operation unavailable"), nil
				}
				var rows [][]any
				for _, id := range args {
					rows = append(rows, []any{id, "p"})
				}
				switch kind {
				case "duplicate":
					if len(rows) > 1 {
						rows[1] = rows[0]
					}
				case "external":
					rows[0][0] = "foreign"
				case "wrong-value":
					rows[0][1] = "other"
				}
				data, _ := json.Marshal(map[string]any{"columns": []string{"id", "payload"}, "rows": rows, "applied_slot": 3})
				return response(200, string(data)), nil
			}))
			if (err == nil) != (kind == "normal") {
				t.Fatalf("kind=%s err=%v", kind, err)
			}
			data, readErr := os.ReadFile(filepath.Join(c.Output, "summary.json"))
			if readErr != nil {
				t.Fatal(readErr)
			}
			var summary struct {
				VerifiedACKs int "json:\"verified_ack_ids\""
				Unverified   int "json:\"unverified_submitted_ids\""
			}
			if err := json.Unmarshal(data, &summary); err != nil {
				t.Fatal(err)
			}
			if kind == "normal" && (calls != 2 || summary.VerifiedACKs != 65 || summary.Unverified != 0) {
				t.Fatal("not all 65 IDs verified in two batches")
			}
			if kind == "query-error" && (calls != 1 || summary.VerifiedACKs != 0 || summary.Unverified != 65) {
				t.Fatal("failed batch invented verified IDs")
			}
		})
	}
}

func TestSharedAdmissionRateCeiling(t *testing.T) {
	c := cfg(t)
	c.RatePerSecond = 64
	c.Duration = 100 * time.Millisecond
	c.WritePercent = 100
	c.Concurrency = 4
	var calls atomic.Int32
	if err := execute(context.Background(), c, fake(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return response(200, "{\"slot\":3,\"status\":\"committed\",\"rows_affected\":1,\"retry_through_slot\":9}"), nil
	})); err != nil {
		t.Fatal(err)
	}
	if calls.Load() > 7 {
		t.Fatalf("per-worker rather than shared ceiling: calls=%d", calls.Load())
	}
}
func cfg(t *testing.T) config {
	t.Helper()
	c := config{Mode: "run", URLs: "http://a.test", RunID: "run", Phase: "baseline", Duration: 15 * time.Millisecond, Concurrency: 2, Seed: 42, WritePercent: 50, Timeout: time.Second, Output: filepath.Join(t.TempDir(), "out")}
	c.TokenFile = filepath.Join(t.TempDir(), "admin-token")
	c.RatePerSecond = 1000
	if err := os.WriteFile(c.TokenFile, []byte("private-auth-sentinel-2026"), 0600); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestManagedHostRequiresBearerAndActualRoutes(t *testing.T) {
	c := cfg(t)
	token := "private-auth-sentinel-2026"
	client, err := newClient(c, fake(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			return response(401, "unauthorized"), nil
		}
		if r.URL.Path != "/execute" {
			return response(404, "not found"), nil
		}
		return response(200, "{\"slot\":3,\"status\":\"committed\",\"rows_affected\":1,\"retry_through_slot\":9}"), nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	op, _ := call(context.Background(), client, "write", "id", "p", "INSERT", nil)
	if !op.Success {
		t.Fatalf("managed request failed: http_status=%d outcome=%s", op.HTTPStatus, op.Outcome)
	}
}
func jsonBody(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	var value map[string]any
	if err := json.NewDecoder(r.Body).Decode(&value); err != nil {
		t.Fatal(err)
	}
	return value
}

func TestWriteOnceAndReceiptClassification(t *testing.T) {
	for _, tc := range []struct {
		name             string
		status           int
		body             string
		transportErr     bool
		success, unknown bool
		outcome          string
	}{
		{"ack", 200, "{\"slot\":3,\"status\":\"committed\",\"rows_affected\":1,\"retry_through_slot\":9}", false, true, false, "ack"},
		{"unknown", 503, "{\"code\":\"commit_unknown\",\"slot\":3}", false, false, true, "commit_unknown"},
		{"lost-response", 0, "", true, false, true, "transport_unknown"},
		{"fake-ack", 200, "{\"status\":\"committed\"}", false, false, true, "invalid_receipt"},
		{"bad-rows", 200, "{\"slot\":3,\"status\":\"committed\",\"rows_affected\":0,\"retry_through_slot\":9}", false, false, true, "invalid_receipt"},
		{"bad-window", 200, "{\"slot\":3,\"status\":\"committed\",\"rows_affected\":1,\"retry_through_slot\":2}", false, false, true, "invalid_receipt"},
		{"execution-error", 200, "{\"slot\":3,\"status\":\"committed\",\"rows_affected\":1,\"error_code\":\"execution_failed\",\"retry_through_slot\":9}", false, false, true, "invalid_receipt"},
		{"rejected", 200, "{\"slot\":3,\"status\":\"rejected\",\"error_code\":\"execution_failed\",\"retry_through_slot\":9}", false, false, false, "rejected"},
		{"http-error", 400, "{\"code\":\"invalid_request\"}", false, false, true, "http_error"},
		{"redirect", 307, "{}", false, false, true, "http_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := cfg(t)
			c.URLs = "http://a.test,http://b.test"
			calls := 0
			client, err := newClient(c, fake(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != "POST" || r.URL.Path != "/execute" || r.GetBody != nil {
					t.Fatal("wrong mutation or replayable request")
				}
				body := jsonBody(t, r)
				if body["request_id"] != "id" || body["sql"] != "INSERT" || body["consistency"] != nil {
					t.Fatalf("body=%v", body)
				}
				if tc.transportErr {
					return nil, errors.New("connection reset")
				}
				return response(tc.status, tc.body), nil
			}))
			if err != nil {
				t.Fatal(err)
			}
			op, _ := call(context.Background(), client, "write", "id", "payload", "INSERT", []any{"id"})
			if calls != 1 || len(op.Attempts) != 1 || op.Success != tc.success || op.Unknown != tc.unknown || op.Outcome != tc.outcome {
				t.Fatalf("calls=%d op=%+v", calls, op)
			}
		})
	}
}

func TestReadFailoverRetainsAllErrorsAndTime(t *testing.T) {
	c := cfg(t)
	c.URLs = "http://a.test,http://b.test"
	client, err := newClient(c, fake(func(r *http.Request) (*http.Response, error) {
		body := jsonBody(t, r)
		if r.URL.Path != "/query" || body["consistency"] != "linearizable" {
			t.Fatal("non-linearizable read")
		}
		if r.URL.Host == "a.test" {
			time.Sleep(time.Millisecond)
			return response(503, "{\"code\":\"not_ready\"}"), nil
		}
		return response(200, "{\"columns\":[\"id\",\"run_id\",\"payload\"],\"rows\":[[\"sentinel\",\"run\",\"p\"]],\"applied_slot\":3}"), nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	op, result := call(context.Background(), client, "read", "id", "", "SELECT", nil)
	if !op.Success || !validSentinel(result, "sentinel", "run", "p") || len(op.Attempts) != 2 || op.Attempts[0].HTTPStatus != 503 || op.Attempts[0].Code != "not_ready" || op.ElapsedMS < op.Attempts[0].ElapsedMS+op.Attempts[1].ElapsedMS {
		t.Fatalf("op=%+v", op)
	}
	stats := aggregate([]operation{op}, "read", time.Second)
	if stats["http_attempts"] != 2 || stats["http_errors"] != 1 || stats["success"] != 1 {
		t.Fatalf("stats=%v", stats)
	}
}

type brokenBody struct{}

func (brokenBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (brokenBody) Close() error             { return nil }
func TestResponseBodyFailureIsUnknownOnce(t *testing.T) {
	c := cfg(t)
	var calls atomic.Int32
	client, err := newClient(c, fake(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return &http.Response{StatusCode: 200, Body: brokenBody{}, Header: make(http.Header)}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	op, _ := call(context.Background(), client, "write", "id", "p", "INSERT", nil)
	if calls.Load() != 1 || !op.Unknown || op.Success || op.Attempts[0].Error == "" {
		t.Fatalf("%+v", op)
	}
}

func TestInitRunVerifyAndLedger(t *testing.T) {
	c := cfg(t)
	c.Output = filepath.Join(t.TempDir(), "tenant", "phase")
	c.WritePercent = 100
	var mu sync.Mutex
	rows := map[string]string{}
	transport := fake(func(r *http.Request) (*http.Response, error) {
		time.Sleep(time.Millisecond)
		body := jsonBody(t, r)
		sql := body["sql"].(string)
		if r.URL.Path == "/execute" {
			if strings.HasPrefix(sql, "CREATE TABLE") {
				return response(200, "{\"slot\":1,\"status\":\"committed\",\"retry_through_slot\":100}"), nil
			}
			args := body["args"].([]any)
			id, payload := args[0].(string), args[2].(string)
			if body["request_id"] != id || args[1] != "run" {
				t.Fatalf("bad insert %v", body)
			}
			mu.Lock()
			rows[id] = payload
			mu.Unlock()
			return response(200, "{\"slot\":3,\"status\":\"committed\",\"rows_affected\":1,\"retry_through_slot\":100}"), nil
		}
		if body["consistency"] != "linearizable" {
			t.Fatal("local read")
		}
		var values [][]any
		for _, arg := range body["args"].([]any) {
			id := arg.(string)
			mu.Lock()
			payload, present := rows[id]
			mu.Unlock()
			if present {
				values = append(values, []any{id, payload})
			}
		}
		data, _ := json.Marshal(map[string]any{"columns": []string{"id", "payload"}, "rows": values, "applied_slot": 3})
		return response(200, string(data)), nil
	})
	initConfig := c
	initConfig.Mode = "init"
	initConfig.Output = filepath.Join(t.TempDir(), "init")
	if err := execute(context.Background(), initConfig, transport); err != nil {
		t.Fatal(err)
	}
	if err := execute(context.Background(), c, transport); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"ready.json", "started.json", "finished.json", "summary.json"} {
		if _, err := os.Stat(filepath.Join(c.Output, name)); err != nil {
			t.Fatal(err)
		}
	}
	ledger, err := os.ReadFile(filepath.Join(c.Output, "acks.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if len(ledger) == 0 {
		t.Fatal("no real fake ACKs")
	}
	v := cfg(t)
	v.Mode = "verify"
	v.ACKFiles = filepath.Join(c.Output, "acks.jsonl")
	v.OperationFiles = filepath.Join(c.Output, "operations.jsonl")
	if err := execute(context.Background(), v, transport); err != nil {
		t.Fatal(err)
	}
	var summary map[string]any
	data, err := os.ReadFile(filepath.Join(v.Output, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &summary); err != nil {
		t.Fatal(err)
	}
	if summary["mismatches"] != float64(0) || summary["ack_ids"].(float64) < 1 {
		t.Fatal(summary)
	}
}

func TestAllSubmittedUnknownIsNeverPromotedToACK(t *testing.T) {
	c := cfg(t)
	c.Mode = "verify"
	ledgerDir := t.TempDir()
	c.ACKFiles = filepath.Join(ledgerDir, "acks.jsonl")
	c.OperationFiles = filepath.Join(ledgerDir, "operations.jsonl")
	data, _ := json.Marshal(ack{"ack", "a", 3})
	if err := os.WriteFile(c.ACKFiles, append(data, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	var submitted bytes.Buffer
	for _, op := range []operation{
		{Kind: "write", ID: "ack", Payload: "a", Slot: 3, Success: true, Outcome: "ack"},
		{Kind: "write", ID: "unknown-present", Payload: "u", Unknown: true, Outcome: "commit_unknown"},
		{Kind: "write", ID: "unknown-absent", Payload: "v", Unknown: true, Outcome: "transport_unknown"},
		{Kind: "write", ID: "rejected", Payload: "r", Status: "rejected", Outcome: "rejected"},
	} {
		if err := json.NewEncoder(&submitted).Encode(op); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(c.OperationFiles, submitted.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	transport := fake(func(r *http.Request) (*http.Response, error) {
		body := jsonBody(t, r)
		var rows [][]any // Real SQL responses encode an empty row slice as null.
		for _, arg := range body["args"].([]any) {
			id := arg.(string)
			seen[id]++
			if id == "ack" {
				rows = append(rows, []any{id, "a"})
			}
			if id == "unknown-present" {
				rows = append(rows, []any{id, "u"})
			}
		}
		out, _ := json.Marshal(map[string]any{"columns": []string{"id", "payload"}, "rows": rows, "applied_slot": 3})
		return response(200, string(out)), nil
	})
	if err := execute(context.Background(), c, transport); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 4 {
		t.Fatal(seen)
	}
	out, err := os.ReadFile(filepath.Join(c.Output, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	var summary map[string]any
	if err := json.Unmarshal(out, &summary); err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]float64{"ack_ids": 1, "verified_ack_ids": 1, "submitted_ids": 4, "unknown_present_not_ack": 1, "unknown_absent_unresolved": 1, "mismatches": 0} {
		if summary[key] != want {
			t.Fatalf("%s got %v want %v", key, summary[key], want)
		}
	}
	acks, err := os.ReadFile(filepath.Join(c.Output, "acks.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if len(acks) != 0 {
		t.Fatal("verification manufactured new write ACKs")
	}
	readbacks, err := os.ReadFile(filepath.Join(c.Output, "submitted-readback.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if len(bytes.Split(bytes.TrimSpace(readbacks), []byte("\n"))) != 4 {
		t.Fatal("incomplete submitted readback")
	}
}

func TestACKLedgerMustMatchSubmitted(t *testing.T) {
	c := cfg(t)
	c.Mode = "verify"
	dir := t.TempDir()
	c.ACKFiles = filepath.Join(dir, "acks")
	c.OperationFiles = filepath.Join(dir, "ops")
	a, _ := json.Marshal(ack{"id", "p", 3})
	op, _ := json.Marshal(operation{Kind: "write", ID: "id", Payload: "different", Slot: 3, Success: true, Outcome: "ack"})
	if err := os.WriteFile(c.ACKFiles, a, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.OperationFiles, op, 0600); err != nil {
		t.Fatal(err)
	}
	if err := execute(context.Background(), c, fake(func(*http.Request) (*http.Response, error) { t.Fatal("invalid ledger reached HTTP"); return nil, nil })); err == nil {
		t.Fatal("ledger mismatch accepted")
	}
}

func TestUnknownNeverEntersLedger(t *testing.T) {
	c := cfg(t)
	c.WritePercent = 100
	transport := fake(func(*http.Request) (*http.Response, error) {
		time.Sleep(time.Millisecond)
		return response(503, "{\"code\":\"commit_unknown\"}"), nil
	})
	if err := execute(context.Background(), c, transport); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(c.Output, "acks.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if len(data) != 0 {
		t.Fatalf("fake ACK %s", data)
	}
	data, err = os.ReadFile(filepath.Join(c.Output, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	var summary struct {
		Write struct{ Attempts, Success, Errors, Unknown int }
	}
	if err := json.Unmarshal(data, &summary); err != nil {
		t.Fatal(err)
	}
	if summary.Write.Attempts < 1 || summary.Write.Success != 0 || summary.Write.Errors != summary.Write.Attempts || summary.Write.Unknown != summary.Write.Attempts {
		t.Fatal(summary)
	}
}

func TestVerifyRejectsMissingChangedStaleAndDuplicate(t *testing.T) {
	for _, kind := range []string{"missing", "changed", "stale", "duplicate", "empty"} {
		t.Run(kind, func(t *testing.T) {
			c := cfg(t)
			c.Mode = "verify"
			c.ACKFiles = filepath.Join(t.TempDir(), "acks.jsonl")
			var data bytes.Buffer
			if kind != "empty" {
				_ = json.NewEncoder(&data).Encode(ack{"id", "p", 3})
				if kind == "duplicate" {
					_ = json.NewEncoder(&data).Encode(ack{"id", "p", 3})
				}
			}
			if err := os.WriteFile(c.ACKFiles, data.Bytes(), 0600); err != nil {
				t.Fatal(err)
			}
			transport := fake(func(r *http.Request) (*http.Response, error) {
				body := jsonBody(t, r)
				if body["consistency"] != "linearizable" {
					t.Fatal(body)
				}
				out := map[string]any{"columns": []string{"id", "payload"}, "rows": [][]any{{"id", "p"}}, "applied_slot": 3}
				switch kind {
				case "missing":
					out["rows"] = [][]any{}
				case "changed":
					out["rows"] = [][]any{{"id", "changed"}}
				case "stale":
					out["applied_slot"] = 2
				}
				raw, _ := json.Marshal(out)
				return response(200, string(raw)), nil
			})
			if err := execute(context.Background(), c, transport); err == nil {
				t.Fatal("invalid readback passed")
			}
			if _, err := os.Stat(filepath.Join(c.Output, "finished.json")); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("invalid verification marked finished")
			}
		})
	}
}

func TestStartBarrierAndUniqueOutput(t *testing.T) {
	c := cfg(t)
	c.StartFile = filepath.Join(t.TempDir(), "start")
	c.WritePercent = 100
	var calls atomic.Int32
	transport := fake(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		time.Sleep(time.Millisecond)
		return response(200, "{\"slot\":3,\"status\":\"committed\",\"rows_affected\":1,\"retry_through_slot\":9}"), nil
	})
	done := make(chan error, 1)
	go func() { done <- execute(context.Background(), c, transport) }()
	deadline := time.After(time.Second)
	for {
		if _, err := os.Stat(filepath.Join(c.Output, "ready.json")); err == nil {
			break
		}
		select {
		case <-deadline:
			t.Fatal("ready deadline")
		case <-time.After(time.Millisecond):
		}
	}
	if calls.Load() != 0 {
		t.Fatal("load before start")
	}
	if err := os.WriteFile(c.StartFile, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if calls.Load() == 0 {
		t.Fatal("no load after start")
	}
	if err := execute(context.Background(), c, transport); err == nil {
		t.Fatal("existing output overwritten")
	}
}

func TestIdentityPercentilesAndCLI(t *testing.T) {
	c := cfg(t)
	writes := 0
	for n := uint64(1); n <= 100; n++ {
		_, _, write := identity(c, n)
		if write {
			writes++
		}
	}
	if writes == 0 || writes == 100 {
		t.Fatal("fixed seed does not exercise both workload kinds")
	}
	id, payload, write := identity(c, 7)
	id2, payload2, write2 := identity(c, 7)
	if id != id2 || payload != payload2 || write != write2 || id == "" || payload == "" {
		t.Fatal("nondeterministic workload")
	}
	p := distribution([]float64{4, 1, 3, 2})
	if p["p50_ms"] != 2 || p["p95_ms"] != 4 || p["p99_ms"] != 4 || p["max_ms"] != 4 {
		t.Fatal(p)
	}
	for _, args := range [][]string{
		{}, {"run"}, {"run", "--urls", "http://x", "--output", "x", "--run-id", "r", "--phase", "bad/name"},
		{"verify", "--urls", "http://x", "--output", "x"},
		{"run", "--urls", "http://x", "--output", "x", "--run-id", "r", "--phase", "p", "--duration", "0"},
	} {
		if _, err := parse(args); err == nil {
			t.Fatal(args)
		}
	}
}
