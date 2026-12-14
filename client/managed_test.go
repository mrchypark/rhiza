package client

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

type authTransport struct{ base *http.Transport }

func (a *authTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer test-token")
	return a.base.RoundTrip(r)
}
func (a *authTransport) CloseIdleConnections() { a.base.CloseIdleConnections() }

func TestManagedReferenceRoutesAndRecovery(t *testing.T) {
	var calls []string
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer test-token" || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("unexpected request: %s %s headers=%v", r.Method, r.URL.Path, r.Header)
		}
		calls = append(calls, r.URL.Path)
		body, _ := io.ReadAll(r.Body)
		switch r.URL.Path {
		case "/query":
			if string(body) != `{"sql":"SELECT ?","args":[9223372036854775807],"consistency":"local"}` {
				t.Errorf("query body %s", body)
			}
			io.WriteString(w, `{"columns":["value"],"rows":[[9223372036854775807]],"applied_slot":1,"consensus_tip":1}`)
		case "/execute":
			if !strings.Contains(string(body), `"request_id":"id-1"`) {
				t.Errorf("execute body %s", body)
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/v1/sql/recover":
			var selector map[string]string
			if err := json.Unmarshal(body, &selector); err != nil || len(selector) != 2 || selector["kind"] != "sql" || selector["request_id"] != "id-1" {
				t.Errorf("selector %s: %v", body, err)
			}
			io.WriteString(w, `{"slot":1,"status":"committed","retry_through_slot":65537}`)
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
		}
	}))
	defer s.Close()
	base := &http.Transport{}
	defer base.CloseIdleConnections()
	transport := &http.Client{Transport: &authTransport{base: base}}
	c, err := New([]string{s.URL}, transport, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	response, err := c.Read(context.Background(), "/query", []byte(`{"sql":"SELECT ?","args":[9223372036854775807],"consistency":"local"}`))
	if err != nil || !strings.Contains(string(response.Body), "9223372036854775807") {
		t.Fatalf("query: %+v %v", response, err)
	}
	response, err = c.Mutate(context.Background(), "/execute", []byte(`{"request_id":"id-1","sql":"INSERT INTO t VALUES (1)"}`))
	if !errors.Is(err, ErrOutcomeUnknown) || response.StatusCode != 503 {
		t.Fatalf("execute: %+v %v", response, err)
	}
	recovered, err := c.RecoverManagedSQL(context.Background(), "id-1")
	if err != nil || recovered.Status != "committed" {
		t.Fatalf("recover: %+v %v", recovered, err)
	}
	if strings.Join(calls, ",") != "/query,/execute,/v1/sql/recover" {
		t.Fatalf("calls: %v", calls)
	}
}

func TestManagedTypedWireFidelity(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		switch r.URL.Path {
		case "/query":
			if !strings.Contains(string(body), `9223372036854775807`) || !strings.Contains(string(body), `"consistency":"linearizable"`) {
				t.Errorf("query wire %s", body)
			}
			io.WriteString(w, `{"columns":["a","b"],"rows":[[9223372036854775807,null]],"applied_slot":7,"consensus_tip":8}`)
		case "/execute":
			if !strings.Contains(string(body), `"expected_rows_affected":1`) || !strings.Contains(string(body), `"want_rows":true`) || !strings.Contains(string(body), `9223372036854775807`) {
				t.Errorf("execute wire %s", body)
			}
			io.WriteString(w, `{"slot":7,"status":"committed","retry_through_slot":65543,"rows_affected":1,"last_insert_id":9223372036854775807,"applied":true,"statements":[{"rows_affected":1,"columns":["id"],"rows":[[9223372036854775807,null]]}]}`)
		default:
			t.Errorf("unexpected %s", r.URL.Path)
		}
	}))
	defer s.Close()
	c, err := NewManagedExactNumbers([]string{s.URL}, nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	q, err := c.LegacyQuery(context.Background(), network.QueryRequest{SQL: "SELECT ?", Args: []any{int64(9223372036854775807)}, Consistency: "linearizable"})
	if err != nil || q.AppliedSlot != 7 || q.ConsensusTip != 8 || q.Rows[0][0] != int64(9223372036854775807) || q.Rows[0][1] != nil {
		t.Fatalf("query=%+v err=%v", q, err)
	}
	one := int64(1)
	e, err := c.LegacyExecute(context.Background(), network.ExecuteRequest{RequestID: "x", Statements: []types.SQLStatement{{SQL: "INSERT RETURNING id", Args: []any{int64(9223372036854775807)}, WantRows: true, ExpectedRowsAffected: &one}}})
	if err != nil || e.Slot != 7 || e.RetryThroughSlot != 65543 || !e.Applied || e.LastInsertID != 9223372036854775807 || e.Statements[0].RowsAffected != 1 || e.Statements[0].Rows[0][0] != int64(9223372036854775807) {
		t.Fatalf("execute=%+v err=%v", e, err)
	}
	old, _ := New([]string{s.URL}, nil, time.Second)
	if _, err := old.LegacyQuery(context.Background(), network.QueryRequest{Args: []any{int64(1)}}); err == nil {
		t.Fatal("old decoder accepted integer")
	}
}

func TestManagedMigrationUncertaintyAndPlan(t *testing.T) {
	var count atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		if r.URL.Path != "/v1/sql/migrate" {
			t.Errorf("unexpected migration route %s", r.URL.Path)
		}
		var plan struct {
			Migrations []types.Migration `json:"migrations"`
		}
		if err := json.NewDecoder(r.Body).Decode(&plan); err != nil || len(plan.Migrations) != 9 || plan.Migrations[8].Version != 9 {
			t.Errorf("plan=%+v err=%v", plan, err)
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer s.Close()
	c, _ := New([]string{s.URL}, nil, time.Second)
	plan := make([]types.Migration, 9)
	for i := range plan {
		plan[i] = types.Migration{Version: int64(i + 1), Name: "schema", Statements: []types.SQLStatement{{SQL: "SELECT 1"}}}
	}
	err := c.Migrate(context.Background(), plan)
	var unknown *MigrationOutcomeUnknownError
	if !errors.Is(err, ErrOutcomeUnknown) || !errors.As(err, &unknown) || unknown.StatusCode != 503 || count.Load() != 1 {
		t.Fatalf("err=%v count=%d", err, count.Load())
	}
}

func TestSQLOnlyMigrationDoesNotFallback(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/sql/migrate" {
			t.Errorf("unexpected fallback route %s", r.URL.Path)
		}
		http.NotFound(w, r)
	}))
	defer s.Close()
	c, err := NewManagedBearer([]string{s.URL}, "sql-token", nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var unknown *MigrationOutcomeUnknownError
	if err := c.Migrate(context.Background(), nil); !errors.As(err, &unknown) || unknown.StatusCode != 404 || calls.Load() != 1 {
		t.Fatalf("err=%v calls=%d", err, calls.Load())
	}
}

func TestManagedMigrationSuccessAndCancellation(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer s.Close()
	c, _ := New([]string{s.URL}, nil, time.Second)
	if err := c.Migrate(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := c.Migrate(ctx, nil)
	if !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, context.Canceled) || calls.Load() != 1 {
		t.Fatalf("err=%v calls=%d", err, calls.Load())
	}
}

func TestUncertainWriteClosesIdleConnectionForNextRequest(t *testing.T) {
	var connections, writes, reads atomic.Int32
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Errorf("missing authentication")
		}
		if r.URL.Path == "/execute" {
			writes.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		reads.Add(1)
		io.WriteString(w, `{"columns":[],"rows":[],"applied_slot":1,"consensus_tip":1}`)
	}))
	s.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	s.Start()
	defer s.Close()
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	c, err := NewManagedBearer([]string{s.URL}, "test-token", transport, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Mutate(context.Background(), "/execute", []byte(`{"request_id":"old"}`)); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatal(err)
	}
	if _, err := c.Read(context.Background(), "/query", []byte(`{"sql":"SELECT 1"}`)); err != nil {
		t.Fatal(err)
	}
	if writes.Load() != 1 || reads.Load() != 1 || connections.Load() != 2 {
		t.Fatalf("writes=%d reads=%d connections=%d", writes.Load(), reads.Load(), connections.Load())
	}
}

func TestManagedRejectsTransportWithoutReset(t *testing.T) {
	var calls atomic.Int32
	transport := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) { calls.Add(1); return nil, errors.New("unexpected") })}
	c, err := New([]string{"http://example.invalid"}, transport, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Mutate(context.Background(), "/execute", nil); err == nil || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("mutation error=%v", err)
	}
	if _, err := c.Query(context.Background(), network.QueryRequest{}); err == nil {
		t.Fatal("query accepted non-resettable transport")
	}
	if err := c.Migrate(context.Background(), nil); err == nil {
		t.Fatal("migration accepted non-resettable transport")
	}
	if _, err := c.RecoverManagedSQL(context.Background(), "x"); err == nil || calls.Load() != 0 {
		t.Fatalf("err=%v calls=%d", err, calls.Load())
	}
}

func TestManagedNumericResultDecoding(t *testing.T) {
	rows := [][]any{{json.Number("-9223372036854775808"), json.Number("1.25"), nil, "AQI="}}
	if err := normalizeManagedRows(rows); err != nil {
		t.Fatal(err)
	}
	if rows[0][0] != int64(-9223372036854775808) || rows[0][1] != float64(1.25) || rows[0][2] != nil || rows[0][3] != "AQI=" {
		t.Fatalf("rows=%v", rows)
	}
	if err := normalizeManagedRows([][]any{{json.Number("9223372036854775808")}}); err == nil {
		t.Fatal("out-of-range integer accepted")
	}
}

func TestManagedRecoveryFailureDoesNotRetry(t *testing.T) {
	var first, second atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { first.Add(1); http.Error(w, "unavailable", 503) }))
	defer a.Close()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { second.Add(1) }))
	defer b.Close()
	c, err := New([]string{a.URL, b.URL}, nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	response, err := c.RecoverManagedSQL(context.Background(), "id")
	if !errors.Is(err, ErrOutcomeUnknown) || first.Load() != 1 || second.Load() != 0 {
		t.Fatalf("response=%+v err=%v first=%d second=%d", response, err, first.Load(), second.Load())
	}
	if _, err := c.RecoverManagedSQL(context.Background(), ""); err == nil || second.Load() != 0 {
		t.Fatal("empty ID must be rejected locally")
	}
}
