package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

var _ interface {
	Query(context.Context, network.QueryRequest) (network.QueryResponse, error)
	Execute(context.Context, network.ExecuteRequest) (network.ExecuteResponse, error)
	Migrate(context.Context, []types.Migration) error
	Close() error
} = (*Client)(nil)

func TestV1CellsRoundTripAndRejectInvalid(t *testing.T) {
	values := []any{nil, int64(math.MinInt64), int64(math.MaxInt64), uint64(math.MaxInt64), []byte{1, 2, 3}, "AQID", true, float64(1.25)}
	for _, value := range values {
		encoded, err := json.Marshal(v1Cell{value})
		if err != nil {
			t.Fatal(err)
		}
		var decoded v1Cell
		if err := json.Unmarshal(encoded, &decoded); err != nil {
			t.Fatal(err)
		}
		want := value
		if u, ok := value.(uint64); ok {
			want = int64(u)
		}
		if !reflect.DeepEqual(decoded.value, want) {
			t.Fatalf("%s: got %#v want %#v", encoded, decoded.value, want)
		}
	}
	for _, value := range []any{uint64(math.MaxInt64) + 1, math.Inf(1), math.NaN()} {
		if _, err := json.Marshal(v1Cell{value}); err == nil {
			t.Fatalf("accepted %v", value)
		}
	}
	for _, raw := range []string{`{"type":"int64","value":"01"}`, `{"type":"int64","value":"-0"}`, `{"type":"int64","value":"9223372036854775808"}`, `{"type":"bytes","value":"AQI"}`, `{"type":"null","value":null}`, `{"type":"text","value":"x","value":"y"}`, `{"type":"text","value":"x","other":1}`, `{"type":"float","value":1e999}`, `{"type":"real","value":1.5}`, `{"type":"boolean","value":true}`, `{"type":"unknown","value":1}`} {
		var v v1Cell
		if err := json.Unmarshal([]byte(raw), &v); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
}

func TestV1WireQueryAndExecute(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Errorf("missing auth")
		}
		body, _ := io.ReadAll(r.Body)
		if !bytes.Contains(body, []byte(`{"type":"int64","value":"9007199254740993"}`)) || !bytes.Contains(body, []byte(`{"type":"bytes","value":"AQID"}`)) {
			t.Errorf("body=%s", body)
		}
		if !bytes.Contains(body, []byte(`{"type":"bool","value":true}`)) || !bytes.Contains(body, []byte(`{"type":"float","value":1.5}`)) {
			t.Errorf("incorrect bool/float encoding: %s", body)
		}
		switch r.URL.Path {
		case "/v1/sql/query":
			if !bytes.Contains(body, []byte(`"consistency":"linearizable"`)) {
				t.Errorf("consistency missing: %s", body)
			}
			io.WriteString(w, `{"columns":["i","b","n","s","r","z"],"rows":[[{"type":"int64","value":"9007199254740993"},{"type":"bytes","value":"AQID"},{"type":"null"},{"type":"text","value":"AQID"},{"type":"float","value":1.5},{"type":"bool","value":true}]],"applied_slot":7,"consensus_tip":8}`)
		case "/v1/sql/execute":
			if !bytes.Contains(body, []byte(`"expected_rows_affected":1`)) || !bytes.Contains(body, []byte(`"want_rows":true`)) {
				t.Errorf("statement fields missing: %s", body)
			}
			io.WriteString(w, `{"slot":7,"status":"committed","retry_through_slot":65543,"applied":true,"statements":[{"rows_affected":1,"rows":[[{"type":"int64","value":"9007199254740993"}]]}]}`)
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
		}
	}))
	defer s.Close()
	c, err := NewManagedBearer([]string{s.URL}, "test-token", nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	args := []any{int64(9007199254740993), []byte{1, 2, 3}, true, float64(1.5)}
	q, err := c.Query(context.Background(), network.QueryRequest{SQL: "SELECT ?,?", Args: args, Consistency: "linearizable"})
	if err != nil {
		t.Fatal(err)
	}
	if q.AppliedSlot != 7 || q.ConsensusTip != 8 || !reflect.DeepEqual(q.Rows[0], []any{int64(9007199254740993), []byte{1, 2, 3}, nil, "AQID", float64(1.5), true}) {
		t.Fatalf("query=%+v", q)
	}
	one := int64(1)
	e, err := c.Execute(context.Background(), network.ExecuteRequest{RequestID: "id", Statements: []types.SQLStatement{{SQL: "INSERT RETURNING x", Args: args, WantRows: true, ExpectedRowsAffected: &one}}})
	if err != nil || e.Slot != 7 || !e.Applied || e.Statements[0].RowsAffected != 1 || e.Statements[0].Rows[0][0] != int64(9007199254740993) {
		t.Fatalf("response=%+v err=%v", e, err)
	}
	if calls.Load() != 2 {
		t.Fatalf("calls=%d", calls.Load())
	}
}

func TestV1MutationMalformedResponseIsUnknownAndNotRetried(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		io.WriteString(w, `{"slot":1,"status":"committed","retry_through_slot":2,"statements":[{"rows":[[{"type":"int64","value":"01"}]]}]}`)
	}))
	defer s.Close()
	c, _ := NewManagedBearer([]string{s.URL}, "test-token", nil, time.Second)
	defer c.Close()
	_, err := c.Execute(context.Background(), network.ExecuteRequest{RequestID: "id", SQL: "SELECT 1"})
	if !errors.Is(err, ErrOutcomeUnknown) || calls.Load() != 1 {
		t.Fatalf("err=%v calls=%d", err, calls.Load())
	}
	_, err = c.Query(context.Background(), network.QueryRequest{SQL: strings.Repeat("x", network.MaxRequestBodyBytes+1)})
	if err == nil || calls.Load() != 1 {
		t.Fatalf("large request err=%v calls=%d", err, calls.Load())
	}
}
