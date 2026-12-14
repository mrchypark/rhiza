package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestExperimentalQueryBatchSDKCodecAndStrong(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/sql/query-batch" || r.Header.Get("Authorization") != "Bearer private" {
			t.Errorf("wrong request")
		}
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), `"9007199254740993"`) || !strings.Contains(string(body), `"type":"bytes"`) || strings.Contains(string(body), "consistency") {
			t.Errorf("request=%s", body)
		}
		_, _ = io.WriteString(w, `{"results":[{"columns":["a","b","c"],"rows":[[{"type":"int64","value":"9007199254740993"},{"type":"bytes","value":"AP8="},{"type":"null"}]]},{"columns":["n"],"rows":null}],"applied_slot":17,"consensus_tip":19}`)
	}))
	t.Cleanup(s.Close)
	c, err := NewManagedBearer([]string{s.URL}, "private", nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	result, err := c.QueryBatch(context.Background(), []network.QueryRequest{{SQL: "SELECT ?,?,?", Args: []any{int64(9007199254740993), []byte{0, 255}, nil}, Consistency: "linearizable"}, {SQL: "SELECT 1 WHERE 0"}})
	if err != nil || len(result) != 2 || result[0].AppliedSlot != 17 || result[1].AppliedSlot != 17 || result[1].ConsensusTip != 19 || !reflect.DeepEqual(result[0].Rows[0], []any{int64(9007199254740993), []byte{0, 255}, nil}) {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if _, err := c.QueryBatch(context.Background(), []network.QueryRequest{{SQL: "SELECT 1", Consistency: "local"}}); err == nil {
		t.Fatal("local accepted")
	}
	if calls.Load() != 1 {
		t.Fatal("local request sent")
	}
}

func TestExperimentalQueryBatchNoRetryAndMalformedResponses(t *testing.T) {
	var first, second atomic.Int32
	status := atomic.Int32{}
	status.Store(503)
	response := atomic.Value{}
	response.Store(`{}`)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		first.Add(1)
		w.WriteHeader(int(status.Load()))
		fmt.Fprint(w, response.Load().(string))
	}))
	defer s.Close()
	fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { second.Add(1); w.WriteHeader(200) }))
	defer fallback.Close()
	c, err := New([]string{s.URL, fallback.URL}, nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	q := []network.QueryRequest{{SQL: "SELECT 1"}}
	if result, err := c.QueryBatch(context.Background(), q); result != nil || !errors.Is(err, ErrReadUnavailable) {
		t.Fatalf("result=%v err=%v", result, err)
	}
	if first.Load() != 1 || second.Load() != 0 {
		t.Fatalf("requests %d %d", first.Load(), second.Load())
	}
	status.Store(200)
	for _, body := range []string{
		`{"results":[],"applied_slot":1,"consensus_tip":1}`,
		`{"results":[{"columns":["x"],"rows":[[{"type":"int64","value":"1"},{"type":"null"}]]}],"applied_slot":1,"consensus_tip":1}`,
		`{"results":[{"columns":["x"],"rows":null}],"applied_slot":1,"applied_slot":2,"consensus_tip":1}`,
		`{"results":[{"columns":["x"],"rows":null}],"Applied_Slot":1,"consensus_tip":1}`,
		`{"results":[{"columns":["x"]}],"applied_slot":1,"consensus_tip":1}`,
	} {
		response.Store(body)
		if result, err := c.QueryBatch(context.Background(), q); err == nil || result != nil {
			t.Fatalf("accepted malformed %s: %v", body, err)
		}
	}
	if second.Load() != 0 {
		t.Fatal("unexpected endpoint failover")
	}
}

func TestExperimentalQueryBatchMultipleNinetyCheckChunks(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Count(string(body), `"type":"int64"`) != 90 {
			t.Errorf("expected 90 distinct encoded values")
		}
		_, _ = io.WriteString(w, `{"results":[{"columns":["allowed"],"rows":[[{"type":"int64","value":"1"}]]},{"columns":["allowed"],"rows":[[{"type":"int64","value":"1"}]]}],"applied_slot":2,"consensus_tip":2}`)
	}))
	defer s.Close()
	c, err := New([]string{s.URL}, nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	args := make([]any, 90)
	for i := range args {
		args[i] = int64(i)
	}
	sql := "SELECT 1 WHERE 1 IN (" + strings.TrimRight(strings.Repeat("?,", 90), ",") + ")"
	got, err := c.QueryBatch(context.Background(), []network.QueryRequest{{SQL: sql, Args: args}, {SQL: sql, Args: args}})
	if err != nil || len(got) != 2 || got[0].AppliedSlot != got[1].AppliedSlot {
		t.Fatalf("result=%v err=%v", got, err)
	}
}

func TestExperimentalQueryBatchCancellationAndLimit(t *testing.T) {
	started := make(chan struct{})
	done := make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
		case <-done:
		}
	}))
	defer s.Close()
	defer close(done)
	c, err := New([]string{s.URL}, nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := c.QueryBatch(context.Background(), make([]network.QueryRequest, 65)); err == nil || got != nil {
		t.Fatal("oversized batch accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	type outcome struct {
		result []network.QueryResponse
		err    error
	}
	result := make(chan outcome, 1)
	go func() { r, e := c.QueryBatch(ctx, []network.QueryRequest{{SQL: "SELECT 1"}}); result <- outcome{r, e} }()
	<-started
	cancel()
	select {
	case got := <-result:
		if got.result != nil || !errors.Is(got.err, context.Canceled) {
			t.Fatalf("got=%v err=%v", got.result, got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation did not complete")
	}
}

func TestExperimentalQueryBatchTypedDictionary(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var wire struct {
			Values  []v1Cell
			Queries []struct{ Args []int }
		}
		if err := json.NewDecoder(r.Body).Decode(&wire); err != nil {
			t.Error(err)
			return
		}
		want := []int{0, 0, 0, 1, 2, 3, 4, 4, 5, 6, 7}
		if len(wire.Values) != 8 || len(wire.Queries) != 2 || !reflect.DeepEqual(wire.Queries[0].Args, want) || !reflect.DeepEqual(wire.Queries[1].Args, []int{4, 3, 0}) {
			t.Errorf("dictionary=%+v", wire)
		}
		_, _ = io.WriteString(w, "{\"results\":[{\"columns\":[],\"rows\":null},{\"columns\":[],\"rows\":null}],\"applied_slot\":1,\"consensus_tip\":1}")
	}))
	defer s.Close()
	c, err := New([]string{s.URL}, nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	args := []any{0, int64(0), uint8(0), float64(0), math.Copysign(0, -1), "0", []byte("0"), []byte("0"), false, nil, ""}
	if _, err := c.QueryBatch(t.Context(), []network.QueryRequest{
		{SQL: "SELECT ?,?,?,?,?,?,?,?,?,?,?", Args: args}, {SQL: "SELECT ?,?,?", Args: []any{[]byte("0"), "0", 0}},
	}); err != nil {
		t.Fatal(err)
	}
}

func TestExperimentalQueryBatchArgumentBudget(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer s.Close()
	c, err := New([]string{s.URL}, nil, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var batch []network.QueryRequest
	for left := materializer.ExperimentalBatchArgLimit; left > 0; {
		count := min(left, materializer.MaxSQLArgs)
		batch = append(batch, network.QueryRequest{SQL: "SELECT 1 WHERE 1 IN (" + strings.Repeat("?,", count-1) + "?)", Args: make([]any, count)})
		left -= count
	}
	if _, err := c.QueryBatch(t.Context(), batch); !errors.Is(err, ErrReadRejected) {
		t.Fatalf("at limit: %v", err)
	}
	batch = append(batch, network.QueryRequest{SQL: "SELECT ?", Args: []any{nil}})
	large := strings.Repeat("v", materializer.MaxCellBytes)
	for _, bad := range [][]network.QueryRequest{
		batch,
		{{SQL: "SELECT ?", Args: make([]any, materializer.MaxSQLArgs+1)}},
		{{SQL: "SELECT ?,?,?", Args: []any{large, []byte(large), "x"}}},
		{{SQL: strings.Repeat("x", materializer.MaxSQLBytes)}, {SQL: "x"}},
	} {
		if _, err := c.QueryBatch(t.Context(), bad); err == nil {
			t.Fatal("accepted over-budget batch")
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("sent %d requests", calls.Load())
	}
}
