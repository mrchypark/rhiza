package client

import (
	"context"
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

	"github.com/mrchypark/rhiza/internal/batchwire"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
)

func readBatchRequest(t *testing.T, r *http.Request) []network.ExperimentalBatchQuery {
	t.Helper()
	if r.Header.Get("Content-Type") != batchwire.ContentType || r.Header.Get("Accept") != batchwire.ContentType {
		t.Error("wrong batch media type")
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		t.Error(err)
		return nil
	}
	q, err := batchwire.DecodeRequest(r.Context(), body)
	if err != nil {
		t.Error(err)
	}
	return q
}

func encodedBatch(t *testing.T, results ...network.ExperimentalBatchResult) []byte {
	t.Helper()
	body, err := batchwire.EncodeResponse(t.Context(), network.ExperimentalQueryBatchResponse{Results: results, AppliedSlot: 17, ConsensusTip: 19})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func TestExperimentalQueryBatchSDKCodecAndStrong(t *testing.T) {
	reply := encodedBatch(t, network.ExperimentalBatchResult{Columns: []string{"a", "b", "c"}, Rows: [][]any{{int64(9007199254740993), []byte{0, 255}, nil}}}, network.ExperimentalBatchResult{Columns: []string{"n"}})
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/sql/query-batch" || r.Header.Get("Authorization") != "Bearer private" {
			t.Errorf("wrong request")
		}
		q := readBatchRequest(t, r)
		if len(q) != 2 || !reflect.DeepEqual(q[0].Args, []any{int64(9007199254740993), []byte{0, 255}, nil}) {
			t.Errorf("request=%v", q)
		}
		w.Header().Set("Content-Type", batchwire.ContentType)
		_, _ = w.Write(reply)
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
	type response struct {
		status int
		media  string
		body   []byte
	}
	var current atomic.Value
	current.Store(response{503, "text/plain", nil})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		first.Add(1)
		reply := current.Load().(response)
		w.Header().Set("Content-Type", reply.media)
		w.WriteHeader(reply.status)
		_, _ = w.Write(reply.body)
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
	item := network.ExperimentalBatchResult{Columns: []string{"n"}}
	valid := encodedBatch(t, item)
	for _, reply := range []response{
		{200, "application/json", valid},
		{200, batchwire.ContentType, []byte("{}")},
		{200, batchwire.ContentType, valid[:len(valid)-1]},
		{200, batchwire.ContentType, append(valid, 0)},
		{200, batchwire.ContentType, encodedBatch(t, item, item)},
		{408, "text/plain", nil},
		{403, "text/plain", nil},
	} {
		current.Store(reply)
		before := first.Load()
		result, err := c.QueryBatch(t.Context(), q)
		if err == nil || result != nil || first.Load() != before+1 || reply.status == 408 && !errors.Is(err, ErrReadUnavailable) || reply.status == 403 && !errors.Is(err, ErrReadRejected) {
			t.Fatalf("unexpected response handling: HTTP %d result=%v err=%v", reply.status, result, err)
		}
	}
	if second.Load() != 0 {
		t.Fatal("unexpected endpoint failover")
	}
}

func TestExperimentalQueryBatchMultipleNinetyCheckChunks(t *testing.T) {
	args := make([]any, 90)
	for i := range args {
		args[i] = int64(i)
	}
	item := network.ExperimentalBatchResult{Columns: []string{"allowed"}, Rows: [][]any{{int64(1)}}}
	reply := encodedBatch(t, item, item)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := readBatchRequest(t, r)
		if len(q) != 2 || !reflect.DeepEqual(q[0].Args, args) || !reflect.DeepEqual(q[1].Args, args) {
			t.Error("lost shared arguments")
		}
		w.Header().Set("Content-Type", batchwire.ContentType)
		_, _ = w.Write(reply)
	}))
	defer s.Close()
	c, err := New([]string{s.URL}, nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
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
	item := network.ExperimentalBatchResult{Columns: []string{"n"}}
	reply := encodedBatch(t, item, item)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := readBatchRequest(t, r)
		want := []any{int64(0), int64(0), int64(0), float64(0), math.Copysign(0, -1), "0", []byte("0"), []byte("0"), false, nil, ""}
		if len(q) != 2 || !reflect.DeepEqual(q[0].Args, want) || !reflect.DeepEqual(q[1].Args, []any{[]byte("0"), "0", int64(0)}) || math.Signbit(q[0].Args[3].(float64)) || !math.Signbit(q[0].Args[4].(float64)) {
			t.Errorf("wrong typed arguments: %#v", q)
		}
		w.Header().Set("Content-Type", batchwire.ContentType)
		_, _ = w.Write(reply)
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
