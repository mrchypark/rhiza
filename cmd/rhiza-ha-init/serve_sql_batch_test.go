package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/client"
	"github.com/mrchypark/rhiza/internal/batchwire"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
)

type batchFixture struct {
	calls atomic.Int32
	fail  atomic.Bool
}

func batchRequest(t *testing.T, queries ...network.QueryRequest) []byte {
	t.Helper()
	body, err := batchwire.EncodeRequest(t.Context(), queries)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func TestExperimentalBatchTotalReferences(t *testing.T) {
	var queries []network.QueryRequest
	for left := materializer.ExperimentalBatchArgLimit; left > 0; {
		n := min(left, materializer.MaxSQLArgs)
		queries = append(queries, network.QueryRequest{SQL: "SELECT 1 WHERE 1 IN (" + strings.Repeat("?,", n-1) + "?)", Args: make([]any, n)})
		left -= n
	}
	r := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(batchRequest(t, queries...)))
	r.Header.Set("Content-Type", batchwire.ContentType)
	got, err := decodeSQLBatch(httptest.NewRecorder(), r)
	total := 0
	for _, q := range got {
		total += len(q.Args)
	}
	if err != nil || total != materializer.ExperimentalBatchArgLimit {
		t.Fatalf("args=%d err=%v", total, err)
	}
}

func (f *batchFixture) ExperimentalQueryBatch(_ context.Context, q []managedsql.ExperimentalBatchQuery) (managedsql.ExperimentalQueryBatchResponse, error) {
	f.calls.Add(1)
	if f.fail.Load() {
		return managedsql.ExperimentalQueryBatchResponse{Results: []managedsql.ExperimentalBatchResult{{Columns: []string{"leak"}}}}, errors.New("failed")
	}
	if len(q) != 2 || q[0].Args[0] != int64(9007199254740993) {
		return managedsql.ExperimentalQueryBatchResponse{}, errors.New("wrong request")
	}
	return managedsql.ExperimentalQueryBatchResponse{Results: []managedsql.ExperimentalBatchResult{{Columns: []string{"v"}, Rows: [][]any{{q[0].Args[0]}}}, {Columns: []string{"b"}, Rows: [][]any{{[]byte{0, 255}}}}}, AppliedSlot: 3, ConsensusTip: 4}, nil
}
func TestExperimentalBatchHandlerSDK(t *testing.T) {
	fixture := &batchFixture{}
	handler := managedSQLBatchV1Handler(fixture)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer private" {
			http.Error(w, "unauthorized", 401)
			return
		}
		handler(w, r)
	}))
	defer s.Close()
	c, err := client.NewManagedBearer([]string{s.URL}, "private", nil, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got, err := c.QueryBatch(context.Background(), []network.QueryRequest{{SQL: "SELECT ?", Args: []any{int64(9007199254740993)}}, {SQL: "SELECT x'00ff'"}})
	if err != nil || len(got) != 2 || got[0].Rows[0][0] != int64(9007199254740993) || string(got[1].Rows[0][0].([]byte)) != string([]byte{0, 255}) || got[1].AppliedSlot != 3 {
		t.Fatalf("got=%+v err=%v", got, err)
	}
	// A single binary cell fits the input budget but exceeds the ordinary
	// 1 MiB HTTP limit with framing. Exercise the real SDK transport.
	large := make([]byte, materializer.MaxCellBytes)
	if _, err := c.QueryBatch(t.Context(), []network.QueryRequest{
		{SQL: "SELECT ?", Args: []any{int64(9007199254740993)}},
		{SQL: "SELECT ?", Args: []any{large}},
	}); err != nil {
		t.Fatal(err)
	}
	fixture.fail.Store(true)
	if got, err := c.QueryBatch(context.Background(), []network.QueryRequest{{SQL: "SELECT ?", Args: []any{int64(9007199254740993)}}, {SQL: "SELECT 1"}}); err == nil || got != nil {
		t.Fatalf("partial result=%v err=%v", got, err)
	}
}
func TestExperimentalBatchHandlerStrictRequests(t *testing.T) {
	f := &batchFixture{}
	valid := batchRequest(t, network.QueryRequest{SQL: "SELECT 1"})
	for _, tc := range []struct {
		media string
		body  []byte
	}{
		{"", valid},
		{"application/json", valid},
		{batchwire.ContentType, []byte("{}")},
		{batchwire.ContentType, valid[:len(valid)-1]},
		{batchwire.ContentType, append(valid, 0)},
	} {
		r := httptest.NewRequest(http.MethodPost, "/v1/sql/query-batch", bytes.NewReader(tc.body))
		r.Header.Set("Content-Type", tc.media)
		w := httptest.NewRecorder()
		managedSQLBatchV1Handler(f)(w, r)
		if w.Code != http.StatusBadRequest {
			t.Errorf("media=%s status=%d", tc.media, w.Code)
		}
	}
	if f.calls.Load() != 0 {
		t.Fatal("invalid request reached host")
	}
	r := httptest.NewRequest(http.MethodGet, "/v1/sql/query-batch", nil)
	w := httptest.NewRecorder()
	managedSQLBatchV1Handler(f)(w, r)
	if w.Code != http.StatusMethodNotAllowed {
		t.Fatal(w.Code)
	}
}
func TestExperimentalBatchRealHostWithoutGuardFailsClosed(t *testing.T) {
	host, _, _, _, _ := managedHTTPQuorum(t)
	s := httptest.NewServer(managedSQLBatchV1Handler(host))
	defer s.Close()
	request := batchRequest(t, network.QueryRequest{SQL: "SELECT 1"})
	r, err := http.Post(s.URL, batchwire.ContentType, bytes.NewReader(request))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	body, _ := io.ReadAll(r.Body)
	if r.StatusCode != http.StatusServiceUnavailable || r.Header.Get("Content-Type") == batchwire.ContentType || strings.Contains(string(body), "results") {
		t.Fatalf("status=%d body=%s", r.StatusCode, body)
	}
}

func TestExperimentalBatchWireLimit(t *testing.T) {
	const limit = batchwire.MaxRequestBytes
	body := bytes.NewReader(make([]byte, limit+1024))
	r := httptest.NewRequest(http.MethodPost, "/", body)
	r.ContentLength = -1
	r.Header.Set("Content-Type", batchwire.ContentType)
	_, err := decodeSQLBatch(httptest.NewRecorder(), r)
	var tooLarge *http.MaxBytesError
	if !errors.As(err, &tooLarge) || tooLarge.Limit != limit || body.Len() != 1023 {
		t.Fatalf("remaining=%d error=%v", body.Len(), err)
	}
}

func TestExperimentalBatchRepeatedBlob(t *testing.T) {
	blob := make([]byte, materializer.MaxCellBytes)
	data := batchRequest(t, network.QueryRequest{SQL: "SELECT ?,?", Args: []any{blob, blob}})
	if len(data) >= 2*len(blob) {
		t.Fatal("blob not shared on wire")
	}
	r := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(data))
	r.Header.Set("Content-Type", batchwire.ContentType)
	got, err := decodeSQLBatch(httptest.NewRecorder(), r)
	if err != nil {
		t.Fatal(err)
	}
	got[0].Args[0].([]byte)[0] = 1
	if got[0].Args[1].([]byte)[0] != 0 {
		t.Fatal("aliased repeated blobs")
	}
}

// The previous request used a typed JSON dictionary. For this fixture's
// int64, text and blob values, sqlV1Rows emits exactly the old client cells.
// Keep the comparison test-only: there is no legacy transport fallback.
func TestExperimentalBatchRequestWireSize(t *testing.T) {
	queries := sdkBoundaryQueries()
	type oldQuery struct {
		SQL  string `json:"sql"`
		Args []int  `json:"args"`
	}
	var old struct {
		Values  []json.RawMessage `json:"values"`
		Queries []oldQuery        `json:"queries"`
	}
	indexes := make(map[string]int)
	for _, q := range queries {
		rows, err := sqlV1Rows([][]any{q.Args})
		if err != nil {
			t.Fatal(err)
		}
		item := oldQuery{SQL: q.SQL, Args: make([]int, len(q.Args))}
		for j, v := range rows[0] {
			cell, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			idx, ok := indexes[string(cell)]
			if !ok {
				idx = len(old.Values)
				indexes[string(cell)] = idx
				old.Values = append(old.Values, cell)
			}
			item.Args[j] = idx
		}
		old.Queries = append(old.Queries, item)
	}
	previous, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	current := batchRequest(t, queries...)
	t.Logf("request bytes: JSON=%d binary=%d", len(previous), len(current))
	if len(current) >= len(previous) || len(current) > batchwire.MaxRequestBytes {
		t.Fatal("expected smaller bounded binary fixture")
	}
}
