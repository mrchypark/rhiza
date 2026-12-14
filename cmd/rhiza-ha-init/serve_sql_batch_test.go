package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/client"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

type batchFixture struct {
	calls atomic.Int32
	fail  bool
}

func (f *batchFixture) ExperimentalQueryBatch(_ context.Context, q []managedsql.ExperimentalBatchQuery) (managedsql.ExperimentalQueryBatchResponse, error) {
	f.calls.Add(1)
	if f.fail {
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
	c, err := client.NewManagedBearer([]string{s.URL}, "private", nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got, err := c.QueryBatch(context.Background(), []network.QueryRequest{{SQL: "SELECT ?", Args: []any{int64(9007199254740993)}}, {SQL: "SELECT x'00ff'"}})
	if err != nil || len(got) != 2 || got[0].Rows[0][0] != int64(9007199254740993) || string(got[1].Rows[0][0].([]byte)) != string([]byte{0, 255}) || got[1].AppliedSlot != 3 {
		t.Fatalf("got=%+v err=%v", got, err)
	}
	fixture.fail = true
	if got, err := c.QueryBatch(context.Background(), []network.QueryRequest{{SQL: "SELECT ?", Args: []any{int64(9007199254740993)}}, {SQL: "SELECT 1"}}); err == nil || got != nil {
		t.Fatalf("partial result=%v err=%v", got, err)
	}
}
func TestExperimentalBatchHandlerStrictRequests(t *testing.T) {
	f := &batchFixture{}
	for _, body := range []string{`null`, `{"queries":[]}`, `{"queries":[{"SQL":"SELECT 1"}]}`, `{"queries":[{"sql":"SELECT 1","sql":"SELECT 2"}]}`, `{"queries":[{"sql":"SELECT 1","consistency":"local"}]}`, `{"queries":[{"sql":"SELECT ?","args":[{"type":"int64","value":"01"}]}]}`} {
		r := httptest.NewRequest(http.MethodPost, "/v1/sql/query-batch", strings.NewReader(body))
		w := httptest.NewRecorder()
		managedSQLBatchV1Handler(f)(w, r)
		if w.Code != 400 {
			t.Errorf("body=%s status=%d", body, w.Code)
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
	r, err := http.Post(s.URL, "application/json", strings.NewReader(`{"queries":[{"sql":"SELECT 1"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	body, _ := io.ReadAll(r.Body)
	if r.StatusCode != http.StatusServiceUnavailable || strings.Contains(string(body), "results") {
		t.Fatalf("status=%d body=%s", r.StatusCode, body)
	}
}
