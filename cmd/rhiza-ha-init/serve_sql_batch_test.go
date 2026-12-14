package main

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/client"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
)

type batchFixture struct {
	calls atomic.Int32
	fail  bool
}

func TestExperimentalBatchTotalReferences(t *testing.T) {
	for _, n := range []int{materializer.ExperimentalBatchArgLimit, materializer.ExperimentalBatchArgLimit + 1} {
		var queries []string
		for left := n; left > 0; {
			count := min(left, materializer.MaxSQLArgs)
			queries = append(queries, "{\"sql\":\"SELECT 1 WHERE 1 IN ("+strings.Repeat("?,", count-1)+"?)\",\"args\":["+strings.Repeat("0,", count-1)+"0]}")
			left -= count
		}
		body := "{\"values\":[{\"type\":\"null\"}],\"queries\":[" + strings.Join(queries, ",") + "]}"
		got, err := decodeSQLBatch(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)))
		if n > materializer.ExperimentalBatchArgLimit {
			if err == nil {
				t.Fatal("accepted excess argument occurrences")
			}
			continue
		}
		total := 0
		for _, q := range got {
			total += len(q.Args)
		}
		if err != nil || total != n {
			t.Fatalf("args=%d err=%v", total, err)
		}
	}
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
	// 1 MiB HTTP limit after base64 encoding. Exercise the real SDK transport.
	large := make([]byte, materializer.MaxCellBytes)
	if _, err := c.QueryBatch(t.Context(), []network.QueryRequest{
		{SQL: "SELECT ?", Args: []any{int64(9007199254740993)}},
		{SQL: "SELECT ?", Args: []any{large}},
	}); err != nil {
		t.Fatal(err)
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
	r, err := http.Post(s.URL, "application/json", strings.NewReader(`{"values":[],"queries":[{"sql":"SELECT 1","args":[]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	body, _ := io.ReadAll(r.Body)
	if r.StatusCode != http.StatusServiceUnavailable || strings.Contains(string(body), "results") {
		t.Fatalf("status=%d body=%s", r.StatusCode, body)
	}
}

func batchBody(values, refs string) string {
	return fmt.Sprintf("{\"values\":[%s],\"queries\":[{\"sql\":\"SELECT ?\",\"args\":[%s]}]}", values, refs)
}

func TestExperimentalBatchRejectsInvalidDictionary(t *testing.T) {
	cell := "{\"type\":\"null\"}"
	base := batchBody(cell, "0")
	cases := []string{
		strings.Replace(base, "\"args\":[0]", "\"args\":null", 1),
		strings.Replace(base, ",\"args\":[0]", "", 1),
		strings.Replace(base, "\"sql\":", "\"SQL\":", 1),
		strings.Replace(base, "\"args\":", "\"args\":[0],\"args\":", 1),
		strings.Replace(base, "\"type\":", "\"extra\":0,\"type\":", 1),
		batchBody(cell+","+cell, "0,1"),
		batchBody(cell+",{\"type\":\"bool\",\"value\":true}", "0"),
		batchBody("{\"type\":\"int64\",\"value\":\"01\"}", "0"),
		batchBody("null", "0"),
		batchBody("", "0"),
		batchBody(cell, strings.Repeat("0,", materializer.MaxSQLArgs)+"0"),
		batchBody(strings.Repeat(cell+",", materializer.ExperimentalBatchArgLimit)+cell, "0"),
	}
	for _, ref := range []string{"null", "-1", "-0", "1", "65536", "0.0", "1e0", "\"0\"", "{}", "[]", "true", "0,null"} {
		cases = append(cases, batchBody(cell, ref))
	}
	f := &batchFixture{}
	for i, body := range cases {
		w := httptest.NewRecorder()
		managedSQLBatchV1Handler(f)(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)))
		if w.Code != http.StatusBadRequest {
			t.Errorf("case %d: status %d", i, w.Code)
		}
	}
	if f.calls.Load() != 0 {
		t.Fatal("invalid dictionary reached host")
	}
}

func TestExperimentalBatchRejectsArrayBeforeReadingTail(t *testing.T) {
	// The array is far longer than the permitted count, but below the
	// byte limit. A post-unmarshal length check would consume the tail.
	body := strings.NewReader(batchBody("{\"type\":\"null\"}", strings.Repeat("0,", 1<<19)+"0"))
	r := httptest.NewRequest(http.MethodPost, "/", body)
	if _, err := decodeSQLBatch(httptest.NewRecorder(), r); err == nil || body.Len() < 1<<19 {
		t.Fatalf("unbounded array read: remaining=%d err=%v", body.Len(), err)
	}
}

func TestExperimentalBatchWireAndExpandedLimits(t *testing.T) {
	decode := func(body string) ([]managedsql.ExperimentalBatchQuery, error) {
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
		r.ContentLength = -1
		return decodeSQLBatch(httptest.NewRecorder(), r)
	}
	const limit = materializer.ExperimentalBatchWireBytes
	valid := batchBody("{\"type\":\"null\"}", "0")
	body := valid + strings.Repeat(" ", limit-len(valid))
	if _, err := decode(body); err != nil {
		t.Fatalf("at limit: %v", err)
	}
	if _, err := decode(body + " "); err == nil {
		t.Fatal("accepted oversized JSON")
	}
	blob := base64.StdEncoding.EncodeToString(make([]byte, materializer.MaxCellBytes))
	cell := "{\"type\":\"bytes\",\"value\":\"" + blob + "\"}"
	if _, err := decode(batchBody(cell, strings.Repeat("0,", materializer.MaxResultBytes/materializer.MaxCellBytes)+"0")); err == nil {
		t.Fatal("accepted oversized expanded blobs")
	}
	got, err := decode(batchBody(cell, "0,0"))
	if err != nil {
		t.Fatal(err)
	}
	got[0].Args[0].([]byte)[0] = 1
	if got[0].Args[1].([]byte)[0] != 0 {
		t.Fatal("aliased repeated blobs")
	}
}

func TestExperimentalBatchWireTypedDecode(t *testing.T) {
	values := "{\"type\":\"float\",\"value\":-0},{\"type\":\"float\",\"value\":0},{\"type\":\"int64\",\"value\":\"0\"},{\"type\":\"bytes\",\"value\":\"MA==\"},{\"type\":\"text\",\"value\":\"0\"}"
	got, err := decodeSQLBatch(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", strings.NewReader(batchBody(values, "2,3,4,0,1"))))
	if err != nil {
		t.Fatal(err)
	}
	a := got[0].Args
	if a[0] != int64(0) || string(a[1].([]byte)) != "0" || a[2] != "0" || !math.Signbit(a[3].(float64)) || math.Signbit(a[4].(float64)) {
		t.Fatalf("wrong types: %#v", a)
	}
}
