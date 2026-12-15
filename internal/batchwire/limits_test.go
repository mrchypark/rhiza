package batchwire

import (
	"bytes"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestRequestCounts(t *testing.T) {
	if MaxRequestBytes != 3<<20 {
		t.Fatal("unexpected request cap")
	}
	rejectRequest(t, make([]byte, MaxRequestBytes+1))
	queries := make([]network.QueryRequest, materializer.ExperimentalQueryBatchLimit)
	left := materializer.ExperimentalBatchArgLimit
	for i := range queries {
		n := min(left, materializer.MaxSQLArgs)
		queries[i] = network.QueryRequest{SQL: strings.Repeat("x", materializer.MaxSQLBytes/len(queries)), Args: make([]any, n)}
		left -= n
	}
	data, err := EncodeRequest(t.Context(), queries)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = DecodeRequest(t.Context(), data); err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] = 1
	rejectRequest(t, append(data, 0))
	queries[0].SQL += "x"
	if _, err = EncodeRequest(t.Context(), queries); err == nil {
		t.Fatal("over SQL limit")
	}
	rejectRequest(t, append(appendCount([]byte(requestMagic), 65), make([]byte, 65*3)...))
	bad := appendCount(append([]byte(requestMagic), 1, 1, 'x'), 1000)
	rejectRequest(t, append(bad, make([]byte, 1001)...))
}

func TestResponseBudget(t *testing.T) {
	ctx := t.Context()
	r := network.ExperimentalQueryBatchResponse{Results: []network.ExperimentalBatchResult{{Columns: []string{"x"}}}}
	check := func(ok bool) {
		t.Helper()
		wire, err := EncodeResponse(ctx, r)
		if (err == nil) != ok || (wire != nil) != ok {
			t.Fatalf("expected success=%t: %v", ok, err)
		}
		if ok {
			if _, err = DecodeResponse(ctx, wire, len(r.Results)); err != nil {
				t.Fatal(err)
			}
		}
	}
	r.Results[0].Rows = make([][]any, materializer.MaxReturningRows)
	for i := range r.Results[0].Rows {
		r.Results[0].Rows[i] = []any{nil}
	}
	check(true)
	r.Results = append(r.Results, network.ExperimentalBatchResult{Columns: []string{"x"}, Rows: [][]any{{nil}}})
	check(false)
	r.Results = r.Results[:1]
	r.Results[0].Rows = [][]any{{1, 2}}
	check(false)
	r.Results[0].Rows = [][]any{{make([]byte, materializer.MaxCellBytes+1)}}
	check(false)
	r.Results[0] = network.ExperimentalBatchResult{Columns: make([]string, materializer.MaxSQLResultColumns)}
	check(true)
	r.Results[0].Columns = append(r.Results[0].Columns, "x")
	check(false)
	rejectResponse(t, make([]byte, materializer.ExperimentalBatchWireBytes+1))
	header := append([]byte(responseMagic), 1, 0, 0, 1, 1, 'x')
	rejectResponse(t, append(appendCount(header, 10001), make([]byte, 10001)...))
	// The count and payload are legal individually but the working set is not.
	frame := append(header, 16)
	blob := bytes.Repeat([]byte{'x'}, 1<<20)
	r.Results[0] = network.ExperimentalBatchResult{Columns: []string{"x"}}
	for range 16 {
		frame = append(appendCount(append(frame, blobTag), len(blob)), blob...)
		r.Results[0].Rows = append(r.Results[0].Rows, []any{blob})
	}
	check(false)
	rejectResponse(t, frame)
}
