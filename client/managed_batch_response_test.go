package client

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/pkg/materializer"
)

func batchReply(items ...string) []byte {
	return []byte(`{"applied_slot":3,"results":[` + strings.Join(items, ",") + `],"consensus_tip":4}`)
}

func TestDecodeBatchResponseStrict(t *testing.T) {
	const item = `{"rows":[[{"type":"int64","value":"9007199254740993"},{"type":"bytes","value":"AQ=="},{"type":"null"}]],"columns":["i","b","x"]}`
	const empty = `{"columns":["n"],"rows":null}`
	body := batchReply(item, empty)
	got, err := decodeBatchResponse(t.Context(), body, 2)
	if err != nil || len(got) != 2 || len(got[0].Rows) != 1 || got[0].Rows[0][0] != int64(9007199254740993) || string(got[0].Rows[0][1].([]byte)) != "\x01" || got[0].Rows[0][2] != nil || got[1].Rows != nil || got[1].AppliedSlot != 3 || got[0].ConsensusTip != 4 {
		t.Fatalf("unexpected decode: %+v %v", got, err)
	}
	for _, bad := range []string{
		`null`, `{}`, `{"rows":null}`, `{"columns":[]}`, `{"columns":null,"rows":null}`,
		`{"columns":[null],"rows":null}`, `{"columns":[],"rows":[null]}`, `{"columns":[],"rows":[[]]}`,
		`{"columns":["x"],"rows":[[null]]}`, `{"columns":["x"],"rows":[[{"type":"null","value":null}]]}`,
		`{"columns":["x"],"rows":[[{"type":"int64","value":"01"}]]}`,
		`{"columns":["x"],"rows":[[{"type":"null"},{"type":"null"}]]}`,
		`{"columns":["x"],"Rows":null}`, `{"columns":["x"],"rows":null,"extra":1}`,
		`{"columns":["x"],"rows":null,"rows":null}`,
	} {
		if got, err := decodeBatchResponse(t.Context(), batchReply(item, bad), 2); err == nil || got != nil {
			t.Fatalf("accepted malformed item %s", bad)
		}
	}
	for _, bad := range [][]byte{batchReply(item), batchReply(item, item, item), append(body, '0'), []byte(strings.Replace(string(body), `"applied_slot"`, `"applied_slot":3,"applied_slot"`, 1))} {
		if got, err := decodeBatchResponse(t.Context(), bad, 2); err == nil || got != nil {
			t.Fatal("accepted malformed envelope")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := decodeBatchResponse(ctx, body, 2); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation ignored")
	}
}

func TestDecodeBatchResponseBounds(t *testing.T) {
	columns := func(n int) string { return `{"rows":[],"columns":[` + strings.Repeat(`"c",`, n-1) + `"c"]}` }
	rows := func(n int) string {
		return `{"columns":["x"],"rows":[` + strings.Repeat(`[{"type":"null"}],`, n-1) + `[{"type":"null"}]]}`
	}
	cell := func(n int) string {
		return `{"columns":["x"],"rows":[[{"type":"text","value":"` + strings.Repeat("a", n) + `"}]]}`
	}
	check := func(ok bool, items ...string) {
		t.Helper()
		got, err := decodeBatchResponse(t.Context(), batchReply(items...), len(items))
		if ok != (err == nil) || ok != (got != nil) {
			t.Fatalf("expected success=%t got %d results err=%v", ok, len(got), err)
		}
	}
	check(true, columns(materializer.MaxSQLResultColumns))
	check(false, columns(materializer.MaxSQLResultColumns+1))
	check(true, rows(materializer.MaxReturningRows-1), rows(1))
	check(false, rows(materializer.MaxReturningRows), rows(1))
	check(true, cell(materializer.MaxCellBytes))
	check(false, cell(materializer.MaxCellBytes+1))
	items := make([]string, 16)
	large := cell(1 << 20)
	for i := range items {
		items[i] = large
	}
	check(false, items...)
	body := batchReply(rows(1))
	body = append(body, strings.Repeat(" ", materializer.ExperimentalBatchWireBytes-len(body))...)
	if _, err := decodeBatchResponse(t.Context(), body, 1); err != nil {
		t.Fatal(err)
	}
	if got, err := decodeBatchResponse(t.Context(), append(body, ' '), 1); err == nil || got != nil {
		t.Fatal("oversized wire accepted")
	}
}
