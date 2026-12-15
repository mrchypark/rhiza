package batchwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestTypedRoundTrip(t *testing.T) {
	ctx := t.Context()
	neg := math.Copysign(0, -1)
	values := []any{nil, false, true, int64(math.MinInt64), int64(math.MaxInt64), float64(0), neg, math.SmallestNonzeroFloat64, "한글", []byte("한글"), "", []byte{}}
	queries := []network.QueryRequest{{SQL: "select ?", Args: values}, {SQL: "select ?", Args: values, Consistency: "linearizable"}}
	data, err := EncodeRequest(ctx, queries)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Count(data, []byte("한글")) != 2 {
		t.Fatal("expected two distinct typed payloads")
	}
	got, err := DecodeRequest(ctx, data)
	if err != nil {
		t.Fatal(err)
	}
	clear(data)
	for _, q := range got {
		if !reflect.DeepEqual(q.Args, values) || !math.Signbit(q.Args[6].(float64)) {
			t.Fatal("lost typed arguments")
		}
	}
	got[0].Args[9].([]byte)[0] = 0
	if !reflect.DeepEqual(got[1].Args, values) {
		t.Fatal("aliased repeated blob")
	}
	r := network.ExperimentalQueryBatchResponse{AppliedSlot: math.MaxUint64, ConsensusTip: 1<<60 + 1, Results: []network.ExperimentalBatchResult{
		{Columns: make([]string, len(values)), Rows: [][]any{values}},
		{Columns: []string{"empty"}},
	}}
	data, err = EncodeResponse(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	res, err := DecodeResponse(ctx, data, 2)
	if err != nil {
		t.Fatal(err)
	}
	clear(data)
	if len(res) != 2 || res[1].Rows != nil || !reflect.DeepEqual(res[0].Rows[0], values) || !math.Signbit(res[0].Rows[0][6].(float64)) || res[1].AppliedSlot != r.AppliedSlot || res[0].ConsensusTip != r.ConsensusTip {
		t.Fatal("lost response values")
	}
}

func TestGoldenAndTruncation(t *testing.T) {
	ctx := t.Context()
	q, err := EncodeRequest(ctx, []network.QueryRequest{{SQL: "x", Args: []any{int8(-1), -1, uint(0), uint16(0), nil}}})
	if err != nil || !bytes.Equal(q, append([]byte("RBQ1"), 1, 1, 'x', 5, 0, 3, 1, 0, 1, 3, 0, 1, 2, 0)) {
		t.Fatalf("request %x: %v", q, err)
	}
	r, err := EncodeResponse(ctx, network.ExperimentalQueryBatchResponse{AppliedSlot: 1, ConsensusTip: 2, Results: []network.ExperimentalBatchResult{{Columns: []string{"x"}, Rows: [][]any{{int64(-1)}}}}})
	if err != nil || !bytes.Equal(r, append([]byte("RBS1"), 1, 1, 2, 1, 1, 'x', 1, 3, 1)) {
		t.Fatalf("response %x: %v", r, err)
	}
	for i := range q {
		rejectRequest(t, q[:i])
	}
	for i := range r {
		rejectResponse(t, r[:i])
	}
	rejectRequest(t, append(q, 0))
	rejectResponse(t, append(r, 0))
	rejectRequest(t, r)
	rejectResponse(t, q)
	if v, e := DecodeResponse(ctx, r, 2); v != nil || e == nil {
		t.Fatal("wrong result count accepted")
	}
}

func rejectRequest(t *testing.T, data []byte) {
	t.Helper()
	if got, err := DecodeRequest(t.Context(), data); got != nil || err == nil {
		t.Fatal("accepted bad request")
	}
}
func rejectResponse(t *testing.T, data []byte) {
	t.Helper()
	if got, err := DecodeResponse(t.Context(), data, 1); got != nil || err == nil {
		t.Fatal("accepted bad response")
	}
}

func TestStrictFrame(t *testing.T) {
	prefix := append([]byte(requestMagic), 1, 1, 'x')
	for _, tail := range [][]byte{
		{1, 1}, {1, 0x80, 0, nullTag}, {2, 0, nullTag, 1, nullTag}, {1, 0, 99}, {1, 0, intTag, 0x80, 0},
		{1, 0, textTag, 1, 255}, {1, 0, blobTag, 2, 1}, {1, 0, realTag, 1},
		binary.LittleEndian.AppendUint64([]byte{1, 0, realTag}, math.Float64bits(math.NaN())),
		binary.LittleEndian.AppendUint64([]byte{1, 0, realTag}, math.Float64bits(math.Inf(-1))),
		binary.AppendUvarint([]byte{1}, math.MaxUint64),
		bytes.Repeat([]byte{0xff}, 11),
	} {
		rejectRequest(t, append(prefix, tail...))
	}
	rejectRequest(t, append([]byte(requestMagic), 1, 1, 0xff, 0))
	rejectRequest(t, append([]byte(requestMagic), 1, 1, ' ', 0))
	rejectRequest(t, append([]byte(requestMagic), 0))
	rejectResponse(t, append([]byte(responseMagic), 1, 0, 0, 1, 1, 255, 0))
	rejectResponse(t, append([]byte(responseMagic), 1, 0, 0, 0, 1, 0))
	rejectResponse(t, append([]byte(responseMagic), 1, 0, 0, 1, 0, 1, 255))
	for _, bad := range []any{math.NaN(), math.Inf(1), uint64(1) << 63, "\xff", struct{}{}, []string{}} {
		if got, err := EncodeRequest(t.Context(), []network.QueryRequest{{SQL: "x", Args: []any{bad}}}); got != nil || err == nil {
			t.Fatalf("accepted %T", bad)
		}
	}
	for _, q := range []network.QueryRequest{{SQL: "x", Consistency: "local"}, {SQL: "\xff"}, {SQL: " "}, {SQL: "x", Args: make([]any, 1000)}} {
		if got, err := EncodeRequest(t.Context(), []network.QueryRequest{q}); got != nil || err == nil {
			t.Fatal("accepted invalid query")
		}
	}
}

func TestCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, a := EncodeRequest(ctx, nil)
	_, b := DecodeRequest(ctx, nil)
	_, c := EncodeResponse(ctx, network.ExperimentalQueryBatchResponse{})
	_, d := DecodeResponse(ctx, nil, 0)
	for _, err := range []error{a, b, c, d} {
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
}

func TestPayloadLimits(t *testing.T) {
	large := strings.Repeat("x", materializer.MaxCellBytes)
	q := []network.QueryRequest{{SQL: "x", Args: []any{large, []byte(large)}}}
	frame, err := EncodeRequest(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = DecodeRequest(t.Context(), frame); err != nil {
		t.Fatal(err)
	}
	q[0].Args = append(q[0].Args, "z")
	if _, err = EncodeRequest(t.Context(), q); err == nil {
		t.Fatal("distinct input limit")
	}
	frame[7] = 3
	rejectRequest(t, append(frame, 2, textTag, 1, 'z'))
	args := make([]any, 16)
	for i := range args {
		args[i] = []byte(large)
	}
	q[0].Args = args
	frame, err = EncodeRequest(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = DecodeRequest(t.Context(), frame); err != nil {
		t.Fatal(err)
	}
	q[0].Args = append(args, args[0])
	if _, err = EncodeRequest(t.Context(), q); err == nil {
		t.Fatal("expanded limit")
	}
	frame[7] = 17
	rejectRequest(t, append(frame, 0))
}
