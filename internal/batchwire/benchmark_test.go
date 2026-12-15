package batchwire

import (
	"os"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/pkg/network"
)

// BenchmarkBatchWire isolates the codec from database and HTTP costs.
func BenchmarkBatchWire(b *testing.B) {
	if os.Getenv("CI") != "true" {
		b.Skip("CI only")
	}
	ctx := b.Context()
	args := make([]any, 90)
	for i := range args {
		args[i] = int64(i)
	}
	sql := "SELECT id FROM grants WHERE id IN (" + strings.Repeat("?,", 89) + "?)"
	queries := make([]network.QueryRequest, 14)
	r := network.ExperimentalQueryBatchResponse{Results: make([]network.ExperimentalBatchResult, len(queries))}
	for i := range queries {
		queries[i] = network.QueryRequest{SQL: sql, Args: args}
		result := network.ExperimentalBatchResult{Columns: []string{"id"}}
		for _, v := range args {
			result.Rows = append(result.Rows, []any{v})
		}
		r.Results[i] = result
	}
	req, err := EncodeRequest(ctx, queries)
	if err != nil {
		b.Fatal(err)
	}
	resp, err := EncodeResponse(ctx, r)
	if err != nil {
		b.Fatal(err)
	}
	run := func(name string, size int, call func() error) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(size))
			for b.Loop() {
				if err := call(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(size), "wire-B/op")
		})
	}
	run("EncodeRequest", len(req), func() error { _, err := EncodeRequest(ctx, queries); return err })
	run("DecodeRequest", len(req), func() error { _, err := DecodeRequest(ctx, req); return err })
	run("EncodeResponse", len(resp), func() error { _, err := EncodeResponse(ctx, r); return err })
	run("DecodeResponse", len(resp), func() error { _, err := DecodeResponse(ctx, resp, len(queries)); return err })
}
