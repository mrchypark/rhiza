package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
)

// QueryBatch is an experimental, unpublished reference-host API. It executes
// all statements as one guarded strong snapshot; it makes one application-level
// attempt without failover. Custom transports must not replay requests. Empty
// consistency selects strong; local is rejected.
// The caller must configure an authenticated private host with the batch route.
func (c *Client) QueryBatch(ctx context.Context, queries []network.QueryRequest) ([]network.QueryResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.requireManagedReset(); err != nil {
		return nil, err
	}
	if len(queries) == 0 || len(queries) > materializer.ExperimentalQueryBatchLimit {
		return nil, errors.New("invalid query batch count")
	}
	type batchQuery struct {
		SQL  string `json:"sql"`
		Args []int  `json:"args"`
	}
	wire := struct {
		Values  []json.RawMessage `json:"values"`
		Queries []batchQuery      `json:"queries"`
	}{Values: []json.RawMessage{}, Queries: make([]batchQuery, len(queries))}
	var budget materializer.ExperimentalBatchBudget
	// Use the existing typed codec as the canonical dictionary key. For
	// example int(1) and int64(1) share a cell, but float64(1) does not.
	indexes := make(map[string]int)
	for i, q := range queries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if q.Consistency != "" && q.Consistency != "linearizable" {
			return nil, errors.New("query batch requires linearizable consistency")
		}
		if !utf8.ValidString(q.SQL) {
			return nil, errors.New("invalid UTF-8 SQL")
		}
		if err := budget.Add(q.SQL, q.Args); err != nil {
			return nil, err
		}
		refs := make([]int, len(q.Args))
		for j, arg := range q.Args {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			cell, err := (v1Cell{value: arg}).MarshalJSON()
			if err != nil {
				return nil, err
			}
			index, ok := indexes[string(cell)]
			if !ok {
				index = len(wire.Values)
				indexes[string(cell)] = index
				wire.Values = append(wire.Values, cell)
			}
			refs[j] = index
		}
		wire.Queries[i] = batchQuery{SQL: q.SQL, Args: refs}
	}
	body, err := json.Marshal(wire)
	if err != nil {
		return nil, err
	}
	if len(body) > materializer.ExperimentalBatchWireBytes {
		return nil, errors.New("batch request exceeds limit")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	state := c.preferred.Load()
	index := uint32(state) % uint32(len(c.endpoints))
	response, err := c.call(ctx, c.endpoints[index], "/v1/sql/query-batch", body)
	if err != nil {
		c.http.CloseIdleConnections()
		return nil, fmt.Errorf("%w: %w", ErrReadUnavailable, err)
	}
	if response.StatusCode != 200 {
		c.http.CloseIdleConnections()
		if response.StatusCode >= 500 || response.StatusCode == 408 {
			return nil, fmt.Errorf("%w: HTTP %d", ErrReadUnavailable, response.StatusCode)
		}
		return nil, fmt.Errorf("%w: HTTP %d", ErrReadRejected, response.StatusCode)
	}
	out, err := decodeBatchResponse(ctx, response.Body, len(queries))
	if err != nil {
		c.http.CloseIdleConnections()
		return nil, err
	}
	return out, nil
}
