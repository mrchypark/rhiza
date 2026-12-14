package client

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"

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
	totalSQL, totalArgs, inputBytes := 0, 0, 0
	for _, q := range queries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if q.Consistency != "" && q.Consistency != "linearizable" {
			return nil, errors.New("query batch requires linearizable consistency")
		}
		if len(q.SQL) == 0 || len(q.SQL) > materializer.MaxSQLBytes-totalSQL {
			return nil, errors.New("invalid batch SQL size")
		}
		totalSQL += len(q.SQL)
		if len(q.Args) > materializer.MaxSQLArgs-totalArgs {
			return nil, errors.New("too many batch arguments")
		}
		totalArgs += len(q.Args)
		for _, arg := range q.Args {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			size := 16
			switch v := arg.(type) {
			case string:
				size = len(v)
			case []byte:
				size = len(v)
			}
			if size > materializer.MaxCellBytes || size > network.MaxRequestBodyBytes-inputBytes {
				return nil, errors.New("batch input exceeds size limit")
			}
			inputBytes += size
		}
	}
	type batchQuery struct {
		SQL  string   `json:"sql"`
		Args []v1Cell `json:"args,omitempty"`
	}
	wire := struct {
		Queries []batchQuery `json:"queries"`
	}{Queries: make([]batchQuery, len(queries))}
	for i, q := range queries {
		wire.Queries[i] = batchQuery{SQL: q.SQL, Args: v1Args(q.Args)}
	}
	body, err := json.Marshal(wire)
	if err != nil {
		return nil, err
	}
	if len(body) > network.MaxRequestBodyBytes {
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
	var decoded *struct {
		Results *[]struct {
			Columns *[]string       `json:"columns"`
			Rows    json.RawMessage `json:"rows"`
		} `json:"results"`
		AppliedSlot  *uint64 `json:"applied_slot"`
		ConsensusTip *uint64 `json:"consensus_tip"`
	}
	// RawMessage permits a present JSON null rows value for an empty result while
	// still requiring the field to exist; validate it explicitly below.
	if err := jsonv2.Unmarshal(response.Body, &decoded, jsonv2.RejectUnknownMembers(true)); err != nil || decoded == nil || decoded.Results == nil || decoded.AppliedSlot == nil || decoded.ConsensusTip == nil || len(*decoded.Results) != len(queries) {
		c.http.CloseIdleConnections()
		return nil, errors.New("invalid query batch response")
	}
	out := make([]network.QueryResponse, len(queries))
	for i, item := range *decoded.Results {
		if item.Columns == nil || item.Rows == nil {
			c.http.CloseIdleConnections()
			return nil, errors.New("invalid query batch result")
		}
		var rows [][]v1Cell
		if err := jsonv2.Unmarshal(item.Rows, &rows); err != nil {
			c.http.CloseIdleConnections()
			return nil, fmt.Errorf("invalid batch rows: %w", err)
		}
		for _, row := range rows {
			if len(row) != len(*item.Columns) {
				c.http.CloseIdleConnections()
				return nil, errors.New("invalid query batch row width")
			}
		}
		out[i] = network.QueryResponse{Columns: *item.Columns, Rows: v1Rows(rows), AppliedSlot: *decoded.AppliedSlot, ConsensusTip: *decoded.ConsensusTip}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
