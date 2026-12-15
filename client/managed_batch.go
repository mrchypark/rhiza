package client

import (
	"context"
	"errors"
	"fmt"

	"github.com/mrchypark/rhiza/internal/batchwire"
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
	body, err := batchwire.EncodeRequest(ctx, queries)
	if err != nil {
		return nil, err
	}
	state := c.preferred.Load()
	index := uint32(state) % uint32(len(c.endpoints))
	response, err := c.callWithType(ctx, c.endpoints[index], "/v1/sql/query-batch", body, batchwire.ContentType)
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
	if types := response.Header.Values("Content-Type"); len(types) != 1 || types[0] != batchwire.ContentType {
		c.http.CloseIdleConnections()
		return nil, errors.New("invalid batch response content type")
	}
	out, err := batchwire.DecodeResponse(ctx, response.Body, len(queries))
	if err != nil {
		c.http.CloseIdleConnections()
		return nil, err
	}
	return out, nil
}
