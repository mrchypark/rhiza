package network

import (
	"context"
	"fmt"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/pkg/materializer"
)

// ExperimentalBatchQuery is a single predeclared read-only SQL statement.
type ExperimentalBatchQuery = materializer.ExperimentalBatchQuery

type ExperimentalBatchResult struct {
	Columns []string
	Rows    [][]any
}

// ExperimentalQueryBatchResponse contains results from one SQLite snapshot.
// AppliedSlot is descriptive, not a generation or snapshot token.
type ExperimentalQueryBatchResponse struct {
	Results      []ExperimentalBatchResult
	AppliedSlot  uint64
	ConsensusTip uint64
}

// ExperimentalQueryBatch runs one batch read barrier after caller admission.
// Admission may perform additional quorum operations. This entry point requires
// configured live generation and durability checks and is not an HTTP API.
func (s *Server) ExperimentalQueryBatch(ctx context.Context, queries []ExperimentalBatchQuery) (ExperimentalQueryBatchResponse, error) {
	if s.generationCheck == nil || s.durability == nil {
		return ExperimentalQueryBatchResponse{}, ErrDurabilityUnavailable
	}
	release, err := s.acquireRead(ctx, false)
	if err != nil {
		return ExperimentalQueryBatchResponse{}, err
	}
	defer release()
	if err := s.readBarrier(ctx, "linearizable"); err != nil {
		return ExperimentalQueryBatchResponse{}, err
	}
	results, slot, err := s.material.ExperimentalQueryBatchAt(ctx, queries)
	if err != nil {
		return ExperimentalQueryBatchResponse{}, fmt.Errorf("%w: %w", ErrInvalidRequest, err)
	}
	response := ExperimentalQueryBatchResponse{AppliedSlot: slot, ConsensusTip: uint64(s.core.Tip()), Results: make([]ExperimentalBatchResult, len(results))}
	for i, result := range results {
		response.Results[i] = ExperimentalBatchResult{Columns: result.Columns, Rows: result.Rows}
	}
	// The materializer has closed the snapshot and released its apply lock.
	if localtesthooks.Enabled {
		localtesthooks.Hit("network:experimental-batch:before-finish-read")
	}
	response, err = finishRead(ctx, s, "linearizable", slot, response, nil)
	if err != nil {
		return ExperimentalQueryBatchResponse{}, err
	}
	if err := ctx.Err(); err != nil {
		return ExperimentalQueryBatchResponse{}, err
	}
	return response, nil
}
