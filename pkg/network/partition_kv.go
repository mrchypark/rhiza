package network

import (
	"context"
	"time"
)

// ManagedKVPartition runs the same quorum and post-snapshot generation
// checks as an explicit linearizable KV read. No caller SQL is accepted.
func (s *Server) ManagedKVPartition(ctx context.Context, partition string) (QueryResponse, error) {
	if s.managedProfile == nil || !managedKVExecutionPolicy(s.expectedPolicy) {
		return QueryResponse{}, ErrInvalidRequest
	}
	release, err := s.acquireRead(ctx, false)
	if err != nil {
		return QueryResponse{}, err
	}
	defer release()
	if err := s.readBarrier(ctx, "linearizable"); err != nil {
		return QueryResponse{}, err
	}
	result, slot, err := s.material.ManagedKVPartitionAt(ctx, partition, time.Now())
	if err != nil {
		return QueryResponse{}, err
	}
	return finishRead(ctx, s, "linearizable", slot, QueryResponse{
		Columns: result.Columns, Rows: result.Rows, AppliedSlot: slot, ConsensusTip: uint64(s.core.Tip()),
	}, nil)
}
