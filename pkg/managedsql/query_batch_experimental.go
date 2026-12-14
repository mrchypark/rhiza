package managedsql

import (
	"context"
	"fmt"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

type ExperimentalBatchQuery = network.ExperimentalBatchQuery
type ExperimentalBatchResult = network.ExperimentalBatchResult
type ExperimentalQueryBatchResponse = network.ExperimentalQueryBatchResponse

// ExperimentalQueryBatch executes bounded predeclared SQL in one local read
// snapshot, after normal strong-read admission, a batch ReadIndex and catchup.
// Before returning, it checks durability through the snapshot and the live
// source generation. Admission and transition handling can perform additional
// ReadIndex calls. Only explicitly guarded BeforeAck hosts are supported. This
// is an experimental in-process entry point, not a published API contract.
func (h *Host) ExperimentalQueryBatch(ctx context.Context, queries []ExperimentalBatchQuery) (ExperimentalQueryBatchResponse, error) {
	if !h.cfg.ExperimentalGenerationGuard || h.cfg.Runtime.ObjStoreDurability != types.ObjectStoreDurabilityBeforeAck {
		return ExperimentalQueryBatchResponse{}, fmt.Errorf("experimental batch requires guarded BeforeAck: %w", network.ErrDurabilityUnavailable)
	}
	for attempt := 0; ; attempt++ {
		operationCtx, n, release, err := h.localReadNode(ctx)
		if err != nil {
			if shouldRetryMembershipTransition(err, attempt) {
				if waitErr := h.waitForLinearizableTransition(ctx); waitErr != nil {
					return ExperimentalQueryBatchResponse{}, waitErr
				}
				continue
			}
			return ExperimentalQueryBatchResponse{}, err
		}
		var resp ExperimentalQueryBatchResponse
		err = n.WaitForManagedMembershipTransition(operationCtx)
		if err == nil {
			resp, err = n.ExperimentalQueryManagedSQLBatch(operationCtx, queries)
		}
		release()
		if shouldRetryMembershipTransition(err, attempt) {
			continue
		}
		if err != nil {
			return ExperimentalQueryBatchResponse{}, exhaustedMembershipTransitionError(err)
		}
		return resp, nil
	}
}
