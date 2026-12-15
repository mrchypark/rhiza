package managedsql

import (
	"context"

	"github.com/mrchypark/rhiza/pkg/network"
)

// ManagedKVPartition reads one complete native KV partition, never a raw
// arbitrary prefix. A membership transition can refuse the entire snapshot.
func (h *Host) ManagedKVPartition(ctx context.Context, partition string) (QueryResponse, error) {
	if !h.internalRequests() {
		return QueryResponse{}, network.ErrInvalidRequest
	}
	scoped, n, release, err := h.localReadNode(ctx)
	if err != nil {
		return QueryResponse{}, err
	}
	defer release()
	if err := n.WaitForManagedMembershipTransition(scoped); err != nil {
		return QueryResponse{}, err
	}
	return n.ManagedKVPartition(scoped, partition)
}
