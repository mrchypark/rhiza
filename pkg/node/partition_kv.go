package node

import (
	"context"

	"github.com/mrchypark/rhiza/pkg/network"
)

// ManagedKVPartition admits a single strong snapshot on a managed voter.
func (n *Node) ManagedKVPartition(ctx context.Context, partition string) (network.QueryResponse, error) {
	ctx = withoutManagedWriteGenerationLease(ctx)
	if !n.internalApplicationProfile() {
		return network.QueryResponse{}, network.ErrInvalidRequest
	}
	_, scoped, release, err := n.borrowInternalApplication(ctx)
	if err != nil {
		return network.QueryResponse{}, err
	}
	defer release()
	if _, err := n.managedKVState(scoped); err != nil {
		return network.QueryResponse{}, err
	}
	if err := n.checkManagedLocalReadBorrowed(scoped); err != nil {
		return network.QueryResponse{}, err
	}
	if err := n.admitInternalApplication(scoped); err != nil {
		return network.QueryResponse{}, err
	}
	return n.server.ManagedKVPartition(scoped, partition)
}
