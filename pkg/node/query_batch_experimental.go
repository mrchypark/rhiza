package node

import (
	"context"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/pkg/network"
)

// ExperimentalQueryManagedSQLBatch uses the same admission as a strong
// managed SQL query. Admission can issue additional ReadIndex calls before
// the server's one batch barrier; no fixed total count is promised.
func (n *Node) ExperimentalQueryManagedSQLBatch(ctx context.Context, queries []network.ExperimentalBatchQuery) (network.ExperimentalQueryBatchResponse, error) {
	ctx = withoutManagedWriteGenerationLease(ctx)
	if n.internalApplicationProfile() {
		_, scoped, release, err := n.borrowInternalApplication(ctx)
		if err != nil {
			return network.ExperimentalQueryBatchResponse{}, err
		}
		defer release()
		ctx = scoped
	}
	graphReplay := n.internalApplicationProfile() && n.materializationPolicy() == sqlpolicy.ManagedGraphRequestMaterializationPolicy
	if !graphReplay {
		if err := n.checkManagedLocalReadBorrowed(ctx); err != nil {
			return network.ExperimentalQueryBatchResponse{}, err
		}
	}
	if n.internalApplicationProfile() {
		if err := n.admitInternalApplication(ctx); err != nil {
			return network.ExperimentalQueryBatchResponse{}, err
		}
		if graphReplay {
			if err := n.checkManagedLocalReadBorrowed(ctx); err != nil {
				return network.ExperimentalQueryBatchResponse{}, err
			}
		}
	} else {
		state, err := n.managedRuntimeStateWithContext(ctx)
		if err != nil {
			return network.ExperimentalQueryBatchResponse{}, err
		}
		if err := n.managedStartup.Checker.ValidateManagedAdmission(ctx, n.managedStartup.Identity, state); err != nil {
			return network.ExperimentalQueryBatchResponse{}, err
		}
	}
	return n.server.ExperimentalQueryBatch(ctx, queries)
}
