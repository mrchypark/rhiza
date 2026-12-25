//go:build !rhiza_legacy_latticedb

package materializer

import (
	"context"
	"slices"

	latticedb "github.com/mrchypark/latticedb-go"
	"github.com/mrchypark/rhiza/internal/types"
)

type shortestPathRecord struct {
	NodeIDs []uint64
	Hops    uint8
}

func shortestPathInTx(ctx context.Context, tx *latticedb.Tx, fromID, toID uint64, request types.GraphShortestPathRequest) ([]shortestPathRecord, error) {
	dir := latticedb.SearchGraphOutgoing
	switch request.Direction {
	case types.GraphShortestPathDirectionIncoming:
		dir = latticedb.SearchGraphIncoming
	case types.GraphShortestPathDirectionBoth:
		dir = latticedb.SearchGraphBoth
	}
	opts := latticedb.ShortestPathOptions{
		EdgeTypes: slices.Clone(request.EdgeTypes),
		Direction: dir,
		MaxHops:   request.MaxHops,
		AllPaths:  request.AllPaths,
		MaxWork:   uint64(MaxGraphQueryWork),
		MaxBytes:  uint64(request.MaxBytes),
	}
	rawPaths, err := tx.ShortestPathContext(ctx, fromID, toID, opts)
	if err != nil {
		return nil, err
	}
	out := make([]shortestPathRecord, len(rawPaths))
	for i, p := range rawPaths {
		out[i] = shortestPathRecord{NodeIDs: p.NodeIDs, Hops: p.Hops}
	}
	return out, nil
}
