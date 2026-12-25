//go:build rhiza_legacy_latticedb

package materializer

import (
	"context"
	"fmt"

	latticedb "github.com/mrchypark/latticedb-go"
	"github.com/mrchypark/rhiza/internal/types"
)

type shortestPathRecord struct {
	NodeIDs []uint64
	Hops    uint8
}

func shortestPathInTx(context.Context, *latticedb.Tx, uint64, uint64, types.GraphShortestPathRequest) ([]shortestPathRecord, error) {
	return nil, fmt.Errorf("graph shortest path requires latticedb-go v0.19.0+")
}
