package rhiza

import (
	"context"
	"errors"

	"github.com/mrchypark/rhiza/pkg/node"
)

// CloseTransitionVoter closes one drained Local or fixed HA voter and publishes
// checkpoint/ and receipt.json together in a new private directory. The caller
// must own the parent exclusively and keep the source offline. Use a unique
// operation shared by all voters and the actual source pod UID.
//
// A successful call proves only this handle's close. Before import, independently
// prevent source recreation and require a matching operation, expected pod and
// voter identities, cluster, roster, mode, tip and prefix for every source.
// Check each receipt's manifestSHA256 against its own checkpoint/manifest;
// physical files can differ across voters. Receipts are not signatures or fences.
func CloseTransitionVoter(ctx context.Context, db *DB, operation, podUID, dir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if db == nil || db.node == nil {
		return errors.New("nil mode export handle")
	}
	plan, err := node.PrepareModeVoterExport(db.node, operation, podUID)
	if err != nil {
		return err
	}
	return closeModeExport(ctx, dir, plan, []*DB{db})
}
