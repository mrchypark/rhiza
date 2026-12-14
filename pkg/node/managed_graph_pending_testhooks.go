//go:build rhiza_local_testhooks

package node

import (
	"context"
	"errors"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// StageGraphPendingForTest learns the source's certified prefix but leaves
// the last slot for the public operation that exercises native cancellation.
func (n *Node) StageGraphPendingForTest(ctx context.Context, prefix []quepaxa.DecidedValue) error {
	if len(prefix) == 0 || prefix[len(prefix)-1].Slot != quepaxa.Slot(len(prefix)) {
		return errors.New("expected a nonempty certified prefix starting at slot 1")
	}
	last := prefix[len(prefix)-1].Slot
	if tip := n.core.Tip(); tip < last {
		missing := prefix[tip:]
		for _, value := range missing {
			if err := n.validateExecutionPolicy(value.Value); err != nil {
				return err
			}
		}
		if err := n.core.AcceptCertifiedValues(missing); err != nil {
			return err
		}
	}
	if last > 1 {
		return n.replayLocalDecisionsThrough(ctx, last-1)
	}
	return nil
}
