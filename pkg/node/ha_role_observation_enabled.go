//go:build rhiza_local_testhooks

package node

import (
	"context"
	"fmt"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// ObserveHARole borrows the managed Core without admission, proposals, or network reads.
func (n *Node) ObserveHARole(ctx context.Context) (quepaxa.HARoleObservation, error) {
	binding, scoped, release, err := n.borrowInternalApplication(ctx)
	if err != nil {
		return quepaxa.HARoleObservation{}, err
	}
	defer release()
	if binding.core == nil {
		return quepaxa.HARoleObservation{}, fmt.Errorf("managed core unavailable")
	}
	if err := scoped.Err(); err != nil {
		return quepaxa.HARoleObservation{}, err
	}
	observed, err := binding.core.ObserveHARole()
	if err != nil {
		return quepaxa.HARoleObservation{}, err
	}
	if err := scoped.Err(); err != nil {
		return quepaxa.HARoleObservation{}, err
	}
	return observed, nil
}
