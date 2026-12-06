//go:build rhiza_local_testhooks

package managedsql

import (
	"context"
	"fmt"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// ObserveHARole is test-only local preference data, never routing or admission authority.
func (h *Host) ObserveHARole(ctx context.Context) (quepaxa.HARoleObservation, error) {
	if h == nil {
		return quepaxa.HARoleObservation{}, fmt.Errorf("managed host unavailable")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.node == nil || h.admissionLifetime != nil && h.admissionLifetime.Err() != nil {
		return quepaxa.HARoleObservation{}, fmt.Errorf("managed host is closing or closed")
	}
	return h.node.ObserveHARole(ctx)
}
