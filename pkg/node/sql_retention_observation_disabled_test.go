//go:build !rhiza_local_testhooks

package node

import "testing"

func TestRetentionObservationDoesNotInspectProductionNode(t *testing.T) {
	var n *Node
	n.observeSQLRetention("production-no-op", nil)
}
