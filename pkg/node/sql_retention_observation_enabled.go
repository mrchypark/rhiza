//go:build rhiza_local_testhooks

package node

import "github.com/mrchypark/rhiza/internal/localtesthooks"

func (n *Node) observeSQLRetention(stage string, err error) {
	progress := n.core.RuntimeProgressSnapshot()
	localtesthooks.ObserveRetention(localtesthooks.RetentionObservation{
		Stage: stage, Target: n.sqlRetentionBarrierTarget.Load(), Err: err,
		Applied: n.material.Tip(), Certified: uint64(progress.CertifiedTip), Recorder: uint64(progress.RecorderTip),
	})
}
