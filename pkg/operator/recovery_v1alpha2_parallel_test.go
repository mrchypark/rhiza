package operator

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestAssessV1Alpha2QuorumParallelVoters(t *testing.T) {
	store, ref, _, _, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
	policy := AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}
	now := time.Now()
	for _, cancelRound := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		// No voter can return until all three have entered. The deadline
		// only bounds a broken implementation, not a latency assertion.
		entered := make(chan struct{})
		var started, finished atomic.Int32
		probe := func(ctx context.Context, pod object, _ types.ClusterID, _ quepaxa.NodeID, _ string) (network.VoterRecoveryStatus, bool) {
			defer finished.Add(1)
			if started.Add(1) == 3 {
				if cancelRound {
					cancel()
				}
				close(entered)
			}
			select {
			case <-ctx.Done():
				return network.VoterRecoveryStatus{}, false
			case <-entered:
			}
			uid := str(nested(pod, "metadata", "uid"))
			return network.VoterRecoveryStatus{Ready: true, Quorum: uid == "pod-2"}, uid != "pod-1"
		}
		health, err := AssessV1Alpha2Quorum(ctx, store, ref, "admin", policy, true, now, now.Add(-time.Minute), nil, probe)
		cancel()
		if started.Load() != 3 || finished.Load() != 3 {
			t.Fatalf("probes started=%d finished=%d", started.Load(), finished.Load())
		}
		if cancelRound {
			if !errors.Is(err, context.Canceled) || health.WriteAllowed || health.Decision == AutoRecover {
				t.Fatalf("canceled observation: %+v err=%v", health, err)
			}
			continue
		}
		if err != nil || health.Voters != 3 || health.Reachable != 2 || !health.QuorumVerified || !health.WriteAllowed || health.Decision != AutoDegraded {
			t.Fatalf("parallel observation: %+v err=%v", health, err)
		}
	}
}
