package network

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestPreVerifyCheckpointFansOutBestEffort(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	peers := newForegroundAPIPeers(t, t.TempDir())
	transport := peers.transports[0]
	seal := quepaxa.CheckpointSeal{
		ConfigID: 1, Index: 1, RootHash: [32]byte{7}, StateHash: [32]byte{8},
		PrefixHash: [32]byte{9}, NextLeaderOrder: []quepaxa.NodeID{"n1", "n2", "n3"},
	}
	encoded, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}

	var n2Calls, n3Calls atomic.Int32
	peers.servers["n2"].SetCheckpointPreVerifier(func(_ context.Context, got quepaxa.CheckpointSeal) error {
		if got.RootHash != seal.RootHash || got.StateHash != seal.StateHash || got.Index != seal.Index {
			return errors.New("seal mismatch")
		}
		n2Calls.Add(1)
		return nil
	})
	peers.servers["n3"].SetCheckpointPreVerifier(func(_ context.Context, got quepaxa.CheckpointSeal) error {
		if got.RootHash != seal.RootHash {
			return errors.New("seal mismatch")
		}
		n3Calls.Add(1)
		return nil
	})

	transport.PreVerifyCheckpoint(ctx, encoded)
	if n2Calls.Load()+n3Calls.Load() < 1 {
		t.Fatalf("expected at least quorum peer pre-verified, got n2=%d n3=%d", n2Calls.Load(), n3Calls.Load())
	}

	// Best-effort quorum early-return: even if n3 hangs indefinitely, n2
	// succeeding satisfies the 3-node quorum (self + 1 peer) and returns fast.
	releaseN3 := make(chan struct{})
	defer close(releaseN3)
	n2Before := n2Calls.Load()
	peers.servers["n3"].SetCheckpointPreVerifier(func(callCtx context.Context, _ quepaxa.CheckpointSeal) error {
		select {
		case <-callCtx.Done():
			return callCtx.Err()
		case <-releaseN3:
			return nil
		}
	})
	start := time.Now()
	transport.PreVerifyCheckpoint(ctx, encoded)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("PreVerifyCheckpoint stalled on slow follower: elapsed=%s", elapsed)
	}
	if n2Calls.Load() <= n2Before {
		t.Fatalf("expected healthy peer pre-verified despite slow follower, before=%d after=%d", n2Before, n2Calls.Load())
	}
}
