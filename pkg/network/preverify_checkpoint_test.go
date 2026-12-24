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
	if n2Calls.Load() != 1 || n3Calls.Load() != 1 {
		t.Fatalf("expected both peers pre-verified once, got n2=%d n3=%d", n2Calls.Load(), n3Calls.Load())
	}

	// Best-effort: one peer failing or lacking a pre-verifier does not prevent
	// the healthy peer from being pre-verified.
	peers.servers["n3"].SetCheckpointPreVerifier(nil)
	transport.PreVerifyCheckpoint(ctx, encoded)
	if n2Calls.Load() != 2 {
		t.Fatalf("expected healthy peer pre-verified despite peer error, got n2=%d", n2Calls.Load())
	}
}
