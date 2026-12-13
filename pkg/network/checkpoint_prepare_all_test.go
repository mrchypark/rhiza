package network

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestPrepareCheckpointAllRequiresEveryVoter(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	peers := newForegroundAPIPeers(t, t.TempDir())
	transport := peers.transports[0]
	seal := quepaxa.CheckpointSeal{
		ConfigID: 1, Index: 1, RootHash: [32]byte{1}, StateHash: [32]byte{2},
		PrefixHash: [32]byte{3}, NextLeaderOrder: []quepaxa.NodeID{"n1", "n2", "n3"},
	}
	prepare := func(_ context.Context, from quepaxa.NodeID, got quepaxa.CheckpointSeal) error {
		if from != "n1" || got.RootHash != seal.RootHash {
			return errors.New("wrong checkpoint")
		}
		return nil
	}
	peers.servers["n2"].SetCheckpointPrepare(prepare)
	peers.servers["n3"].SetCheckpointPrepare(func(context.Context, quepaxa.NodeID, quepaxa.CheckpointSeal) error {
		return errors.New("disk not prepared")
	})
	if err := transport.PrepareCheckpoint(ctx, seal); err != nil {
		t.Fatalf("ordinary checkpoint lost quorum behavior: %v", err)
	}
	if err := transport.PrepareCheckpointQuorum(ctx, seal); err != nil {
		t.Fatalf("two disks prepared: %v", err)
	}
	peers.servers["n2"].SetCheckpointPrepare(func(context.Context, quepaxa.NodeID, quepaxa.CheckpointSeal) error {
		return errors.New("disk unavailable")
	})
	if err := transport.PrepareCheckpointQuorum(ctx, seal); !errors.Is(err, quepaxa.ErrQuorumUnavailable) {
		t.Fatalf("only caller prepared: %v", err)
	}
	peers.servers["n2"].SetCheckpointPrepare(prepare)
	if err := transport.PrepareCheckpointAll(ctx, seal); !errors.Is(err, quepaxa.ErrQuorumUnavailable) {
		t.Fatalf("one disk refused: %v", err)
	}
	peers.servers["n3"].SetCheckpointPrepare(prepare)
	if err := transport.PrepareCheckpointAll(ctx, seal); err != nil {
		t.Fatalf("all disks prepared: %v", err)
	}
	for _, order := range [][]quepaxa.NodeID{{"n1", "n2"}, {"n1", "n2", "n2"}, {"n1", "n2", "other"}} {
		invalid := seal
		invalid.NextLeaderOrder = order
		if err := transport.PrepareCheckpointQuorum(ctx, invalid); err == nil {
			t.Fatalf("accepted quorum with voter order %v", order)
		}
		if err := transport.PrepareCheckpointAll(ctx, invalid); err == nil {
			t.Fatalf("accepted voter order %v", order)
		}
	}
	duplicate := peers.config
	duplicate.Members = append(duplicate.Members, duplicate.Members[0])
	invalid := NewTransport(transport.clusterID, transport.localID, &duplicate, transport.peerToken)
	defer invalid.Close()
	if err := invalid.PrepareCheckpointQuorum(ctx, seal); err == nil {
		t.Fatal("duplicate member collapsed into apparent quorum")
	}
	if err := invalid.PrepareCheckpointAll(ctx, seal); err == nil {
		t.Fatal("duplicate member collapsed into apparent unanimity")
	}

	entered := make(chan struct{})
	peers.servers["n3"].SetCheckpointPrepare(func(call context.Context, _ quepaxa.NodeID, _ quepaxa.CheckpointSeal) error {
		close(entered)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-call.Done():
			return call.Err()
		}
	})
	done := make(chan error, 1)
	go func() { done <- transport.PrepareCheckpointAll(ctx, seal) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("returned without the last voter: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled preparation: %v", err)
	}
}
