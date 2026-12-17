package node

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/peertest"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/quic-go/quic-go"
)

func diskCheckpointVoterConfigs(t *testing.T, ctx context.Context) ([]types.ExecutionConfig, func(*Node) error) {
	t.Helper()
	// Keep the exact sockets advertised in the roster bound through shutdown.
	peers := make(map[string]*quic.Transport)
	configs := persistentVoterConfigsWithSockets(t, func(conn net.PacketConn) {
		peer := &quic.Transport{Conn: conn}
		peers[conn.LocalAddr().String()] = peer
		t.Cleanup(func() {
			if err := errors.Join(peer.Close(), conn.Close()); err != nil {
				t.Error(err)
			}
		})
	})
	// Reopen by endpoint, not slice position: tests may reorder voters.
	return configs, func(n *Node) error {
		cfg := n.config
		return n.Open(peertest.WithTransport(ctx, string(cfg.ClusterID), string(cfg.NodeID), cfg.PeerAddr, peers[cfg.PeerAddr]))
	}
}

func openDiskCheckpointVoters(t *testing.T, ctx context.Context) ([]*Node, func(*Node) error) {
	t.Helper()
	configs, open := diskCheckpointVoterConfigs(t, ctx)
	var voters []*Node
	t.Cleanup(func() {
		for _, n := range voters {
			if n != nil {
				if err := n.Shutdown(); err != nil {
					t.Error(err)
				}
			}
		}
	})
	for i := range configs {
		n := New(&configs[i])
		if err := open(n); err != nil {
			t.Fatal(err)
		}
		voters = append(voters, n)
	}
	for _, v := range voters {
		for !v.Ready() {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	for i := range voters {
		if voters[i].core.NodeID() < voters[0].core.NodeID() {
			voters[i], voters[0] = voters[0], voters[i]
		}
	}
	return voters, open
}

func stopDiskCheckpointFollowers(t *testing.T, voters []*Node) {
	t.Helper()
	for i := 1; i < len(voters); i++ {
		if err := voters[i].Shutdown(); err != nil {
			t.Fatal(err)
		}
		voters[i] = nil
	}
}

func TestPersistentVoterDiskCheckpointMinorityCannotSeal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	voters, _ := openDiskCheckpointVoters(t, ctx)
	n := voters[0]
	ack, err := n.server.KVPut(ctx, network.KVMutationRequest{Key: "minority", RequestID: "minority", Value: []byte("persist")})
	if err != nil || ack.Slot == 0 {
		t.Fatalf("seed: %+v err=%v", ack, err)
	}
	stopDiskCheckpointFollowers(t, voters)
	// A local snapshot is not a quorum. Drive the actual checkpoint path,
	// without waiting for the normal maintenance timer.
	attempt, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	if err := n.advanceDiskCheckpoint(attempt, true); err == nil {
		t.Fatal("checkpoint succeeded with only one voter")
	}
	if index, _, ok := n.core.LatestPreparedCheckpoint(); !ok || uint64(index) < ack.Slot {
		t.Fatalf("did not exercise local preparation: index=%d ok=%t", index, ok)
	}
	if _, sealed, err := n.core.LatestCheckpointSeal(); err != nil || sealed || n.core.CompactionFloor() != 0 {
		t.Fatalf("minority: sealed=%v floor=%d err=%v", sealed, n.core.CompactionFloor(), err)
	}
	if _, ok := n.core.PrefixHash(quepaxa.Slot(ack.Slot)); !ok {
		t.Fatal("minority lost acknowledged history")
	}
}

func TestPersistentVoterDiskCheckpointRevalidatesPreparedFiles(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	voters, _ := openDiskCheckpointVoters(t, ctx)
	n := voters[0]
	var cut, last quepaxa.Slot
	for _, key := range []string{"before", "after"} {
		ack, err := n.server.KVPut(ctx, network.KVMutationRequest{Key: key, RequestID: key, Value: []byte(key)})
		if err != nil {
			t.Fatal(err)
		}
		last = quepaxa.Slot(ack.Slot)
		if cut == 0 {
			cut = last
		}
	}
	for n.material.Tip() < uint64(last) {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	// Maintenance can propose an already prepared cut on any tick. Remove
	// quorum before preparation so the missing file belongs to an unsealed cut.
	stopDiskCheckpointFollowers(t, voters)
	seal, err := n.diskSeal(cut)
	if err != nil {
		t.Fatal(err)
	}
	prepare := func() error { return n.prepareDiskCheckpoint(ctx, n.core.NodeID(), seal) }
	if err := prepare(); err != nil {
		t.Fatal(err)
	}
	files, err := n.diskFiles(seal)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := n.openMaterializer(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	if err := restored.RestoreCheckpoint(ctx, files); err != nil {
		t.Fatal(err)
	}
	if restored.Tip() != uint64(cut) || n.material.Tip() <= restored.Tip() {
		t.Fatal("did not isolate historical cut")
	}
	if err := os.Remove(files[0].Path); err != nil {
		t.Fatal(err)
	}
	if err := n.core.RequirePreparedCheckpoint(seal); err != nil {
		t.Fatal(err)
	}
	if err := prepare(); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("prepared marker hid missing file: %v", err)
	}
	if err := n.recoverDiskCheckpoint(ctx); err == nil {
		t.Fatal("restart accepted incomplete prepared root")
	}
	if _, sealed, err := n.core.LatestCheckpointSeal(); err != nil || sealed || n.core.CompactionFloor() != 0 {
		t.Fatalf("prepared cut: sealed=%v floor=%d err=%v", sealed, n.core.CompactionFloor(), err)
	}
}
