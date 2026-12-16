package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestPersistentVoterAzureConnectionString(t *testing.T) {
	cfg := types.ExecutionConfig{
		Members:          []types.NodeConfig{{ID: "a"}, {ID: "b"}, {ID: "c"}},
		ObjStoreProvider: "azure", ObjStoreBucket: "container",
		ObjStoreAzureConnectionString: "DefaultEndpointsProtocol=https;AccountName=account;AccountKey=dGVzdA==",
	}
	if configured, err := validateObjectStoreConfig(&cfg); err != nil || !configured {
		t.Errorf("connection string without separate account rejected: %v", err)
	}
	cfg.ObjStoreInsecure = true
	if _, err := validateObjectStoreConfig(&cfg); err == nil {
		t.Error("accepted insecure Azure configuration")
	}
	cfg.ObjStoreInsecure = false
	cfg.ObjStoreBucket = ""
	if _, err := validateObjectStoreConfig(&cfg); err == nil {
		t.Error("accepted missing Azure container")
	}
	cfg.ObjStoreProvider = ""
	if _, err := validateObjectStoreConfig(&cfg); err == nil {
		t.Error("silently selected disk-only mode for an incomplete Azure configuration")
	}
}

func persistentVoterConfigs(t *testing.T) []types.ExecutionConfig {
	t.Helper()
	return persistentVoterConfigsWithSockets(t, func(conn net.PacketConn) {
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func persistentVoterConfigsWithSockets(t *testing.T, own func(net.PacketConn)) []types.ExecutionConfig {
	t.Helper()
	members := make([]quepaxa.Member, 3)
	configs := make([]types.ExecutionConfig, 3)
	ids := make([]types.NodeID, 3)
	for i := range configs {
		dir := t.TempDir()
		id, err := PreparePersistentVoter(dir)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := PreparePersistentVoter(dir); err == nil {
			t.Fatal("prepared an existing disk twice")
		}
		conn, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := conn.LocalAddr().String()
		own(conn)
		ids[i] = id
		configs[i].DataDir = dir
		configs[i].PeerAddr = addr
	}
	cluster, err := PersistentClusterID(ids)
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range ids {
		token := "test-" + string(id)
		members[i] = peerMember(cluster, id, token)
		members[i].WALIdentity = string(id)
		members[i].PeerURL = "quic://" + configs[i].PeerAddr
		configs[i].NodeID = id
		configs[i].ClusterID = types.ClusterID(cluster)
		configs[i].Members = members
		configs[i].PeerToken = token
	}
	return configs
}

func TestPersistentVoterRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	configs := persistentVoterConfigs(t)
	members := configs[0].Members
	conflict := configs[0]
	conflict.Members = members[:2]
	if err := validatePersistentRoster(&conflict); err == nil {
		t.Fatal("accepted different voter set under same cluster ID")
	}
	nodes := make([]*Node, 3)
	defer func() {
		for _, n := range nodes {
			if n != nil {
				if err := n.Shutdown(); err != nil {
					t.Error(err)
				}
			}
		}
	}()
	start := func(i int) {
		t.Helper()
		nodes[i] = New(&configs[i])
		if err := nodes[i].Open(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for i := range nodes {
		start(i)
	}
	wait := func() {
		t.Helper()
		for _, n := range nodes {
			for !n.Ready() || n.core.Tip() < nodes[0].core.Tip() {
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(10 * time.Millisecond):
				}
			}
		}
	}
	wait()
	if err := nodes[2].Shutdown(); err != nil {
		t.Fatal(err)
	}
	nodes[2] = nil
	lost := configs[2]
	lost.DataDir = t.TempDir()
	if err := New(&lost).Open(ctx); !errors.Is(err, ErrVoterStateLost) {
		t.Fatalf("empty disk: %v", err)
	}
	if _, err := nodes[0].server.KVPut(ctx, network.KVMutationRequest{RequestID: "one", Key: "key", Value: []byte("value")}); err != nil {
		t.Fatal(err)
	}
	start(2)
	wait()
}

func TestPersistentVoterWALPressure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	configs := persistentVoterConfigs(t)
	var nodes []*Node
	stop := func() {
		for _, n := range nodes {
			if err := n.Shutdown(); err != nil {
				t.Error(err)
			}
		}
		nodes = nil
	}
	defer stop()
	start := func() {
		t.Helper()
		for i := range configs {
			configs[i].MaxWALBytes = 256 << 10
			n := New(&configs[i])
			if err := n.Open(ctx); err != nil {
				t.Fatal(err)
			}
			// Isolate admission under sustained pressure: all voters still
			// record mutations, but none acknowledges a peer's checkpoint.
			// Otherwise a timer tick can legitimately seal and trim this WAL.
			n.server.SetCheckpointPrepare(func(context.Context, quepaxa.NodeID, quepaxa.CheckpointSeal) error {
				return quepaxa.ErrQuorumUnavailable
			})
			nodes = append(nodes, n)
		}
		for _, n := range nodes {
			for !n.Ready() {
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(10 * time.Millisecond):
				}
			}
		}
	}
	start()
	value := bytes.Repeat([]byte("a"), 16384)
	put := func(i int) error {
		key := fmt.Sprintf("pressure-%d", i)
		_, err := nodes[0].server.KVPut(ctx, network.KVMutationRequest{RequestID: key, Key: key, Value: value})
		return err
	}
	const acked = 4
	for i := range acked {
		if err := put(i); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range nodes {
		for n.material.Tip() < acked {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	stop()
	start()
	verify := func(count int) {
		t.Helper()
		for _, n := range nodes {
			for i := range count {
				key := fmt.Sprintf("pressure-%d", i)
				got, err := n.server.KVGet(ctx, network.KVGetRequest{Key: key, Consistency: "local"})
				if err != nil || !got.Found || !bytes.Equal(got.Value, value) {
					t.Fatalf("reopen %s: found=%v err=%v", key, got.Found, err)
				}
			}
		}
	}
	verify(acked)
	// Exercise the real maintenance path after the restart instead of
	// assuming that the capacity check wins a race with its first tick.
	if err := nodes[0].advanceDiskCheckpoint(ctx, true); !errors.Is(err, quepaxa.ErrQuorumUnavailable) {
		t.Fatalf("checkpoint without peer acknowledgements: %v", err)
	}
	if slot, _, ok := nodes[0].core.LatestPreparedCheckpoint(); !ok || slot < acked {
		t.Fatalf("missing local checkpoint preparation: slot=%d ok=%v", slot, ok)
	}
	// No remote archive or certified disk checkpoint exists. Capacity pressure
	// cannot authorize trimming any part of the previously certified prefix.
	for i := acked; i < 32; i++ {
		err := put(i)
		if err == nil {
			continue
		}
		if !errors.Is(err, qlog.ErrCapacity) || errors.Is(err, network.ErrCommitUnknown) {
			t.Fatalf("write %d: %v", i, err)
		}
		for j, n := range nodes {
			c := n.wal.Capacity()
			if c.Limit != 256<<10 || c.Used > c.Limit || n.core.CompactionFloor() != 0 {
				t.Fatalf("voter %d: capacity=%+v floor=%d", j, c, n.core.CompactionFloor())
			}
			for slot := quepaxa.Slot(1); slot <= acked; slot++ {
				if _, ok := n.core.CertifiedValue(slot); !ok {
					t.Fatalf("voter %d lost certified slot %d", j, slot)
				}
			}
		}
		stop()
		start()
		verify(i)
		return
	}
	t.Fatal("did not reach WAL limit")
}
