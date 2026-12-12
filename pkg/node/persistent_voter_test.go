package node

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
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

func TestPersistentVoterRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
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
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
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
