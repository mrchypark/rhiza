package benchmarks

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/node"
)

// Disk-only HA requires real prepared WAL identities. Give the two S3 lanes
// the same fixed-roster provisioning and map n0..n2 to stable identity ranks.
func TestPrepareAsyncRoster(t *testing.T) {
	root := os.Getenv("RHIZA_BENCH_ROSTER_DIR")
	if root == "" {
		t.Skip("no disposable voter directories requested")
	}
	basePort := func(key string) int {
		port, err := strconv.Atoi(os.Getenv(key))
		if err != nil || port < 1 || port > 65533 {
			t.Fatalf("invalid %s", key)
		}
		return port
	}
	httpPort, peerPort := basePort("RHIZA_BENCH_HTTP"), basePort("RHIZA_BENCH_PEER")
	ids := make([]rhiza.NodeID, 3)
	dirs := make(map[rhiza.NodeID]string)
	for i := range ids {
		dir, err := os.MkdirTemp(root, "prepare-")
		if err != nil {
			t.Fatal(err)
		}
		id, err := node.PreparePersistentVoter(dir)
		if err != nil {
			t.Fatal(err)
		}
		ids[i], dirs[id] = id, dir
	}
	slices.Sort(ids)
	cluster, err := node.PersistentClusterID(ids)
	if err != nil {
		t.Fatal(err)
	}
	var members []rhiza.Member
	for i, id := range ids {
		if err := os.Rename(dirs[id], filepath.Join(root, fmt.Sprintf("node-%d", i))); err != nil {
			t.Fatal(err)
		}
		members = append(members, rhiza.Member{
			ID: id, WALIdentity: string(id),
			URL:       fmt.Sprintf("http://127.0.0.1:%d", httpPort+i),
			PeerURL:   fmt.Sprintf("quic://127.0.0.1:%d", peerPort+i),
			PublicKey: rhiza.PeerPublicKey(cluster, string(id), fmt.Sprintf("n%d-token", i)),
		})
	}
	data, err := json.Marshal(map[string]any{"cluster": cluster, "members": members})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "roster.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestAsyncRosterBinding(t *testing.T) {
	root := t.TempDir()
	t.Setenv("RHIZA_BENCH_ROSTER_DIR", root)
	t.Setenv("RHIZA_BENCH_HTTP", "18100")
	t.Setenv("RHIZA_BENCH_PEER", "19100")
	t.Run("provision", TestPrepareAsyncRoster)
	data, err := os.ReadFile(filepath.Join(root, "roster.json"))
	if err != nil {
		t.Fatal(err)
	}
	var roster struct {
		Cluster string
		Members []rhiza.Member
	}
	if err := json.Unmarshal(data, &roster); err != nil || len(roster.Members) != 3 {
		t.Fatalf("invalid roster: %v", err)
	}
	for i, member := range roster.Members {
		id, err := node.PersistentVoterID(filepath.Join(root, fmt.Sprintf("node-%d", i)))
		if err != nil || member.ID != id || member.WALIdentity != string(id) ||
			member.PublicKey != rhiza.PeerPublicKey(roster.Cluster, string(id), fmt.Sprintf("n%d-token", i)) {
			t.Fatalf("invalid binding n%d: %v", i, err)
		}
	}
}
