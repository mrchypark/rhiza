package node

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestPersistentVoterDiskCheckpointStaleGraph(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	configs, open := diskCheckpointVoterConfigs(t, ctx)
	voters := make([]*Node, len(configs))
	start := func(i int) {
		t.Helper()
		n := New(&configs[i])
		if err := open(n); err != nil {
			t.Fatalf("open voter %d: %v", i, err)
		}
		voters[i] = n
	}
	defer func() {
		for _, n := range voters {
			if n != nil {
				if err := n.Shutdown(); err != nil {
					t.Error(err)
				}
			}
		}
	}()
	wait := func(n *Node, slot uint64) {
		t.Helper()
		for !n.Ready() || uint64(n.core.CompactionFloor()) < slot || n.material.Tip() < slot {
			select {
			case <-ctx.Done():
				t.Fatalf("voter %s: floor=%d applied=%d want >=%d: %v", n.core.NodeID(), n.core.CompactionFloor(), n.material.Tip(), slot, ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	for i := range voters {
		configs[i].CheckpointInterval = 250 * time.Millisecond
		start(i)
	}
	for _, n := range voters {
		wait(n, 0)
	}
	const target = 2
	server := voters[0].server
	seed, err := server.GraphExecute(ctx, types.GraphCommand{RequestID: "disk-seed", Cypher: "CREATE (:DiskSeed {id: 'old'})"})
	if err != nil || seed.Status != types.MutationCommitted || seed.Slot == 0 {
		t.Fatalf("Graph seed: %+v err=%v", seed, err)
	}
	wait(voters[target], seed.Slot)
	stopTarget := func() {
		t.Helper()
		err := voters[target].Shutdown()
		voters[target] = nil
		if err != nil {
			t.Fatal(err)
		}
	}
	// Capture a closed live store, not the single-file checkpoint encoding.
	stopTarget()
	live := filepath.Join(configs[target].DataDir, "latticedb")
	scratch := t.TempDir()
	stale := filepath.Join(scratch, "stale")
	if err := os.CopyFS(stale, os.DirFS(live)); err != nil {
		t.Fatal(err)
	}
	start(target)
	wait(voters[target], seed.Slot)
	graph, err := server.GraphExecute(ctx, types.GraphCommand{RequestID: "disk-graph", Cypher: "CREATE (:DiskCut {id: 'saved'})"})
	if err != nil || graph.Status != types.MutationCommitted || graph.Slot <= seed.Slot {
		t.Fatalf("Graph write: %+v err=%v", graph, err)
	}
	var last uint64
	for _, request := range []network.ExecuteRequest{
		{RequestID: "disk-schema", SQL: "CREATE TABLE disk_cut (id INTEGER PRIMARY KEY)"},
		{RequestID: "disk-row", SQL: "INSERT INTO disk_cut VALUES (42)"},
	} {
		ack, err := server.Execute(ctx, request)
		if err != nil || ack.Status != types.MutationCommitted || ack.Slot <= graph.Slot {
			t.Fatalf("SQL write: %+v err=%v", ack, err)
		}
		last = ack.Slot
	}
	for _, n := range voters {
		wait(n, last)
	}
	check := func(n *Node) {
		t.Helper()
		rows, err := n.server.Query(ctx, network.QueryRequest{SQL: "SELECT id FROM disk_cut", Consistency: "local"})
		if err != nil || len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 || rows.Rows[0][0] != int64(42) {
			t.Fatalf("local SQL read: %+v err=%v", rows, err)
		}
		nodes, err := n.server.GraphQuery(ctx, network.GraphQueryRequest{Cypher: "MATCH (n:DiskCut) RETURN n.id", Consistency: "local"})
		if err != nil || len(nodes.Rows) != 1 || len(nodes.Rows[0]) != 1 || nodes.Rows[0][0] != "saved" {
			t.Fatalf("local Graph read: %+v err=%v", nodes, err)
		}
	}
	check(voters[target])
	stopTarget()
	// Only the live Graph directory regresses. The newer SQLite tip,
	// compacted WAL and certified snapshot pair must remain untouched.
	if err := os.Rename(live, filepath.Join(scratch, "current")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(stale, live); err != nil {
		t.Fatal(err)
	}
	start(target)
	wait(voters[target], last)
	check(voters[target])
}
