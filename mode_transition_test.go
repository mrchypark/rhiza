package rhiza_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/node"
)

func modeVoterConfigs(t *testing.T) []rhiza.Config {
	t.Helper()
	configs := make([]rhiza.Config, 3)
	ids := make([]rhiza.NodeID, len(configs))
	for i := range configs {
		dir := t.TempDir()
		id, err := node.PreparePersistentVoter(dir)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
		configs[i] = rhiza.Config{NodeID: string(id), DataDir: dir, PeerToken: "test-" + string(id), PeerAddr: freeUDPAddr(t)}
	}
	cluster, err := node.PersistentClusterID(ids)
	if err != nil {
		t.Fatal(err)
	}
	members := make([]rhiza.Member, len(ids))
	for i, cfg := range configs {
		members[i] = rhiza.Member{ID: ids[i], WALIdentity: cfg.NodeID, PeerURL: "quic://" + cfg.PeerAddr, PublicKey: rhiza.PeerPublicKey(cluster, cfg.NodeID, cfg.PeerToken)}
		configs[i].ClusterID, configs[i].Members = cluster, members
	}
	return configs
}

func withModeDBs(t *testing.T, ctx context.Context, configs []rhiza.Config, checkpoint string, run func([]*rhiza.DB)) {
	t.Helper()
	var dbs []*rhiza.DB
	defer func() {
		for i, db := range dbs {
			if err := db.Close(); err != nil {
				t.Errorf("close %s: %v", configs[i].NodeID, err)
			}
		}
	}()
	for _, cfg := range configs {
		db, err := rhiza.Open(ctx, cfg)
		if err != nil {
			t.Fatalf("open %s: %v", cfg.NodeID, err)
		}
		dbs = append(dbs, db)
	}
	for _, db := range dbs {
		membershipWaitReady(t, ctx, db)
	}
	run(dbs)
	if checkpoint != "" {
		if err := rhiza.CloseForTransition(ctx, checkpoint, dbs...); err != nil {
			t.Fatalf("close for transition: %v", err)
		}
		dbs = nil
	}
}

type modeWrite struct {
	name           string
	sql, kv, graph rhiza.MutationReceipt
}

func writeModeData(t *testing.T, ctx context.Context, db *rhiza.DB, name string) modeWrite {
	t.Helper()
	sql, err := db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "sql-" + name, SQL: "INSERT INTO items VALUES (?)", Args: []any{name}})
	if err != nil {
		t.Fatalf("insert %s: %v", name, err)
	}
	kv, err := db.KVPut(ctx, rhiza.KVMutationRequest{RequestID: "kv-" + name, Key: name, Value: []byte(name)})
	if err != nil {
		t.Fatalf("put %s: %v", name, err)
	}
	graph, err := db.GraphExecute(ctx, rhiza.GraphCommand{RequestID: "graph-" + name, Cypher: "CREATE (:Item {name: $name})", Args: map[string]any{"name": name}})
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	return modeWrite{name, sql.MutationReceipt, kv.MutationReceipt, graph.MutationReceipt}
}

func checkModeData(t *testing.T, ctx context.Context, dbs []*rhiza.DB, writes ...modeWrite) {
	t.Helper()
	for i, db := range dbs {
		// Wait for local SQLite publication of the last graph slot. A follower
		// can briefly have the graph update but not its published receipt.
		last := writes[len(writes)-1]
		for {
			status, err := db.RequestStatus(ctx, rhiza.RequestStatusRequest{Kind: "sql", RequestID: "sql-" + last.name})
			if err != nil {
				t.Fatal(err)
			}
			if status.Tip >= last.graph.Slot {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("node %d waiting for slot %d, tip=%d: %v", i, last.graph.Slot, status.Tip, ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
		for _, w := range writes {
			for kind, want := range map[string]rhiza.MutationReceipt{"sql": w.sql, "kv": w.kv, "graph": w.graph} {
				req := rhiza.RequestStatusRequest{Kind: kind, RequestID: kind + "-" + w.name}
				got, err := db.RequestStatus(ctx, req)
				if err != nil || got.State != "committed" || got.Receipt == nil || *got.Receipt != want || want.Slot == 0 {
					t.Fatalf("node %d %s status=%s receipt=%+v want=%+v err=%v", i, req.RequestID, got.State, got.Receipt, want, err)
				}
			}
			rows, err := db.Query(ctx, rhiza.QueryRequest{SQL: "SELECT name FROM items WHERE name = ?", Args: []any{w.name}, Consistency: rhiza.ConsistencyLocal})
			if err != nil || len(rows.Rows) != 1 || rows.Rows[0][0] != w.name {
				t.Fatalf("node %d SQL %s: %+v %v", i, w.name, rows, err)
			}
			kv, err := db.KVGet(ctx, rhiza.KVGetRequest{Key: w.name, Consistency: rhiza.ConsistencyLocal})
			if err != nil || !kv.Found || string(kv.Value) != w.name {
				t.Fatalf("node %d KV %s: %+v %v", i, w.name, kv, err)
			}
			graph, err := db.GraphQuery(ctx, rhiza.GraphQueryRequest{Cypher: "MATCH (n:Item) WHERE n.name = $name RETURN n.name", Args: map[string]any{"name": w.name}, Consistency: rhiza.ConsistencyLocal})
			if err != nil || len(graph.Rows) != 1 || graph.Rows[0][0] != w.name {
				t.Fatalf("node %d Graph %s: %+v %v", i, w.name, graph, err)
			}
		}
	}
}

func TestModeTransitionRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	local := func() rhiza.Config {
		return rhiza.Config{Local: true, NodeID: "local", DataDir: filepath.Join(t.TempDir(), "data")}
	}
	toHA := filepath.Join(t.TempDir(), "to-ha")
	toLocal := filepath.Join(t.TempDir(), "to-local")
	var first, second, third modeWrite
	source := local()
	source.ObjStoreProvider, source.ObjStoreDir = "filesystem", t.TempDir()
	source.ObjStoreDurability, source.ObjStoreSyncInterval = rhiza.ObjectStoreDurabilityAsync, time.Hour
	withModeDBs(t, ctx, []rhiza.Config{source}, toHA, func(dbs []*rhiza.DB) {
		if _, err := dbs[0].Execute(ctx, rhiza.ExecuteRequest{RequestID: "schema", SQL: "CREATE TABLE items (name TEXT PRIMARY KEY)"}); err != nil {
			t.Fatal(err)
		}
		first = writeModeData(t, ctx, dbs[0], "local")
		checkModeData(t, ctx, dbs, first)
	})
	ha := modeVoterConfigs(t)
	if err := rhiza.RestoreModeCheckpoint(ctx, toHA, ha[:2]...); err == nil {
		t.Fatal("accepted incomplete HA target roster")
	}
	if err := rhiza.RestoreModeCheckpoint(ctx, toHA, ha...); err != nil {
		t.Fatalf("restore HA: %v", err)
	}
	withModeDBs(t, ctx, ha, "", func(dbs []*rhiza.DB) {
		if err := rhiza.CloseForTransition(ctx, toLocal, dbs[:2]...); err == nil {
			t.Fatal("exported a partial source roster")
		}
		checkModeData(t, ctx, dbs, first)
		if retry := writeModeData(t, ctx, dbs[1], first.name); retry != first {
			t.Fatalf("Local retry changed receipts: %+v vs %+v", retry, first)
		}
		second = writeModeData(t, ctx, dbs[0], "ha")
		if second.sql.Slot <= first.graph.Slot {
			t.Fatal("HA reused a Local slot")
		}
		checkModeData(t, ctx, dbs, first, second)
	})
	withModeDBs(t, ctx, ha, toLocal, func(dbs []*rhiza.DB) {
		checkModeData(t, ctx, dbs, first, second)
	})
	target := local()
	if err := rhiza.RestoreModeCheckpoint(ctx, toLocal, target); err != nil {
		t.Fatalf("restore Local: %v", err)
	}
	target.ObjStoreProvider, target.ObjStoreDir = "filesystem", t.TempDir()
	withModeDBs(t, ctx, []rhiza.Config{target}, "", func(dbs []*rhiza.DB) {
		checkModeData(t, ctx, dbs, first, second)
		if retry := writeModeData(t, ctx, dbs[0], second.name); retry != second {
			t.Fatalf("HA retry changed receipts: %+v vs %+v", retry, second)
		}
		third = writeModeData(t, ctx, dbs[0], "returned")
		if third.sql.Slot <= second.graph.Slot {
			t.Fatal("Local reused an HA slot")
		}
		checkModeData(t, ctx, dbs, first, second, third)
	})
	withModeDBs(t, ctx, []rhiza.Config{target}, "", func(dbs []*rhiza.DB) {
		checkModeData(t, ctx, dbs, first, second, third)
	})

	// Recover solely from the new Local archive without access to the old WAL.
	target.DataDir = t.TempDir()
	withModeDBs(t, ctx, []rhiza.Config{target}, "", func(dbs []*rhiza.DB) {
		checkModeData(t, ctx, dbs, first, second, third)
	})

	// Corrupt a payload byte without changing the file size or relying on
	// checkpoint filenames. The intact checkpoint was restored above.
	var payload string
	var size int64
	if err := filepath.Walk(toLocal, func(path string, info os.FileInfo, err error) error {
		if err == nil && info.Mode().IsRegular() && info.Size() > size {
			payload, size = path, info.Size()
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(payload)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)/2] ^= 1
	if err := os.WriteFile(payload, data, 0600); err != nil {
		t.Fatal(err)
	}
	rejected := local()
	if err := rhiza.RestoreModeCheckpoint(ctx, toLocal, rejected); err == nil {
		t.Fatal("restored a tampered checkpoint")
	}
	if _, err := os.Stat(rejected.DataDir); !os.IsNotExist(err) {
		t.Fatalf("invalid checkpoint left a destination: %v", err)
	}
}
