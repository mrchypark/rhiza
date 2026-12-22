package rhiza_test

import (
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

func TestOpenLearnerWithoutObjectStore(t *testing.T) {
	ctx := t.Context()
	objDir, addr := t.TempDir(), freeUDPAddr(t)
	members := []rhiza.Member{{ID: "n1", PeerURL: "quic://" + addr, PublicKey: rhiza.PeerPublicKey("peeronly", "n1", "peer")}}

	// OpenReadReplica must reject DisableObjectStore.
	if _, err := rhiza.OpenReadReplica(ctx, rhiza.ReplicaConfig{
		ClusterID: "peeronly", ReplicaID: "bad-oss", DataDir: t.TempDir(),
		Members: replicaMembers(t, "peeronly", members), DisableObjectStore: true,
	}); err == nil || !strings.Contains(err.Error(), "object store cannot be disabled") {
		t.Fatalf("expected OpenReadReplica rejection, got: %v", err)
	}

	voter, err := rhiza.Open(ctx, rhiza.Config{
		ClusterID: "peeronly", NodeID: "n1", DataDir: t.TempDir(), PeerAddr: addr,
		AdminToken: "admin", PeerToken: "peer", Members: members,
		ObjStoreProvider: "filesystem", ObjStoreDir: objDir, ObjStoreDurability: rhiza.ObjectStoreDurabilityBeforeAck,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer voter.Close()

	if _, err := voter.Execute(ctx, rhiza.ExecuteRequest{RequestID: "schema", SQL: "CREATE TABLE items(id INTEGER PRIMARY KEY, val TEXT)"}); err != nil {
		t.Fatal(err)
	}
	if _, err := voter.Execute(ctx, rhiza.ExecuteRequest{RequestID: "ins-1", SQL: "INSERT INTO items(id, val) VALUES (1, 'hello')"}); err != nil {
		t.Fatal(err)
	}

	learnerDir := t.TempDir()
	learnerCfg := rhiza.ReplicaConfig{
		ClusterID:          "peeronly",
		ReplicaID:          "observer",
		DataDir:            learnerDir,
		AdminToken:         "admin",
		Members:            replicaMembers(t, "peeronly", members),
		DisableObjectStore: true,
		SyncInterval:       time.Hour,
	}
	learner, err := rhiza.OpenLearner(ctx, learnerCfg)
	if err != nil {
		t.Fatalf("OpenLearner without object store failed: %v", err)
	}
	defer learner.Close()

	// ObjectStoreStats must be safe when bucket is nil.
	if stats := learner.ObjectStoreStats(); stats.Gets != 0 || stats.Uploads != 0 {
		t.Fatalf("expected zero object store stats, got: %+v", stats)
	}
	if status := learner.Status(); status.Source != "peer:n1" {
		t.Fatalf("expected peer:n1 source, got: %q", status.Source)
	}

	out, err := learner.Query(ctx, rhiza.QueryRequest{
		SQL: "SELECT val FROM items WHERE id = 1", Consistency: rhiza.ConsistencyLinearizable,
	})
	if err != nil || len(out.Rows) != 1 || out.Rows[0][0] != "hello" {
		t.Fatalf("learner SQL query = (%+v, %v), want hello", out, err)
	}

	if err := learner.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopening the same data directory with object store enabled must fail closed.
	learnerCfg.DisableObjectStore = false
	learnerCfg.ObjStoreProvider = "filesystem"
	learnerCfg.ObjStoreDir = objDir
	if _, err := rhiza.OpenLearner(ctx, learnerCfg); err == nil || !strings.Contains(err.Error(), "identity mismatch") {
		t.Fatalf("expected identity mismatch when flipping DisableObjectStore, got: %v", err)
	}
}
