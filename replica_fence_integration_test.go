package rhiza_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

func TestFixedLearnerLinearizableGoAndHTTP(t *testing.T) {
	ctx := t.Context()
	dir, addr := t.TempDir(), freeUDPAddr(t)
	members := []rhiza.Member{{ID: "n1", PeerURL: "quic://" + addr, PublicKey: rhiza.PeerPublicKey("fence", "n1", "peer")}}
	voter, err := rhiza.Open(ctx, rhiza.Config{
		ClusterID: "fence", NodeID: "n1", DataDir: t.TempDir(), PeerAddr: addr,
		AdminToken: "admin", PeerToken: "peer", Members: members,
		ObjStoreProvider: "filesystem", ObjStoreDir: dir, ObjStoreDurability: rhiza.ObjectStoreDurabilityBeforeAck,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer voter.Close()
	reader, err := rhiza.OpenLearner(ctx, rhiza.ReplicaConfig{
		ClusterID: "fence", ReplicaID: "observer", DataDir: t.TempDir(), AdminToken: "admin",
		Members: replicaMembers(t, "fence", members), ObjStoreProvider: "filesystem", ObjStoreDir: dir, SyncInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err := voter.Execute(ctx, rhiza.ExecuteRequest{RequestID: "schema", SQL: "CREATE TABLE items(id INTEGER PRIMARY KEY)"}); err != nil {
		t.Fatal(err)
	}
	sql := rhiza.QueryRequest{SQL: "SELECT COUNT(*) FROM items", Consistency: rhiza.ConsistencyLinearizable}
	if out, err := reader.Query(ctx, sql); err != nil || len(out.Rows) != 1 || out.Rows[0][0] != int64(0) {
		t.Fatalf("SQL: %+v %v", out, err)
	}
	if _, err := voter.KVPut(ctx, rhiza.KVMutationRequest{RequestID: "put", Key: "key", Value: []byte("new")}); err != nil {
		t.Fatal(err)
	}
	kv := rhiza.KVGetRequest{Key: "key", Consistency: rhiza.ConsistencyLinearizable}
	if out, err := reader.KVGet(ctx, rhiza.KVGetRequest{Key: "key"}); err != nil || out.Found {
		t.Fatal("default read caught up unexpectedly", err)
	}
	if out, err := reader.KVGet(ctx, kv); err != nil || !out.Found || string(out.Value) != "new" {
		t.Fatalf("KV: %+v %v", out, err)
	}
	if _, err := voter.GraphExecute(ctx, rhiza.GraphCommand{RequestID: "node", Cypher: "CREATE (:Item {name: 'fresh'})"}); err != nil {
		t.Fatal(err)
	}
	graph := rhiza.GraphQueryRequest{Cypher: "MATCH (n:Item) RETURN n.name", Consistency: rhiza.ConsistencyLinearizable}
	if out, err := reader.GraphQuery(ctx, graph); err != nil || len(out.Rows) != 1 || out.Rows[0][0] != "fresh" {
		t.Fatalf("Graph: %+v %v", out, err)
	}
	for path, request := range map[string]any{"/sql/query": sql, "/kv/get": kv, "/graph/query": graph} {
		ack, err := voter.Execute(ctx, rhiza.ExecuteRequest{RequestID: "insert" + path, SQL: "INSERT INTO items DEFAULT VALUES"})
		if err != nil || ack.Status != "committed" || ack.Slot == 0 {
			t.Fatal("seed HTTP read", ack, err)
		}
		body, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		reader.ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body)))
		var result rhiza.QueryResponse
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &result) != nil || result.AppliedSlot < ack.Slot {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
		}
	}
}
