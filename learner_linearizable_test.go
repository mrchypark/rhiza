package rhiza_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

func TestEmbeddedObjectStorageFixedLearnerLinearizableReads(t *testing.T) {
	switch os.Getenv("RHIZA_EMBEDDED_PROVIDER") {
	case "s3", "gcs", "azure":
	default:
		t.Skip("requires an isolated Floci provider")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	const cluster = "learner-reads"
	store := embeddedStoreConfig(t)
	store.Local, store.AdminToken = false, "reader"
	members, tokens := recoveryTestMembers(t, cluster, "peer")
	voters, _ := openRecoveryTestVoters(t, ctx, store, cluster, members, tokens)
	defer func() { closeRecoveryTestVoters(t, voters) }()
	writer, _, err := executeRecoveryTest(ctx, voters, rhiza.ExecuteRequest{
		RequestID: "schema", SQL: "CREATE TABLE items (name TEXT PRIMARY KEY)",
	})
	if err != nil {
		t.Fatal(err)
	}
	config := rhiza.ReplicaConfig{
		ClusterID: cluster, ReplicaID: "learner", DataDir: t.TempDir(), AdminToken: "reader",
		Members: replicaMembers(t, cluster, members), SyncInterval: time.Hour,
		ObjStoreProvider: store.ObjStoreProvider, ObjStoreBucket: store.ObjStoreBucket,
		ObjStoreEndpoint: store.ObjStoreEndpoint, ObjStoreRegion: store.ObjStoreRegion,
		ObjStoreAccessKey: store.ObjStoreAccessKey, ObjStoreSecretKey: store.ObjStoreSecretKey,
		ObjStoreInsecure: store.ObjStoreInsecure, ObjStoreServiceAccount: store.ObjStoreServiceAccount,
		ObjStoreAzureConnectionString: store.ObjStoreAzureConnectionString,
		ObjStoreAzureStorageAccount:   store.ObjStoreAzureStorageAccount,
	}
	learner, err := rhiza.OpenLearner(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer learner.Close()
	if learner.Status().Mode != rhiza.ReplicaModeLearner {
		t.Fatal(learner.Status())
	}
	// Each read must pick up a new committed value without an explicit Sync.
	const sql = "SELECT name FROM items"
	const cypher = "MATCH (n:Item) RETURN n.name"
	if _, err := writer.Execute(ctx, rhiza.ExecuteRequest{RequestID: "insert", SQL: "INSERT INTO items VALUES ('fresh')"}); err != nil {
		t.Fatal(err)
	}
	if before, err := learner.Query(ctx, rhiza.QueryRequest{SQL: sql, Consistency: "local"}); err != nil || len(before.Rows) != 0 {
		t.Fatalf("expected stale learner before barrier: %+v err=%v", before, err)
	}
	checkSQL := func(consistency string) {
		t.Helper()
		got, err := learner.Query(ctx, rhiza.QueryRequest{SQL: sql, Consistency: consistency})
		if err != nil || len(got.Rows) != 1 || got.Rows[0][0] != "fresh" {
			t.Fatalf("%s SQL: %+v err=%v", consistency, got, err)
		}
	}
	checkSQL("linearizable")
	if _, err := writer.KVPut(ctx, rhiza.KVMutationRequest{RequestID: "put", Key: "key", Value: []byte("value")}); err != nil {
		t.Fatal(err)
	}
	checkKV := func(consistency string) {
		t.Helper()
		got, err := learner.KVGet(ctx, rhiza.KVGetRequest{Key: "key", Consistency: consistency})
		if err != nil || !got.Found || string(got.Value) != "value" {
			t.Fatalf("%s KV: %+v err=%v", consistency, got, err)
		}
	}
	checkKV("linearizable")
	if _, err := writer.GraphExecute(ctx, rhiza.GraphCommand{RequestID: "graph", Cypher: "CREATE (:Item {name: 'node'})"}); err != nil {
		t.Fatal(err)
	}
	checkGraph := func(consistency string) {
		t.Helper()
		got, err := learner.GraphQuery(ctx, rhiza.GraphQueryRequest{Cypher: cypher, Consistency: consistency})
		if err != nil || len(got.Rows) != 1 || got.Rows[0][0] != "node" {
			t.Fatalf("%s graph: %+v err=%v", consistency, got, err)
		}
	}
	checkGraph("linearizable")
	checkHTTP := func(replica *rhiza.ReadReplica, consistency string, want int) {
		t.Helper()
		for _, tc := range []struct {
			path    string
			request any
			value   string
		}{
			{"/sql/query", rhiza.QueryRequest{SQL: sql, Consistency: consistency}, "fresh"},
			{"/kv/get", map[string]string{"key": "key", "consistency": consistency}, "dmFsdWU="},
			{"/graph/query", rhiza.GraphQueryRequest{Cypher: cypher, Consistency: consistency}, "node"},
		} {
			body, err := json.Marshal(tc.request)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, tc.path, bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			replica.ServeHTTP(rec, req)
			expected := tc.value
			if want == http.StatusServiceUnavailable {
				expected = "quorum_unavailable"
			}
			if rec.Code != want || !bytes.Contains(rec.Body.Bytes(), []byte(expected)) {
				t.Fatalf("%s %s: status=%d body=%s", consistency, tc.path, rec.Code, rec.Body)
			}
		}
	}
	checkHTTP(learner, "linearizable", http.StatusOK)
	config.ReplicaID, config.DataDir, config.AdminToken = "archive", t.TempDir(), ""
	archive, err := rhiza.OpenReadReplica(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	checkHTTP(archive, "local", http.StatusOK)
	checkHTTP(archive, "linearizable", http.StatusServiceUnavailable)

	// One live voter plus the learner cannot form a majority, even when
	// the learner has already applied everything in the shared archive.
	for len(voters) > 1 {
		last := len(voters) - 1
		if err := voters[last].Close(); err != nil {
			t.Fatal(err)
		}
		voters = voters[:last]
		if len(voters) == 2 {
			checkSQL("linearizable")
			checkKV("linearizable")
			checkGraph("linearizable")
			checkHTTP(learner, "linearizable", http.StatusOK)
		}
	}
	if _, err := learner.Query(ctx, rhiza.QueryRequest{SQL: sql, Consistency: "linearizable"}); !errors.Is(err, rhiza.ErrQuorumUnavailable) {
		t.Fatalf("minority SQL: %v", err)
	}
	if _, err := learner.KVGet(ctx, rhiza.KVGetRequest{Key: "key", Consistency: "linearizable"}); !errors.Is(err, rhiza.ErrQuorumUnavailable) {
		t.Fatalf("minority KV: %v", err)
	}
	if _, err := learner.GraphQuery(ctx, rhiza.GraphQueryRequest{Cypher: cypher, Consistency: "linearizable"}); !errors.Is(err, rhiza.ErrQuorumUnavailable) {
		t.Fatalf("minority graph: %v", err)
	}
	checkHTTP(learner, "linearizable", http.StatusServiceUnavailable)
	checkSQL("local")
	checkKV("local")
	checkGraph("local")
	checkHTTP(learner, "local", http.StatusOK)
}
