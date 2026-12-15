package managedsql

import (
	"context"
	"database/sql"
	"net/url"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

// A read-only rebuild is not a new voter. Only the original three identities
// with their retained WALs may resume writes after this complete shutdown.
func TestManagedSQLColdQuorumRestartAndIndependentRestore(t *testing.T) {
	configs, fixture := sqlCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var hosts [3]*Host
	stop := func(i int) {
		t.Helper()
		h := hosts[i]
		hosts[i] = nil
		if err := fixture.closeHost(h); err != nil {
			t.Fatalf("close voter %d: %v", i, err)
		}
	}
	start := func() {
		t.Helper()
		for i, cfg := range configs {
			h, err := fixture.open(ctx, cfg)
			if err != nil {
				t.Fatalf("open voter %d: %v", i, err)
			}
			hosts[i] = h
			t.Cleanup(func() {
				if hosts[i] == h {
					if err := fixture.closeHost(h); err != nil {
						t.Error(err)
					}
				}
			})
		}
		for _, h := range hosts {
			readySQL(t, h)
		}
	}
	execute := func(i int, req ExecuteRequest) ExecuteResponse {
		t.Helper()
		r, err := hosts[i].Execute(ctx, req)
		if err != nil || r.Status != types.MutationCommitted {
			t.Fatalf("voter %d %s: %+v %v", i, req.RequestID, r, err)
		}
		return r
	}
	start()
	execute(0, ExecuteRequest{RequestID: "create", SQL: "CREATE TABLE cold(value TEXT NOT NULL)"})
	first := ExecuteRequest{RequestID: "first", SQL: "INSERT INTO cold VALUES ('before')"}
	a := execute(0, first)
	stop(0)
	second := ExecuteRequest{RequestID: "second", SQL: "INSERT INTO cold VALUES ('degraded')"}
	b := execute(1, second)
	stop(1)
	stop(2)

	cfg := configs[0].Runtime
	bucket, err := objstore.NewBucketForNamespace(ctx, objstore.Config{Provider: objstore.ProviderS3, Endpoint: cfg.ObjStoreEndpoint, Bucket: cfg.ObjStoreBucket, Region: cfg.ObjStoreRegion, Insecure: cfg.ObjStoreInsecure, AccessKey: cfg.ObjStoreAccessKey, SecretKey: cfg.ObjStoreSecretKey}, fixture.source.finalPrefix)
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	view, err := recovery.OpenReadOnlyViewForApplicationProtocol(ctx, bucket, fixture.source.finalPrefix, 1, quepaxa.Cluster{ConfigID: 1, Members: cfg.Members}, sqlpolicy.ManagedRequestMaterializationPolicy, types.DefaultIdempotencyWindowSlots, configs[0].Plan.ApplicationProtocol, cfg.EnableReconfiguration)
	if err != nil {
		t.Fatal(err)
	}
	if uint64(view.Tip()) < b.Slot {
		t.Fatalf("certified tip %d behind ACK %d", view.Tip(), b.Slot)
	}
	restored, err := recovery.PrepareReadOnlyRestoreForPolicy(ctx, view, filepath.Join(t.TempDir(), "fresh"), sqlpolicy.ManagedRequestMaterializationPolicy, types.DefaultIdempotencyWindowSlots)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite3", (&url.URL{Scheme: "file", Path: restored.SQLitePath, RawQuery: "mode=ro"}).String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const query = "SELECT group_concat(value, ',') FROM (SELECT value FROM cold ORDER BY rowid)"
	var got string
	if err := db.QueryRowContext(ctx, query).Scan(&got); err != nil || got != "before,degraded" {
		t.Fatalf("independent restore: %q %v", got, err)
	}

	start()
	for _, retry := range []struct {
		req ExecuteRequest
		ack ExecuteResponse
	}{{first, a}, {second, b}} {
		r := execute(0, retry.req)
		if !reflect.DeepEqual(r.MutationReceipt, retry.ack.MutationReceipt) {
			t.Fatalf("retry %s changed receipt: %+v vs %+v", retry.req.RequestID, r.MutationReceipt, retry.ack.MutationReceipt)
		}
	}
	c := execute(2, ExecuteRequest{RequestID: "third", SQL: "INSERT INTO cold VALUES ('resumed')"})
	if c.Slot <= b.Slot {
		t.Fatalf("new slot %d did not advance past %d", c.Slot, b.Slot)
	}
	for i, h := range hosts {
		rows, err := h.Query(ctx, QueryRequest{SQL: query, Consistency: "linearizable"})
		if err != nil || !reflect.DeepEqual(rows.Rows, [][]any{{"before,degraded,resumed"}}) {
			t.Fatalf("voter %d: %+v %v", i, rows, err)
		}
	}
}
