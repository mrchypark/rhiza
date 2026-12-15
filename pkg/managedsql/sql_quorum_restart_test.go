package managedsql

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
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
	firstCut := fixture.source.snapshot()
	stop(0)
	second := ExecuteRequest{RequestID: "second", SQL: "INSERT INTO cold VALUES ('degraded')"}
	b := execute(1, second)
	secondCut := fixture.source.snapshot()
	stop(1)
	stop(2)

	const query = "SELECT group_concat(value, ',') FROM (SELECT value FROM cold ORDER BY rowid)"
	restore := func(cut wireSnapshot, slot uint64) *materializer.Materializer {
		return restoreACKCut(t, ctx, configs[0], fixture.source.finalPrefix, cut, slot)
	}
	early := restore(firstCut, a.Slot)
	requireCutRows(t, ctx, early, query, "before")
	requireCutReceipt(t, ctx, early, types.MutationSQL, first.RequestID, a.MutationReceipt)
	// Negative control: the valid earlier publication lacks the second ACK,
	// even though graceful shutdown has now flushed the live store.
	if err := checkCutReceipt(ctx, early, types.MutationSQL, second.RequestID, b.MutationReceipt); !errors.Is(err, errMissingACK) {
		t.Fatalf("missing publication control: want missing ACK, got %v", err)
	}
	late := restore(secondCut, b.Slot)
	requireCutRows(t, ctx, late, query, "before,degraded")
	requireCutReceipt(t, ctx, late, types.MutationSQL, first.RequestID, a.MutationReceipt)
	requireCutReceipt(t, ctx, late, types.MutationSQL, second.RequestID, b.MutationReceipt)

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

func restoreACKCut(t *testing.T, ctx context.Context, config Config, prefix string, cut wireSnapshot, slot uint64) *materializer.Materializer {
	t.Helper()
	server, wire := sqlWireStore(t)
	wire.install(cut)
	cfg := config.Runtime
	bucket, err := objstore.NewBucketForNamespace(ctx, objstore.Config{Provider: objstore.ProviderS3, Endpoint: strings.TrimPrefix(server.URL, "http://"), Bucket: cfg.ObjStoreBucket, Region: cfg.ObjStoreRegion, Insecure: cfg.ObjStoreInsecure, AccessKey: cfg.ObjStoreAccessKey, SecretKey: cfg.ObjStoreSecretKey}, prefix)
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	view, err := recovery.OpenReadOnlyViewForApplicationProtocol(ctx, bucket, prefix, 1, quepaxa.Cluster{ConfigID: 1, Members: cfg.Members}, sqlpolicy.ManagedRequestMaterializationPolicy, types.DefaultIdempotencyWindowSlots, config.Plan.ApplicationProtocol, cfg.EnableReconfiguration)
	if err != nil {
		t.Fatal(err)
	}
	if uint64(view.Tip()) < slot {
		t.Fatalf("certified tip %d behind ACK %d", view.Tip(), slot)
	}
	restored, err := recovery.PrepareReadOnlyRestoreForPolicy(ctx, view, filepath.Join(t.TempDir(), "fresh"), sqlpolicy.ManagedRequestMaterializationPolicy, types.DefaultIdempotencyWindowSlots)
	if err != nil {
		t.Fatal(err)
	}
	db, err := materializer.OpenManagedSQLKVWithAppendOnlyOriginals(restored.SQLitePath, 1, types.DefaultIdempotencyWindowSlots)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

func requireCutRows(t *testing.T, ctx context.Context, db *materializer.Materializer, query, want string) {
	t.Helper()
	got, err := db.QueryResult(ctx, query, nil)
	if err != nil || !reflect.DeepEqual(got.Rows, [][]any{{want}}) {
		t.Fatalf("ACK snapshot rows: got %+v want %q: %v", got.Rows, want, err)
	}
}

var errMissingACK = errors.New("ACK missing from snapshot")

func checkCutReceipt(ctx context.Context, db *materializer.Materializer, kind types.MutationKind, id string, want types.MutationReceipt) error {
	got, found, err := db.RetainedRequestOriginal(ctx, kind, id)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: %s at slot %d", errMissingACK, id, want.Slot)
	}
	if got.Receipt != want {
		return fmt.Errorf("ACK snapshot %s: receipt=%+v want %+v", id, got.Receipt, want)
	}
	return nil
}

func requireCutReceipt(t *testing.T, ctx context.Context, db *materializer.Materializer, kind types.MutationKind, id string, want types.MutationReceipt) {
	t.Helper()
	if err := checkCutReceipt(ctx, db, kind, id, want); err != nil {
		t.Fatal(err)
	}
}
