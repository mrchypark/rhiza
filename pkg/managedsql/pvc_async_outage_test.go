package managedsql

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

// Exercise the runtime after registration, not PVC provisioning or restart.
func TestPVCAsyncManagedArchiveOutage(t *testing.T) {
	store, _ := sqlWireStore(t)
	var offline atomic.Bool
	denied := make(chan struct{}, 1)
	s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if offline.Load() {
			if strings.Contains(r.URL.Path, "/archive/") {
				select {
				case denied <- struct{}{}:
				default:
				}
			}
			w.WriteHeader(http.StatusForbidden)
			return
		}
		store.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(s3.Close)
	defer offline.Store(false)
	configs, f := sqlClusterWithIdentity(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol,
		3, types.ObjectStoreDurabilityAsync, true, func(f *sqlStatusFixture, id types.NodeID, _ int) string {
			return f.reservePeer(t, id)
		}, "", strings.TrimPrefix(s3.URL, "http://"))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var hosts []*Host
	for _, cfg := range configs {
		cfg.Runtime.ObjStoreSyncInterval = 100 * time.Millisecond
		h, err := f.open(ctx, cfg)
		if h != nil {
			t.Cleanup(func() {
				if err := f.closeHost(h); err != nil {
					t.Error(err)
				}
			})
		}
		if err != nil {
			t.Fatal(err)
		}
		hosts = append(hosts, h)
	}
	for _, h := range hosts {
		readySQL(t, h)
	}
	if _, err := hosts[0].Execute(ctx, ExecuteRequest{RequestID: "seed", SQL: "CREATE TABLE app(value TEXT)"}); err != nil {
		t.Fatal(err)
	}
	offline.Store(true)
	ack, err := hosts[0].Execute(ctx, ExecuteRequest{RequestID: "insert", SQL: "INSERT INTO app VALUES ('offline')"})
	if err != nil || ack.Status != types.MutationCommitted || ack.Slot == 0 {
		t.Fatalf("write: %+v err=%v", ack, err)
	}
	select {
	case <-denied:
	case <-ctx.Done():
		t.Fatal("no S3 access observed during outage")
	}
	second, err := hosts[0].Execute(ctx, ExecuteRequest{RequestID: "after-denial", SQL: "INSERT INTO app VALUES ('second')"})
	if err != nil || second.Status != types.MutationCommitted || second.Slot <= ack.Slot {
		t.Fatalf("write after S3 denial: %+v err=%v", second, err)
	}
	q, err := hosts[1].Query(ctx, QueryRequest{SQL: "SELECT value FROM app ORDER BY value", Consistency: "linearizable"})
	if err != nil || len(q.Rows) != 2 || q.Rows[0][0] != "offline" || q.Rows[1][0] != "second" {
		t.Fatalf("remote linearizable read: %+v err=%v", q, err)
	}
	offline.Store(false)
	cfg := configs[0].Runtime
	prefix := f.source.finalPrefix
	bucket, err := objectstore.NewBucketForNamespace(ctx, objectstore.Config{
		Provider: objectstore.ProviderS3, Endpoint: cfg.ObjStoreEndpoint, Bucket: cfg.ObjStoreBucket,
		Region: cfg.ObjStoreRegion, Insecure: cfg.ObjStoreInsecure, AccessKey: cfg.ObjStoreAccessKey, SecretKey: cfg.ObjStoreSecretKey,
	}, prefix)
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	reader, err := recovery.NewAppendOnlyManager(bucket, prefix, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	for uint64(reader.Tip()) < second.Slot {
		if err := reader.Load(ctx); err != nil {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("archive tip=%d want >= %d", reader.Tip(), second.Slot)
		case <-time.After(50 * time.Millisecond):
		}
	}
	t.Logf("recovered archive tip=%d second ACK=%d", reader.Tip(), second.Slot)
}
