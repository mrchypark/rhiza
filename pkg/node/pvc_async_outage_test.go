package node

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func TestPVCAsyncArchiveOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	store := &managedTestObjectStore{objects: make(map[string][]byte)}
	var offline atomic.Bool
	var denied atomic.Int64
	s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if offline.Load() {
			denied.Add(1)
			w.WriteHeader(http.StatusForbidden)
			return
		}
		store.serve(w, r)
	}))
	t.Cleanup(s3.Close)
	defer offline.Store(false)
	configs := persistentVoterConfigs(t)
	var voters []*Node
	for i := range configs {
		cfg := &configs[i]
		cfg.ObjStoreProvider, cfg.ObjStoreBucket = "s3", "bucket"
		cfg.ObjStoreEndpoint = strings.TrimPrefix(s3.URL, "http://")
		cfg.ObjStoreAccessKey, cfg.ObjStoreSecretKey = "test", "test"
		cfg.ObjStoreInsecure = true
		cfg.ObjStoreRegion = "us-east-1"
		cfg.ObjStoreDurability = types.ObjectStoreDurabilityAsync
		cfg.ObjStoreSyncInterval = 100 * time.Millisecond
		n := New(cfg)
		if err := n.Open(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := n.Shutdown(); err != nil {
				t.Error(err)
			}
		})
		voters = append(voters, n)
	}
	for _, n := range voters {
		for !n.Ready() {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	writer := voters[0]
	put := func(key string) quepaxa.Slot {
		t.Helper()
		ack, err := writer.server.KVPut(ctx, network.KVMutationRequest{Key: key, RequestID: key, Value: []byte(key)})
		if err != nil || ack.Slot == 0 || ack.Status != types.MutationCommitted {
			t.Fatalf("put %s: %+v err=%v", key, ack, err)
		}
		return quepaxa.Slot(ack.Slot)
	}
	if err := writer.archive.SyncThrough(ctx, writer.core, put("seed")); err != nil {
		t.Fatal(err)
	}
	offline.Store(true)
	slot := put("offline")
	if err := writer.archive.SyncThrough(ctx, writer.core, slot); err == nil || ctx.Err() != nil || writer.archive.Tip() >= slot || denied.Load() == 0 {
		t.Fatalf("archive not isolated: tip=%d slot=%d error=%v", writer.archive.Tip(), slot, err)
	}
	second := put("after-denial")
	if second <= slot {
		t.Fatalf("second ACK slot %d <= %d", second, slot)
	}
	for _, key := range []string{"offline", "after-denial"} {
		got, err := voters[1].server.KVGet(ctx, network.KVGetRequest{Key: key, Consistency: "linearizable"})
		if err != nil || !got.Found || string(got.Value) != key || got.AppliedSlot < uint64(second) {
			t.Fatalf("remote linearizable read %q: %+v err=%v", key, got, err)
		}
	}
	offline.Store(false)
	reader := recovery.NewManager(writer.bucket, string(configs[0].ClusterID), 1)
	defer reader.Close()
	for reader.Tip() < second {
		if err := reader.Load(ctx); err != nil {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("archive tip=%d want >= %d", reader.Tip(), second)
		case <-time.After(50 * time.Millisecond):
		}
	}
	t.Logf("recovered archive tip=%d second ACK=%d", reader.Tip(), second)
}
