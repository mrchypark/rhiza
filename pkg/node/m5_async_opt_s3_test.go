//go:build s3

package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestArchiveWakeExponentialBackoffOnS3Outage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	store := &managedTestObjectStore{objects: make(map[string][]byte)}
	var offline atomic.Bool
	var denied atomic.Int64
	s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if offline.Load() {
			denied.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		store.serve(w, r)
	}))
	t.Cleanup(s3.Close)

	offline.Store(false)
	n := New(&types.ExecutionConfig{
		NodeID:                "n1",
		ClusterID:             "m5-s3-backoff",
		DataDir:               t.TempDir(),
		BindAddr:              "127.0.0.1:0",
		PeerAddr:              "127.0.0.1:0",
		ObjStoreProvider:      "s3",
		ObjStoreEndpoint:      strings.TrimPrefix(s3.URL, "http://"),
		ObjStoreBucket:        "bucket",
		ObjStoreRegion:        "us-east-1",
		ObjStoreInsecure:      true,
		ObjStoreAccessKey:     "test",
		ObjStoreSecretKey:     "test",
		ObjStoreRetries:       0,
		ObjStoreDurability:    types.ObjectStoreDurabilityAsync,
		ObjStoreSyncInterval:  2 * time.Second,
		CheckpointInterval:    time.Hour,
		ObjStoreFlushMaxSlots: 2,
		ObjStoreFlushMaxBytes: -1,
	})
	if err := n.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		offline.Store(false)
		_ = n.Shutdown()
	}()

	// Put S3 offline and write multiple batches exceeding ObjStoreFlushMaxSlots.
	offline.Store(true)
	for i := 1; i <= 6; i++ {
		id := fmt.Sprintf("outage-%d", i)
		if _, err := n.server.KVPut(ctx, network.KVMutationRequest{
			RequestID: id, Key: id, Value: []byte("v"),
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Exponential backoff (500ms -> 1s -> 2s) must prevent tight spinning despite repeated slot wakes.
	waitAttempt := time.Now().Add(2 * time.Second)
	for denied.Load() == 0 && time.Now().Before(waitAttempt) {
		time.Sleep(10 * time.Millisecond)
	}
	if denied.Load() == 0 {
		t.Fatal("expected threshold wake to attempt S3 sync at least once")
	}
	// Let the initial failed round's parallel HEAD/lock requests settle.
	time.Sleep(80 * time.Millisecond)
	firstDenied := denied.Load()

	for i := 7; i <= 12; i++ {
		id := fmt.Sprintf("outage-%d", i)
		if _, err := n.server.KVPut(ctx, network.KVMutationRequest{
			RequestID: id, Key: id, Value: []byte("v"),
		}); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(150 * time.Millisecond)
	// Allow at most 1 scheduled backoff retry (<= 4 HTTP requests) under -race jitter,
	// proving repeated threshold wakes do not tight-spin S3.
	if delta := denied.Load() - firstDenied; delta > 4 {
		t.Fatalf("expected exponential backoff to suppress tight-loop S3 calls, delta=%d", delta)
	}

	// Bring S3 back online; backoff retry must flush through all 12 slots.
	offline.Store(false)
	deadline := time.Now().Add(5 * time.Second)
	for n.archive.Tip() < 12 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if n.archive.Tip() < 12 {
		t.Fatalf("archive did not recover after S3 came back online: tip=%d", n.archive.Tip())
	}
}

func TestMaxUnflushedWALBytesSoftBackpressureAndRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	store := &managedTestObjectStore{objects: make(map[string][]byte)}
	var offline atomic.Bool
	s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if offline.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		store.serve(w, r)
	}))
	t.Cleanup(s3.Close)

	n := New(&types.ExecutionConfig{
		NodeID:                "n1",
		ClusterID:             "m5-s3-backpressure",
		DataDir:               t.TempDir(),
		BindAddr:              "127.0.0.1:0",
		PeerAddr:              "127.0.0.1:0",
		AdminToken:            "admin-tok",
		ObjStoreProvider:      "s3",
		ObjStoreEndpoint:      strings.TrimPrefix(s3.URL, "http://"),
		ObjStoreBucket:        "bucket",
		ObjStoreRegion:        "us-east-1",
		ObjStoreInsecure:      true,
		ObjStoreAccessKey:     "test",
		ObjStoreSecretKey:     "test",
		ObjStoreRetries:       0,
		ObjStoreDurability:    types.ObjectStoreDurabilityAsync,
		ObjStoreSyncInterval:  time.Hour,
		CheckpointInterval:    time.Hour,
		ObjStoreFlushMaxSlots: -1,
		ObjStoreFlushMaxBytes: -1,
		MaxUnflushedWALBytes:  64 << 10,
	})
	if err := n.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		offline.Store(false)
		_ = n.Shutdown()
	}()

	// Seed a SQL row while S3 is online so ResolveExecute can be verified during backlog throttling.
	if _, err := n.server.Execute(ctx, network.ExecuteRequest{
		RequestID: "bp-sql-seed", SQL: "CREATE TABLE bp_items (id INTEGER PRIMARY KEY)",
	}); err != nil {
		t.Fatal(err)
	}

	// Hold S3 offline so archiver wakes cannot drain backlog.
	offline.Store(true)
	payload := bytes.Repeat([]byte("z"), 20<<10)
	for i := 1; n.core.UnarchivedBytes(n.archive.Tip()) < 64<<10; i++ {
		id := fmt.Sprintf("bp-%d", i)
		if _, err := n.server.KVPut(ctx, network.KVMutationRequest{
			RequestID: id, Key: id, Value: payload,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if unarchived := n.core.UnarchivedBytes(n.archive.Tip()); unarchived < 64<<10 {
		t.Fatalf("expected unarchived bytes >= 64KiB, got %d", unarchived)
	}

	// Foreground async write waits ~100ms, sees backlog still >= limit, and fails with ErrOverloaded.
	started := time.Now()
	_, err := n.server.KVPut(ctx, network.KVMutationRequest{
		RequestID: "bp-throttled", Key: "bp-throttled", Value: []byte("small"),
	})
	elapsed := time.Since(started)
	if !errors.Is(err, network.ErrOverloaded) {
		t.Fatalf("throttled write err=%v, want network.ErrOverloaded", err)
	}
	if elapsed < 80*time.Millisecond {
		t.Fatalf("backlog check returned too early (%v), expected ~100ms wait", elapsed)
	}
	m := readObjectStoreMetrics(t, n.server)
	if m["archive_backlog_throttled"] != 1 || m["archive_backlog_throttle_count"] != 1 {
		t.Fatalf("unexpected throttle metrics: %+v", m)
	}

	// Reads, RequestStatus, and ResolveExecute must NOT be throttled.
	if _, err := n.server.KVGet(ctx, network.KVGetRequest{Key: "bp-1", Consistency: "linearizable"}); err != nil {
		t.Fatalf("linearizable read throttled: %v", err)
	}
	if _, err := n.server.RequestStatus(ctx, network.RequestStatusRequest{Kind: "kv", RequestID: "bp-1"}); err != nil {
		t.Fatalf("RequestStatus throttled: %v", err)
	}
	if _, err := n.server.ResolveExecute(ctx, network.ExecuteRequest{RequestID: "bp-sql-seed", SQL: "CREATE TABLE bp_items (id INTEGER PRIMARY KEY)"}); err != nil {
		t.Fatalf("ResolveExecute throttled: %v", err)
	}

	// Bring S3 back online and trigger /recovery/archive (SetRecoveryArchive) to signal archiveDrained.
	offline.Store(false)
	req := httptest.NewRequest(http.MethodPost, "/recovery/archive", nil)
	req.Header.Set("Authorization", "Bearer admin-tok")
	rec := httptest.NewRecorder()
	n.server.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/recovery/archive status=%d body=%s", rec.Code, rec.Body.String())
	}

	mAfter := readObjectStoreMetrics(t, n.server)
	if mAfter["unarchived_wal_bytes"] != 0 || mAfter["unarchived_slots"] != 0 || mAfter["archive_backlog_throttled"] != 0 {
		t.Fatalf("expected drained metrics after /recovery/archive: %+v", mAfter)
	}

	// Subsequent async write succeeds immediately.
	if _, err := n.server.KVPut(ctx, network.KVMutationRequest{
		RequestID: "bp-recovered", Key: "bp-recovered", Value: []byte("ok"),
	}); err != nil {
		t.Fatalf("async write after drain failed: %v", err)
	}
}
