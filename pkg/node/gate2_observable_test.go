package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestNodeOpenWiresWALTuningOptions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	val, err := types.EncodeKVCommand(types.KVCommand{
		RequestID: "wal-opt-1",
		Operation: "put",
		Key:       "k",
		Value:     []byte("v"),
	})
	if err != nil {
		t.Fatal(err)
	}
	hash := quepaxa.ValueHash(sha256.Sum256(val))

	t.Run("async-cluster-enables-wal-async-periodic-sync", func(t *testing.T) {
		n := New(&types.ExecutionConfig{
			NodeID:                "n1",
			ClusterID:             "node-wal-opt-async",
			DataDir:               t.TempDir(),
			BindAddr:              "127.0.0.1:0",
			PeerAddr:              "127.0.0.1:0",
			ObjStoreProvider:      "filesystem",
			ObjStoreDir:           t.TempDir(),
			ObjStoreDurability:    types.ObjectStoreDurabilityAsync,
			ObjStoreSyncInterval:  time.Hour,
			CheckpointInterval:    time.Hour,
			WALSyncInterval:       time.Minute,
			WALGroupCommitDelay:   2 * time.Millisecond,
			WALAsyncPeriodicSync:  true,
			ObjStoreFlushMaxSlots: -1,
			ObjStoreFlushMaxBytes: -1,
		})
		if err := n.Open(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = n.Shutdown() }()

		before := n.wal.SyncCount()
		p := quepaxa.Proposal{ProposerID: "n1", Hash: hash, Value: val}
		if _, err := n.core.Record(ctx, quepaxa.RecordRequest{Slot: 1, Step: 4, ConfigID: 1, Proposal: p}); err != nil {
			t.Fatalf("Record failed: %v", err)
		}
		if got := n.wal.SyncCount() - before; got != 0 {
			t.Fatalf("async Node with WALAsyncPeriodicSync=true synced %d times on Record, want 0", got)
		}
	})

	t.Run("before-ack-ignores-wal-async-periodic-sync", func(t *testing.T) {
		n := New(&types.ExecutionConfig{
			NodeID:                "n1",
			ClusterID:             "node-wal-opt-ba",
			DataDir:               t.TempDir(),
			BindAddr:              "127.0.0.1:0",
			PeerAddr:              "127.0.0.1:0",
			ObjStoreProvider:      "filesystem",
			ObjStoreDir:           t.TempDir(),
			ObjStoreDurability:    types.ObjectStoreDurabilityBeforeAck,
			ObjStoreSyncInterval:  time.Hour,
			CheckpointInterval:    time.Hour,
			WALSyncInterval:       time.Minute,
			WALGroupCommitDelay:   2 * time.Millisecond,
			WALAsyncPeriodicSync:  true,
			ObjStoreFlushMaxSlots: -1,
			ObjStoreFlushMaxBytes: -1,
		})
		if err := n.Open(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = n.Shutdown() }()

		before := n.wal.SyncCount()
		p := quepaxa.Proposal{ProposerID: "n1", Hash: hash, Value: val}
		if _, err := n.core.Record(ctx, quepaxa.RecordRequest{Slot: 1, Step: 4, ConfigID: 1, Proposal: p}); err != nil {
			t.Fatalf("Record failed: %v", err)
		}
		if got := n.wal.SyncCount() - before; got != 1 {
			t.Fatalf("before-ack Node synced %d times on Record, want 1", got)
		}
	})
}

func TestNodeUnarchivedWALBytesAcrossCompactionAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	dataDir := t.TempDir()
	objDir := t.TempDir()
	cfg := types.ExecutionConfig{
		NodeID:                "n1",
		ClusterID:             "node-unarchived-restart",
		DataDir:               dataDir,
		BindAddr:              "127.0.0.1:0",
		PeerAddr:              "127.0.0.1:0",
		AdminToken:            "adm-tok",
		ObjStoreProvider:      "filesystem",
		ObjStoreDir:           objDir,
		ObjStoreDurability:    types.ObjectStoreDurabilityAsync,
		ObjStoreSyncInterval:  time.Hour,
		CheckpointInterval:    time.Hour,
		ObjStoreFlushMaxSlots: -1,
		ObjStoreFlushMaxBytes: -1,
	}

	n1 := New(&cfg)
	if err := n1.Open(ctx); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("w"), 4096)
	for i := 1; i <= 2; i++ {
		id := fmt.Sprintf("r-%d", i)
		if _, err := n1.server.KVPut(ctx, network.KVMutationRequest{
			RequestID: id, Key: id, Value: payload,
		}); err != nil {
			_ = n1.Shutdown()
			t.Fatal(err)
		}
	}
	if err := n1.archive.SyncThrough(ctx, n1.core, 2); err != nil {
		_ = n1.Shutdown()
		t.Fatal(err)
	}
	for i := 3; i <= 4; i++ {
		id := fmt.Sprintf("r-%d", i)
		if _, err := n1.server.KVPut(ctx, network.KVMutationRequest{
			RequestID: id, Key: id, Value: payload,
		}); err != nil {
			_ = n1.Shutdown()
			t.Fatal(err)
		}
	}
	mBeforeRestart := readObjectStoreMetrics(t, n1.server)
	if mBeforeRestart["unarchived_slots"] != 2 || mBeforeRestart["unarchived_wal_bytes"] == 0 {
		_ = n1.Shutdown()
		t.Fatalf("unexpected pre-restart metrics: %+v", mBeforeRestart)
	}
	// Close without flushing archive to simulate restart with unarchived WAL suffix.
	if err := n1.shutdownEngineWithArchiveSync(true, false); err != nil {
		t.Fatal(err)
	}

	cfg2 := cfg
	cfg2.BindAddr = "127.0.0.1:0"
	cfg2.PeerAddr = "127.0.0.1:0"
	n2 := New(&cfg2)
	if err := n2.Open(ctx); err != nil {
		t.Fatal(err)
	}

	mAfterRestart := readObjectStoreMetrics(t, n2.server)
	if mAfterRestart["unarchived_slots"] != 2 {
		_ = n2.Shutdown()
		t.Fatalf("after restart unarchived_slots=%d, want 2", mAfterRestart["unarchived_slots"])
	}
	if mAfterRestart["unarchived_wal_bytes"] == 0 || mAfterRestart["unarchived_wal_bytes"] > uint64(n2.wal.Bytes()) {
		_ = n2.Shutdown()
		t.Fatalf("after restart unarchived_wal_bytes=%d out of (0, %d]", mAfterRestart["unarchived_wal_bytes"], n2.wal.Bytes())
	}

	// Flush remaining slots via /recovery/archive and verify archivedTip == core.Tip => 0.
	req := httptest.NewRequest(http.MethodPost, "/recovery/archive", nil)
	req.Header.Set("Authorization", "Bearer adm-tok")
	rec := httptest.NewRecorder()
	n2.server.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		_ = n2.Shutdown()
		t.Fatalf("/recovery/archive status=%d body=%s", rec.Code, rec.Body.String())
	}
	mDrained := readObjectStoreMetrics(t, n2.server)
	if mDrained["unarchived_wal_bytes"] != 0 || mDrained["unarchived_slots"] != 0 {
		_ = n2.Shutdown()
		t.Fatalf("after /recovery/archive expected 0 unarchived bytes/slots: %+v", mDrained)
	}

	// Clean Shutdown flushes archive; reopening with archivedTip == core.Tip must report 0.
	if err := n2.Shutdown(); err != nil {
		t.Fatal(err)
	}
	cfg3 := cfg
	cfg3.BindAddr = "127.0.0.1:0"
	cfg3.PeerAddr = "127.0.0.1:0"
	n3 := New(&cfg3)
	if err := n3.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n3.Shutdown() }()
	mSyncedRestart := readObjectStoreMetrics(t, n3.server)
	if mSyncedRestart["unarchived_wal_bytes"] != 0 || mSyncedRestart["unarchived_slots"] != 0 {
		t.Fatalf("after clean Shutdown + reopen expected 0 unarchived bytes/slots: %+v", mSyncedRestart)
	}

	// Compact WAL through slot 2 and add 1 new unarchived write; verify metrics remain bounded & accurate.
	prefix2, ok := n3.core.PrefixHash(2)
	if !ok {
		t.Fatal("missing prefix 2")
	}
	order3, err := n3.core.LeaderOrder(3)
	if err != nil {
		t.Fatal(err)
	}
	seal := quepaxa.CheckpointSeal{
		ConfigID: n3.core.ConfigID(), Index: 2, RootHash: [32]byte{9}, StateHash: [32]byte{8},
		PrefixHash: prefix2, NextLeaderOrder: order3,
	}
	n3.core.SetCheckpointValidator(func(context.Context, quepaxa.CheckpointSeal) error { return nil })
	if err := n3.core.PrepareCheckpoint(ctx, seal); err != nil {
		t.Fatalf("PrepareCheckpoint: %v", err)
	}
	sealBytes, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := n3.core.Propose(ctx, sealBytes); err != nil {
		t.Fatalf("Propose seal: %v", err)
	}
	if err := n3.core.CompactThrough(2, seal.RootHash); err != nil {
		t.Fatalf("CompactThrough: %v", err)
	}
	if _, err := n3.server.KVPut(ctx, network.KVMutationRequest{
		RequestID: "post-compact", Key: "post-compact", Value: payload,
	}); err != nil {
		t.Fatal(err)
	}
	mPostCompact := readObjectStoreMetrics(t, n3.server)
	if mPostCompact["unarchived_wal_bytes"] == 0 || mPostCompact["unarchived_wal_bytes"] > uint64(n3.wal.Bytes()) {
		t.Fatalf("post-compact unarchived_wal_bytes=%d out of (0, %d]", mPostCompact["unarchived_wal_bytes"], n3.wal.Bytes())
	}
	// Drain post-compaction unarchived suffix and confirm return to 0.
	req2 := httptest.NewRequest(http.MethodPost, "/recovery/archive", nil)
	req2.Header.Set("Authorization", "Bearer adm-tok")
	rec2 := httptest.NewRecorder()
	n3.server.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("/recovery/archive after compact status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	mPostCompactDrained := readObjectStoreMetrics(t, n3.server)
	if mPostCompactDrained["unarchived_wal_bytes"] != 0 || mPostCompactDrained["unarchived_slots"] != 0 {
		t.Fatalf("after post-compact /recovery/archive expected 0: %+v", mPostCompactDrained)
	}
}
