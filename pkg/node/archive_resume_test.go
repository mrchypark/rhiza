package node

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestArchiveCatchUpResumesInterruptedCheckpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	config := types.ExecutionConfig{NodeID: "n1", ClusterID: "resume", DataDir: t.TempDir(), Members: []quepaxa.Member{{ID: "n1"}},
		ObjStoreProvider: "filesystem", ObjStoreDir: t.TempDir(), ObjStoreDurability: types.ObjectStoreDurabilityBeforeAck,
		ObjStoreSyncInterval: time.Hour, CheckpointInterval: time.Hour}
	src := New(&config)
	if err := src.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer src.Shutdown()
	src.checkpointer.Stop()
	put := func(key string) {
		t.Helper()
		if _, err := src.server.KVPut(ctx, network.KVMutationRequest{RequestID: key, Key: key, Value: []byte(key)}); err != nil {
			t.Fatal(err)
		}
	}
	put("base")
	if err := src.checkpointer.CheckpointOnShutdown(ctx, src.material.StateTip()); err != nil {
		t.Fatal(err)
	}
	put("suffix")
	cluster := src.core.CurrentCluster()
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	core, err := quepaxa.New(quepaxa.Config{NodeID: "n1", Cluster: cluster, WAL: wal})
	if err != nil {
		t.Fatal(err)
	}
	core.SetCheckpointValidator(func(ctx context.Context, seal quepaxa.CheckpointSeal) error {
		return src.checkpoints.Verify(ctx, uint64(seal.Index), seal.RootHash, seal.StateHash)
	})
	cfg := config
	cfg.DataDir = t.TempDir()
	path := filepath.Join(cfg.DataDir, "sqlite.db")
	mat, err := materializer.Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer mat.Close()
	n := &Node{config: &cfg, core: core, material: mat, server: network.NewServer(core, mat, "cluster", true, nil), archive: src.archive, checkpoints: src.checkpoints}
	// Fail only the live materializer install, after the WAL has switched.
	blocker := path + ".restore-backup"
	if err := os.WriteFile(blocker, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := n.restoreArchiveCatchUp(ctx); err == nil || !strings.Contains(err.Error(), "stale SQLite restore backup exists") {
		t.Fatalf("install: %v", err)
	}
	floor := core.CompactionFloor()
	if uint64(floor) <= mat.Tip() || n.Ready() {
		t.Fatalf("floor=%d applied=%d ready=%v", floor, mat.Tip(), n.Ready())
	}
	// Even after the log has caught up, the node must not claim success
	// while the materializer is blocked, or accept a different root.
	if err := n.catchUpArchive(ctx); err == nil || !strings.Contains(err.Error(), "stale SQLite restore backup exists") {
		t.Fatalf("archive catch-up with blocked install: %v", err)
	}
	if core.Tip() != src.core.Tip() || core.Tip() <= floor || mat.Tip() != 0 || n.Ready() {
		t.Fatalf("certified=%d applied=%d ready=%v", core.Tip(), mat.Tip(), n.Ready())
	}
	seal, decision, ok := src.archive.RecoveryBase()
	if !ok {
		t.Fatal("missing archive base")
	}
	seal.RootHash[0] ^= 1
	// Cancellation must win before even validating the conflicting base.
	canceled, stop := context.WithCancel(ctx)
	stop()
	if err := n.installArchiveBase(canceled, seal, decision, nil); err != context.Canceled {
		t.Fatalf("canceled install: %v", err)
	}
	if err := n.installArchiveBase(ctx, seal, decision, nil); err == nil || !strings.Contains(err.Error(), "does not match its seal") {
		t.Fatalf("conflicting base: %v", err)
	}
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	if err := n.catchUpQuorum(ctx, nil, &cluster); err != nil {
		t.Fatal(err)
	}
	if core.CompactionFloor() != floor || mat.Tip() != uint64(src.core.Tip()) {
		t.Fatalf("floor=%d applied=%d want=%d", core.CompactionFloor(), mat.Tip(), src.core.Tip())
	}
	for _, key := range []string{"base", "suffix"} {
		got, err := n.server.KVGet(ctx, network.KVGetRequest{Key: key, Consistency: "local"})
		if err != nil || !got.Found || string(got.Value) != key {
			t.Fatalf("%s: %+v err=%v", key, got, err)
		}
	}
}
