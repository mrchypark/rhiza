package node

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestInstallModeCheckpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	m, err := materializer.Open(filepath.Join(t.TempDir(), "sqlite.db"), 4)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err = m.ConfigureLocalGraphNodePropertyIndexes(nil); err != nil {
		t.Fatal(err)
	}
	// Beyond leader exploration, in the middle of an epoch.
	page := make([]quepaxa.DecidedValue, 123)
	for i := range page {
		page[i] = quepaxa.DecidedValue{Slot: quepaxa.Slot(i + 1), Value: types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{byte(i)})}
	}
	if err = m.ApplyBatch(ctx, page); err != nil {
		t.Fatal(err)
	}
	files, tip, cleanup, err := m.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	for i := range files {
		data, err := os.ReadFile(files[i].Path)
		if err != nil {
			t.Fatal(err)
		}
		files[i].ExpectedLength = uint64(len(data))
		files[i].ExpectedSHA256 = fmt.Sprintf("%x", sha256.Sum256(data))
	}
	prefix := [32]byte{4}
	for _, target := range []types.ExecutionConfig{{Local: true, NodeID: "local", DataDir: t.TempDir()}, persistentVoterConfigs(t)[0]} {
		bad := slices.Clone(files)
		bad[0].ExpectedSHA256 = strings.Repeat("0", 64)
		if err := InstallModeCheckpoint(ctx, &target, bad, tip, prefix); err == nil || !strings.Contains(err.Error(), "differs from verified checkpoint") {
			t.Fatalf("bad digest: %v", err)
		}
		wal, err := qlog.OpenReadOnly(filepath.Join(target.DataDir, "qlog"))
		if err != nil {
			t.Fatal(err)
		}
		size := wal.Bytes()
		if err := wal.Close(); err != nil || size != 0 {
			t.Fatalf("invalid import changed WAL: %d %v", size, err)
		}
		if !target.Local {
			state, err := loadVoterIdentity(&target)
			if err != nil || state.identity == nil || state.identity.Registered {
				t.Fatalf("bad digest registered voter: %v", err)
			}
		}
	}
	for _, mode := range []string{"Local", "HA", "LocalBackup"} {
		t.Run(mode, func(t *testing.T) {
			configs := []types.ExecutionConfig{{Local: true, NodeID: "local", DataDir: t.TempDir()}}
			if mode == "HA" {
				configs = persistentVoterConfigs(t)
			}
			for i := range configs {
				if err := InstallModeCheckpoint(ctx, &configs[i], files, tip, prefix); err != nil {
					t.Fatal(err)
				}
				if err := InstallModeCheckpoint(ctx, &configs[i], files, tip, prefix); err == nil {
					t.Fatal("accepted existing target")
				}
			}
			if mode == "LocalBackup" {
				sealLocalImportForTest(t, ctx, &configs[0])
				configs[0].ObjStoreDir = t.TempDir()
				configs[0].ObjStoreProvider = "filesystem"
			}
			for round := range 2 {
				func() {
					var nodes []*Node
					defer func() {
						for _, n := range nodes {
							if err := n.Shutdown(); err != nil {
								t.Error(err)
							}
						}
					}()
					for i := range configs {
						n := New(&configs[i])
						if err := n.Open(ctx); err != nil {
							t.Fatal(err)
						}
						nodes = append(nodes, n)
						if p, ok := n.core.PrefixHash(quepaxa.Slot(tip)); !ok || p != prefix || n.material.Tip() < tip || n.core.WALIdentity() == "" {
							t.Fatal("imported base missing")
						}
					}
					for _, n := range nodes {
						for !n.Ready() {
							select {
							case <-ctx.Done():
								t.Fatal(ctx.Err())
							case <-time.After(10 * time.Millisecond):
							}
						}
					}
					if round == 0 {
						if _, err := nodes[0].server.KVPut(ctx, network.KVMutationRequest{RequestID: "after", Key: "after", Value: []byte("ok")}); err != nil {
							t.Fatal(err)
						}
					}
					for _, n := range nodes {
						for {
							val, ok, err := n.material.KVGet(ctx, "after", time.Now())
							if err != nil {
								t.Fatal(err)
							}
							if ok && string(val) == "ok" {
								break
							}
							select {
							case <-ctx.Done():
								t.Fatal(ctx.Err())
							case <-time.After(10 * time.Millisecond):
							}
						}
					}
				}()
			}
		})
	}
}

func sealLocalImportForTest(t *testing.T, ctx context.Context, c *types.ExecutionConfig) {
	t.Helper()
	dir := filepath.Join(c.DataDir, "qlog")
	_, lock, err := qlog.Acquire(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Release()
	wal, err := qlog.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	if err = wal.SetMaxBytes(4 << 30); err != nil {
		t.Fatal(err)
	}
	core, err := quepaxa.New(quepaxa.Config{NodeID: c.NodeID, Cluster: *New(c).loadClusterConfig(), WAL: wal, LocalMode: true})
	if err != nil {
		t.Fatal(err)
	}
	store, err := openLocalCheckpointIdentity(c)
	if err != nil {
		t.Fatal(err)
	}
	_, root, _ := core.RecoveryRoot()
	desc, _, err := store.OpenRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	seal, err := sealFromLocalDescriptor(core, desc)
	if err != nil {
		t.Fatal(err)
	}
	core.SetCheckpointValidator(func(ctx context.Context, s quepaxa.CheckpointSeal) error {
		_, _, err := store.OpenExpected(quepaxa.LocalCheckpointRoot{RootHash: s.RootHash, Index: s.Index, PrefixHash: s.PrefixHash, StateHash: s.StateHash, ConfigID: s.ConfigID})
		return err
	})
	if err = core.PrepareCheckpoint(ctx, seal); err != nil {
		t.Fatal(err)
	}
	value, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}
	if slot, _, err := core.Propose(ctx, value); err != nil || slot != seal.Index+1 {
		t.Fatalf("Local seal slot=%d error=%v", slot, err)
	}
	if _, ok := core.RecoverySealDecision(); !ok {
		t.Fatal("no certified import seal")
	}
}
