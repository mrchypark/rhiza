package rhiza_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/node"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

// Exercise prepared, fixed voters through the public embedded Open path, not
// the managed startup or Local single-writer recovery path.
func TestEmbeddedObjectStoragePersistentVoters(t *testing.T) {
	switch os.Getenv("RHIZA_EMBEDDED_PROVIDER") {
	case "s3", "gcs", "azure":
	default:
		t.Skip("requires an isolated Floci provider")
	}
	base := embeddedStoreConfig(t)
	base.Local = false
	base.ObjStorePrefix = "persistent"
	base.ObjStoreSyncInterval = time.Minute
	base.ObjStoreDurability = rhiza.ObjectStoreDurabilityBeforeAck
	base.CheckpointInterval = time.Hour
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	var ids [3]rhiza.NodeID
	var configs [3]rhiza.Config
	var ports [3]net.PacketConn
	for i := range ids {
		dir := filepath.Join(t.TempDir(), "rhiza")
		id, err := node.PrepareOrInspectPersistentVoter(dir)
		if err != nil {
			t.Fatal(err)
		}
		port, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = port.Close() })
		ports[i], ids[i] = port, id
		cfg := base
		cfg.NodeID, cfg.DataDir, cfg.PeerAddr = string(id), dir, port.LocalAddr().String()
		cfg.PeerToken = "test-" + string(id)
		configs[i] = cfg
	}
	cluster, err := node.PersistentClusterID(ids[:])
	if err != nil {
		t.Fatal(err)
	}
	members := make([]rhiza.Member, len(ids))
	for i, cfg := range configs {
		members[i] = rhiza.Member{ID: ids[i], WALIdentity: cfg.NodeID, PeerURL: "quic://" + cfg.PeerAddr, PublicKey: rhiza.PeerPublicKey(cluster, cfg.NodeID, cfg.PeerToken)}
	}
	bucket := embeddedBucket(t, base)
	prefix := path.Join(base.ObjStorePrefix, cluster)
	archive, err := recovery.NewAppendOnlyManager(bucket, prefix, 1)
	if err != nil {
		t.Fatalf("%s: archive requires IfMatch and IfNotExists: %v", base.ObjStoreProvider, err)
	}
	defer archive.Close()
	cp, err := checkpoint.NewAppendOnlyManager(bucket, prefix, t.TempDir(), 1)
	if err != nil {
		t.Fatalf("%s: checkpoint requires conditional writes: %v", base.ObjStoreProvider, err)
	}
	var dbs [3]*rhiza.DB
	defer func() {
		for i, db := range dbs {
			if db != nil {
				if err := db.Close(); err != nil {
					t.Errorf("close voter %d: %v", i, err)
				}
			}
		}
	}()
	// Only one publisher needs a short interval. Keep its peers available
	// until the checkpoint and the corresponding archive have been observed.
	configs[0].CheckpointInterval = 2 * time.Second
	var opens sync.WaitGroup
	var openErrors [3]error
	for i := range configs {
		configs[i].ClusterID, configs[i].Members = cluster, members
		if err := ports[i].Close(); err != nil {
			t.Fatal(err)
		}
	}
	for i := range configs {
		opens.Go(func() { dbs[i], openErrors[i] = rhiza.Open(ctx, configs[i]) })
	}
	opens.Wait()
	for i, err := range openErrors {
		if err != nil {
			t.Fatalf("%s: open prepared voter %d: %v", base.ObjStoreProvider, i, err)
		}
	}
	for _, db := range dbs {
		membershipWaitReady(t, ctx, db)
	}
	put := func(key string) uint64 {
		t.Helper()
		ack, err := dbs[0].KVPut(ctx, rhiza.KVMutationRequest{RequestID: "put-" + key, Key: key, Value: []byte(key)})
		if err != nil || ack.Status != rhiza.MutationCommitted || ack.Slot == 0 {
			t.Fatalf("write %s: status=%s slot=%d err=%v", key, ack.Status, ack.Slot, err)
		}
		if err := archive.Load(ctx); err != nil {
			t.Fatalf("load archive after %s: %v", key, err)
		}
		if uint64(archive.Tip()) < ack.Slot {
			t.Fatalf("%s acknowledged at %d but archive only reached %d", key, ack.Slot, archive.Tip())
		}
		return ack.Slot
	}
	first := put("before")
	for {
		if err := cp.Load(ctx); err != nil {
			t.Fatalf("load checkpoint: %v", err)
		}
		if root := cp.Latest(); root != nil && root.Index >= first {
			if files, err := cp.DownloadAndVerifyRootFiles(ctx, root, t.TempDir()); err != nil || len(files) == 0 {
				t.Fatalf("verify checkpoint: files=%d err=%v", len(files), err)
			}
			t.Logf("%s: verified remote checkpoint at %d covering ACK %d", base.ObjStoreProvider, root.Index, first)
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("no published checkpoint covering slot %d: %v", first, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err := dbs[2].Close(); err != nil {
		t.Fatal(err)
	}
	dbs[2] = nil
	put("offline")
	id, err := node.PrepareOrInspectPersistentVoter(configs[2].DataDir)
	if err != nil || id != ids[2] {
		t.Fatalf("retained voter identity mismatch: %v", err)
	}
	wrong := configs[2]
	wrong.ObjStorePrefix = "other"
	rejected, err := rhiza.Open(ctx, wrong)
	if rejected != nil {
		_ = rejected.Close()
		t.Fatal("opened retained disk against a different remote prefix")
	}
	if !errors.Is(err, node.ErrVoterStateLost) {
		t.Fatalf("wrong prefix: expected identity rejection, got %v", err)
	}
	dbs[2], err = rhiza.Open(ctx, configs[2])
	if err != nil {
		t.Fatalf("reopen retained voter: %v", err)
	}
	membershipWaitReady(t, ctx, dbs[2])
	for i, db := range dbs {
		for _, key := range []string{"before", "offline"} {
			got, err := db.KVGet(ctx, rhiza.KVGetRequest{Key: key, Consistency: rhiza.ConsistencyLinearizable})
			if err != nil || !got.Found || string(got.Value) != key {
				t.Fatalf("voter %d read %s: found=%t valueMatches=%t err=%v", i, key, got.Found, string(got.Value) == key, err)
			}
		}
	}
}
