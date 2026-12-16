package rhiza_test

import (
	"bytes"
	"context"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

// Count only blocks fetched while validating the authoritative HEAD, not
// unreferenced candidates that may also be present in the bucket.
type compressionReadbackBucket struct {
	objstore.Bucket
	blocks []string
}

func (b *compressionReadbackBucket) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if strings.Contains(key, "/archive/blocks/") {
		b.blocks = append(b.blocks, key)
	}
	return b.Bucket.Get(ctx, key)
}

func TestEmbeddedObjectStorageArchiveCompression(t *testing.T) {
	switch os.Getenv("RHIZA_EMBEDDED_PROVIDER") {
	case "s3", "gcs", "azure":
	default:
		t.Skip("requires an isolated Floci provider")
	}
	if os.Getenv("RHIZA_EMBEDDED_BUCKET") != "" || os.Getenv("RHIZA_EMBEDDED_K8S_STAGE") != "" {
		t.Fatal("compression test requires its own disposable bucket")
	}
	base := embeddedStoreConfig(t)
	base.Local = false
	base.ClusterID, base.ObjStorePrefix = "compressed-ha", "direct"
	base.ObjStoreArchiveCompression = true
	base.ObjStoreDurability = rhiza.ObjectStoreDurabilityBeforeAck
	base.ObjStoreSyncInterval, base.CheckpointInterval = time.Minute, time.Hour
	members, tokens := recoveryTestMembers(t, base.ClusterID, "compression")
	configs := make([]rhiza.Config, len(members))
	for i, member := range members {
		c := base
		c.Members, c.NodeID, c.DataDir = members, string(member.ID), t.TempDir()
		c.PeerAddr, c.PeerToken = strings.TrimPrefix(member.PeerURL, "quic://"), tokens[c.NodeID]
		configs[i] = c
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	dbs := make([]*rhiza.DB, len(configs))
	closeAll := func() {
		t.Helper()
		var wg sync.WaitGroup
		for i, db := range dbs {
			if db != nil {
				dbs[i] = nil
				wg.Go(func() {
					if err := db.Close(); err != nil {
						t.Errorf("close voter %d: %v", i, err)
					}
				})
			}
		}
		wg.Wait()
	}
	defer closeAll()
	openAll := func() {
		t.Helper()
		var wg sync.WaitGroup
		errs := make([]error, len(configs))
		for i := range configs {
			wg.Go(func() { dbs[i], errs[i] = rhiza.Open(ctx, configs[i]) })
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("open voter %d: %v", i, err)
			}
			membershipWaitReady(t, ctx, dbs[i])
		}
	}
	openAll()
	value := bytes.Repeat([]byte("compressible-value"), 1024)
	ack, err := dbs[0].KVPut(ctx, rhiza.KVMutationRequest{RequestID: "write-compressed", Key: "payload", Value: value})
	if err != nil || ack.Status != rhiza.MutationCommitted || ack.Slot == 0 {
		t.Fatalf("before-ack put: status=%s slot=%d err=%v", ack.Status, ack.Slot, err)
	}
	b := &compressionReadbackBucket{Bucket: embeddedBucket(t, base)}
	archive, err := recovery.NewAppendOnlyManager(b, path.Join(base.ObjStorePrefix, base.ClusterID), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if err := archive.Load(ctx); err != nil || uint64(archive.Tip()) < ack.Slot {
		t.Fatalf("archive at ACK: tip=%d slot=%d err=%v", archive.Tip(), ack.Slot, err)
	}
	closeAll()
	if t.Failed() {
		t.FailNow()
	}
	image := embeddedRemoteImage(t, base)
	compressed := false
	for _, key := range b.blocks {
		if bytes.HasPrefix(image[key], []byte("RHZAES21")) {
			compressed = true
			break
		}
	}
	if !compressed {
		t.Fatalf("no S2 envelope in %d reachable archive blocks", len(b.blocks))
	}
	openAll()
	for i, db := range dbs {
		got, err := db.KVGet(ctx, rhiza.KVGetRequest{Key: "payload", Consistency: rhiza.ConsistencyLinearizable})
		if err != nil || !got.Found || !bytes.Equal(got.Value, value) {
			t.Fatalf("cold read voter %d: found=%v bytes=%d err=%v", i, got.Found, len(got.Value), err)
		}
	}
}
