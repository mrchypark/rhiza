package rhiza_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math/rand/v2"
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
	testEmbeddedArchiveCompression(t, false)
}

func TestEmbeddedObjectStorageArchiveInline(t *testing.T) {
	testEmbeddedArchiveCompression(t, true)
}

func testEmbeddedArchiveCompression(t *testing.T, inline bool) {
	t.Helper()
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
	base.ObjStoreArchiveInline = inline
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
	bucket := embeddedBucket(t, base)
	prefix := path.Join(base.ObjStorePrefix, base.ClusterID)
	loadAtAck := func(slot uint64) []string {
		t.Helper()
		b := &compressionReadbackBucket{Bucket: bucket}
		archive, err := recovery.NewAppendOnlyManager(b, prefix, 1)
		if err != nil {
			t.Fatal(err)
		}
		defer archive.Close()
		if err := archive.Load(ctx); err != nil || uint64(archive.Tip()) < slot {
			t.Fatalf("archive at ACK: tip=%d slot=%d err=%v", archive.Tip(), slot, err)
		}
		return b.blocks
	}
	blocks := loadAtAck(ack.Slot)
	values := map[string][]byte{"payload": value}
	var tail []byte
	if inline {
		tail = readInlineTail(t, ctx, bucket, prefix)
		if !bytes.HasPrefix(tail, []byte("RHZAES21")) {
			t.Fatalf("expected inline S2 tail at ACK, got %d bytes", len(tail))
		}
		// A deterministic incompressible decision cannot fit the 4 KiB tail.
		spill := make([]byte, 16<<10)
		rand.NewChaCha8([32]byte{1}).Read(spill)
		values["spill"] = spill
		next, err := dbs[0].KVPut(ctx, rhiza.KVMutationRequest{RequestID: "write-spill", Key: "spill", Value: spill})
		if err != nil || next.Status != rhiza.MutationCommitted || next.Slot <= ack.Slot {
			t.Fatalf("before-ack spill: status=%s slot=%d err=%v", next.Status, next.Slot, err)
		}
		blocks = loadAtAck(next.Slot)
		if len(readInlineTail(t, ctx, bucket, prefix)) != 0 {
			t.Fatal("oversize decision remained inline")
		}
	}
	closeAll()
	if t.Failed() {
		t.FailNow()
	}
	image := embeddedRemoteImage(t, base)
	compressed := false
	for _, key := range blocks {
		if bytes.HasPrefix(image[key], []byte("RHZAES21")) && (!inline || bytes.Equal(image[key], tail)) {
			compressed = true
			break
		}
	}
	if !compressed {
		t.Fatalf("missing expected S2 envelope in %d reachable archive blocks", len(blocks))
	}
	openAll()
	for i, db := range dbs {
		for key, want := range values {
			got, err := db.KVGet(ctx, rhiza.KVGetRequest{Key: key, Consistency: rhiza.ConsistencyLinearizable})
			if err != nil || !got.Found || !bytes.Equal(got.Value, want) {
				t.Fatalf("cold read voter %d key=%s: found=%v bytes=%d err=%v", i, key, got.Found, len(got.Value), err)
			}
		}
	}
}

// The independent manager checks the entire chain; also assert the wire
// format and retain the exact tail bytes to verify the reachable spill.
func readInlineTail(t *testing.T, ctx context.Context, bucket objstore.Bucket, prefix string) []byte {
	t.Helper()
	r, err := bucket.Get(ctx, path.Join(prefix, "archive/head.bin"))
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(r)
	if closeErr := r.Close(); err != nil || closeErr != nil {
		t.Fatalf("read HEAD: %v close: %v", err, closeErr)
	}
	if len(data) < 40 || string(data[:8]) != "RHZAHD4!" {
		t.Fatalf("expected inline HEAD, got %d bytes", len(data))
	}
	start := 36 + int(binary.BigEndian.Uint32(data[12:16]))
	size := int(binary.BigEndian.Uint16(data[16:18]))
	if size > 4096 || start+size > len(data)-4 {
		t.Fatal("invalid inline HEAD extent bounds")
	}
	return data[start : start+size]
}
