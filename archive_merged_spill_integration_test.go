package rhiza_test

import (
	"bytes"
	"context"
	"io"
	"math/rand/v2"
	"os"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func TestEmbeddedObjectStorageArchiveMergedSpill(t *testing.T) {
	switch os.Getenv("RHIZA_EMBEDDED_PROVIDER") {
	case "s3", "gcs", "azure":
	default:
		t.Skip("requires an isolated Floci provider")
	}
	if os.Getenv("RHIZA_EMBEDDED_BUCKET") != "" || os.Getenv("RHIZA_EMBEDDED_K8S_STAGE") != "" {
		t.Fatal("merged spill requires its own disposable bucket")
	}
	base := embeddedStoreConfig(t)
	base.Local = false
	base.ClusterID, base.ObjStorePrefix = "merged-ha", "direct"
	base.ObjStoreArchiveCompression, base.ObjStoreArchiveInline = true, true
	base.ObjStoreDurability = rhiza.ObjectStoreDurabilityBeforeAck
	base.ObjStoreSyncInterval, base.CheckpointInterval = time.Minute, time.Hour
	members, tokens := recoveryTestMembers(t, base.ClusterID, "merged")
	configs := make([]rhiza.Config, len(members))
	for i, member := range members {
		c := base
		c.Members, c.NodeID, c.DataDir = members, string(member.ID), t.TempDir()
		c.PeerAddr, c.PeerToken = strings.TrimPrefix(member.PeerURL, "quic://"), tokens[c.NodeID]
		configs[i] = c
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	bucket := embeddedBucket(t, base)
	prefix := path.Join(base.ObjStorePrefix, base.ClusterID)
	withVoters := func(run func([]*rhiza.DB)) {
		t.Helper()
		dbs := make([]*rhiza.DB, len(configs))
		errs := make([]error, len(configs))
		var wg sync.WaitGroup
		defer func() {
			for i, db := range dbs {
				if db != nil {
					wg.Go(func() {
						if err := db.Close(); err != nil {
							t.Errorf("close voter %d: %v", i, err)
						}
					})
				}
			}
			wg.Wait()
		}()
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
		run(dbs)
	}
	// Distinct entropy pushes the combined extent past 1 KiB; repeated
	// padding keeps each individual decision compressible.
	rng := rand.NewChaCha8([32]byte{42})
	keys := []string{"first", "second"}
	values := make([][]byte, len(keys))
	withVoters(func(dbs []*rhiza.DB) {
		var first quepaxa.Slot
		for i, key := range keys {
			values[i] = make([]byte, 2048)
			if _, err := rng.Read(values[i][:500]); err != nil {
				t.Fatal(err)
			}
			ack, err := dbs[0].KVPut(ctx, rhiza.KVMutationRequest{RequestID: "merged-" + key, Key: key, Value: values[i]})
			if err != nil || ack.Status != rhiza.MutationCommitted || ack.Slot == 0 {
				t.Fatalf("put %s: status=%s slot=%d err=%v", key, ack.Status, ack.Slot, err)
			}
			observed := &compressionReadbackBucket{Bucket: bucket}
			archive, err := recovery.NewAppendOnlyManager(observed, prefix, 1)
			if err != nil {
				t.Fatal(err)
			}
			defer archive.Close()
			if err := archive.Load(ctx); err != nil || uint64(archive.Tip()) != ack.Slot {
				t.Fatalf("archive at ACK: tip=%d slot=%d err=%v", archive.Tip(), ack.Slot, err)
			}
			tail := readInlineTail(t, ctx, bucket, prefix)
			if i == 0 {
				if len(observed.blocks) != 0 || len(tail) > 1024 || !bytes.HasPrefix(tail, []byte("RHZAES21")) {
					t.Fatalf("first ACK: blocks=%d inline=%d", len(observed.blocks), len(tail))
				}
				first = quepaxa.Slot(ack.Slot)
				continue
			}
			if archive.Tip() != first+1 || len(tail) != 0 || len(observed.blocks) != 1 {
				t.Fatalf("expected one merged block: first=%d tip=%d inline=%d blocks=%d", first, archive.Tip(), len(tail), len(observed.blocks))
			}
			r, err := bucket.Get(ctx, observed.blocks[0])
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(io.LimitReader(r, 2048))
			if closeErr := r.Close(); err != nil || closeErr != nil || len(data) <= 1024 || len(data) >= 2048 || !bytes.HasPrefix(data, []byte("RHZAES21")) {
				t.Fatalf("merged S2 block: bytes=%d read=%v close=%v", len(data), err, closeErr)
			}
			page, _, err := archive.DecisionsFrom(ctx, first, 2)
			if err != nil || len(page) != 2 {
				t.Fatalf("merged decisions=%d err=%v", len(page), err)
			}
			for j, d := range page {
				if !bytes.Contains(d.Value, values[j]) {
					t.Fatalf("missing %s payload in decision %d", keys[j], d.Slot)
				}
			}
		}
	})
	if t.Failed() {
		t.FailNow()
	}
	withVoters(func(dbs []*rhiza.DB) {
		for i, db := range dbs {
			for j, key := range keys {
				got, err := db.KVGet(ctx, rhiza.KVGetRequest{Key: key, Consistency: rhiza.ConsistencyLinearizable})
				if err != nil || !got.Found || !bytes.Equal(got.Value, values[j]) {
					t.Fatalf("cold read voter=%d key=%s found=%v err=%v", i, key, got.Found, err)
				}
			}
		}
	})
}
