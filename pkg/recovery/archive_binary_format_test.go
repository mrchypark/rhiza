package recovery

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"testing"
)

func TestBinaryArchiveRejectsPriorFormat(t *testing.T) {
	for _, old := range []string{"RHZAHD2!", "RHZAEXT!"} {
		t.Run(old, func(t *testing.T) {
			ctx, bucket, core, writer := newSealableArchive(t)
			defer writer.Close()
			reader := NewManager(bucket, "cluster", 1)
			if err := reader.Load(ctx); err != nil || reader.Tip() != core.Tip() {
				t.Fatal("current archive round trip", err)
			}
			reader.Close()
			const key = "cluster/archive/head.bin"
			data, err := readObject(ctx, bucket, key)
			if err != nil {
				t.Fatal(err)
			}
			head, err := decodeHead(data)
			if err != nil {
				t.Fatal(err)
			}
			// Recompute both CRC and object address so the version, not a broken
			// checksum or missing object, prevents the old history from loading.
			markOld := func(buf []byte) {
				copy(buf[:8], old)
				pos := len(buf) - archiveCRCSize
				binary.BigEndian.PutUint32(buf[pos:], crc32.Checksum(buf[:pos], archiveCRCTable))
			}
			if old == "RHZAEXT!" {
				block, err := readObject(ctx, bucket, "cluster/"+extentObjectKey(head.TailHash, head.TailObject))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := decodeExtent(block); err != nil {
					t.Fatal(err)
				}
				markOld(block)
				if _, err := decodeExtent(block); err == nil {
					t.Fatal("accepted previous extent")
				}
				head.TailHash = sha256.Sum256(block)
				if err := bucket.Upload(ctx, "cluster/"+extentObjectKey(head.TailHash, head.TailObject), bytes.NewReader(block)); err != nil {
					t.Fatal(err)
				}
				data, err = encodeHead(head)
				if err != nil {
					t.Fatal(err)
				}
			} else {
				markOld(data)
				if _, err := decodeHead(data); err == nil {
					t.Fatal("accepted previous head")
				}
			}
			if err := bucket.Upload(ctx, key, bytes.NewReader(data)); err != nil {
				t.Fatal(err)
			}
			fresh := NewManager(bucket, "cluster", 1)
			defer fresh.Close()
			if err := fresh.Load(ctx); err == nil || fresh.Tip() != 0 {
				t.Fatal("installed unsupported archive")
			}
			if err := fresh.SyncThrough(ctx, core, core.Tip()); err == nil {
				t.Fatal("published over unsupported archive")
			}
			after, err := readObject(ctx, bucket, key)
			if err != nil || !bytes.Equal(after, data) {
				t.Fatal("rewrote unsupported archive", err)
			}
		})
	}
}
