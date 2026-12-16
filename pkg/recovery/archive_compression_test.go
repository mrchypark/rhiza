package recovery

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math/rand/v2"
	"testing"

	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

func TestArchiveCompressionRequiresImmutableOptIn(t *testing.T) {
	ctx := t.Context()
	raw := NewMembershipRecord("ha", []quepaxa.Member{{ID: "n1"}, {ID: "n2"}}, "before-ack")
	valid := raw
	valid.ArchiveCodec = "s2-v1"
	other, wrongVersion, invalidHash, invalidMode := valid, valid, valid, valid
	other.Cluster = "other"
	wrongVersion.Version++
	invalidHash.Membership = "invalid"
	invalidMode.Durability = "unknown"
	for name, data := range map[string][]byte{
		"missing":       nil,
		"existing raw":  mustJSON(raw),
		"other cluster": mustJSON(other),
		"version":       mustJSON(wrongVersion),
		"hash":          mustJSON(invalidHash),
		"durability":    mustJSON(invalidMode),
		"duplicate":     append([]byte("{\"archive_codec\":\"\","), mustJSON(valid)[1:]...),
		"trailing":      append(mustJSON(valid), ' '),
		"oversize":      make([]byte, (64<<10)+1),
		"valid":         mustJSON(valid),
	} {
		t.Run(name, func(t *testing.T) {
			b := objstore.NewInMemBucket()
			defer b.Close()
			m, err := NewAppendOnlyManager(b, "root/ha", 1)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			if data != nil {
				if err := b.Upload(ctx, "root/ha/voters/membership.json", bytes.NewReader(data), objstore.WithIfNotExists()); err != nil {
					t.Fatal(err)
				}
			}
			err = m.EnableArchiveCompression(ctx)
			want := name == "valid"
			if (err == nil) != want || m.compression.Load() != want {
				t.Fatalf("enabled=%t err=%v", m.compression.Load(), err)
			}
		})
	}
}

func TestArchiveCompressionOptInAndColdRead(t *testing.T) {
	ctx := t.Context()
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	cluster := quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{{ID: "n1"}}}
	core, err := quepaxa.New(quepaxa.Config{NodeID: "n1", Cluster: cluster, WAL: wal})
	if err != nil {
		t.Fatal(err)
	}
	bucket := objstore.NewInMemBucket()
	defer bucket.Close()
	reader := NewManager(bucket, "ha", 1)
	defer reader.Close()
	registration := NewMembershipRecord("ha", cluster.Members, "async")
	registration.ArchiveCodec = "s2-v1"
	if err := bucket.Upload(ctx, "ha/voters/membership.json", bytes.NewReader(mustJSON(registration)), objstore.WithIfNotExists()); err != nil {
		t.Fatal(err)
	}
	if err := reader.EnableArchiveCompression(ctx); err == nil {
		t.Fatal("non-append-only manager enabled compression")
	}
	cases := []struct {
		size       int
		compressed bool
	}{{4096, false}, {4096, true}, {4096, false}, {160, true}}
	for i, tc := range cases {
		compressed := tc.compressed
		value := bytes.Repeat([]byte{byte(i + 1)}, tc.size)
		slot, _, err := core.Propose(ctx, value)
		if err != nil {
			t.Fatal(err)
		}
		writer, err := NewAppendOnlyManager(bucket, "ha", 1)
		if err != nil {
			t.Fatal(err)
		}
		defer writer.Close()
		if compressed {
			if err := writer.EnableArchiveCompression(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if err := writer.SyncThrough(ctx, core, slot); err != nil {
			t.Fatal(err)
		}
		head := writer.head
		stored, err := writer.readObject(ctx, writer.key(extentObjectKey(head.TailHash, head.TailObject)), maxExtentSize)
		if err != nil || sha256.Sum256(stored) != head.TailHash || bytes.HasPrefix(stored, []byte(compressedExtentMagic)) != compressed {
			t.Fatalf("slot %d: wrong stored format or hash: %v", slot, err)
		}
		if tc.size < 1024 {
			raw, err := decompressArchiveExtent(stored)
			if err != nil || len(raw) < 256 || len(raw) >= 1024 || len(stored) > len(raw)*7/8 {
				t.Fatalf("small certified extent: raw=%d stored=%d err=%v", len(raw), len(stored), err)
			}
			t.Logf("small certified extent: raw=%d stored=%d", len(raw), len(stored))
		}
	}
	if err := reader.Load(ctx); err != nil {
		t.Fatal(err)
	}
	page, tip, err := reader.DecisionsFrom(ctx, 1, len(cases))
	if err != nil || len(page) != len(cases) || tip != quepaxa.Slot(len(cases)) {
		t.Fatalf("cold read: %d decisions, tip %d, err %v", len(page), tip, err)
	}
	for i, d := range page {
		want, ok := core.CertifiedValue(quepaxa.Slot(i + 1))
		if !ok || d.Slot != want.Slot || !bytes.Equal(d.Value, want.Value) || !bytes.Equal(d.Certificate, want.Certificate) {
			t.Fatalf("changed decision at index %d", i)
		}
	}
}

func TestArchiveCompressionRoundTrip(t *testing.T) {
	for _, size := range []int{256, 1024, maxExtentSize} {
		raw := bytes.Repeat([]byte("decision"), size/8)
		stored, err := compressArchiveExtent(raw)
		if err != nil || !bytes.HasPrefix(stored, []byte(compressedExtentMagic)) || len(stored) > size*7/8 {
			t.Fatalf("compression of %d bytes: size=%d err=%v", size, len(stored), err)
		}
		again, err := compressArchiveExtent(raw)
		if err != nil || !bytes.Equal(stored, again) {
			t.Fatalf("non-deterministic compression: %v", err)
		}
		got, err := decompressArchiveExtent(stored)
		if err != nil || !bytes.Equal(raw, got) {
			t.Fatalf("round trip of %d bytes: %v", size, err)
		}
	}
}

func TestArchiveCompressionPassThrough(t *testing.T) {
	noise := make([]byte, 4096)
	r := rand.NewPCG(1, 2)
	for i := range noise {
		noise[i] = byte(r.Uint64())
	}
	for _, raw := range [][]byte{make([]byte, 255), noise[:512], noise} {
		copy(raw, extentMagic[:])
		stored, err := compressArchiveExtent(raw)
		if err != nil || &stored[0] != &raw[0] {
			t.Fatalf("expected original extent: %v", err)
		}
		got, err := decompressArchiveExtent(stored)
		if err != nil || &got[0] != &raw[0] {
			t.Fatalf("expected unchanged raw extent: %v", err)
		}
	}
}

func TestArchiveCompressionRejectsMalformedBlocks(t *testing.T) {
	oversize := make([]byte, maxExtentSize+1)
	if _, err := compressArchiveExtent(oversize); err == nil {
		t.Fatal("compressed oversized input")
	}
	stored, err := compressArchiveExtent(make([]byte, 4096))
	if err != nil {
		t.Fatal(err)
	}
	prefix := []byte(compressedExtentMagic)
	prefix = prefix[:len(prefix):len(prefix)]
	short, long := bytes.Clone(stored), bytes.Clone(stored)
	binary.PutUvarint(short[len(prefix):], 4095)
	binary.PutUvarint(long[len(prefix):], 4097)
	for name, data := range map[string][]byte{
		"short length":   short,
		"long length":    long,
		"stored limit":   oversize,
		"decoded limit":  binary.AppendUvarint(prefix, maxExtentSize+1),
		"empty block":    prefix,
		"zero length":    binary.AppendUvarint(prefix, 0),
		"invalid length": append(bytes.Clone(prefix), 0x80),
		"truncated":      stored[:len(stored)-1],
		"trailing":       append(bytes.Clone(stored), 0),
		"concatenated":   append(bytes.Clone(stored), stored[len(prefix):]...),
	} {
		if _, err := decompressArchiveExtent(data); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}
