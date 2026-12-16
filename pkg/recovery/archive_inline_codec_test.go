package recovery

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"reflect"
	"strings"
	"testing"

	"github.com/thanos-io/objstore"
)

func TestInlineHeadCodecRoundTrip(t *testing.T) {
	inline := bytes.Repeat([]byte{0x9d}, maxInlineExtentSize)
	external := archiveHead{ConfigID: 1, Generation: 4, Tip: 3, TailHash: sha256.Sum256(inline), TailObject: 2}
	legacy, err := encodeHead(external)
	if err != nil || len(legacy) != headHeaderSize+archiveCRCSize || string(legacy[:8]) != "RHZAHD3!" {
		t.Fatalf("legacy header changed: %v", err)
	}
	external.InlineFormat = true
	withTail := external
	withTail.Inline = inline
	withLock := withTail
	withLock.Maintenance = &archiveGCLock{OwnerID: strings.Repeat("a", maxInlineOwnerSize), Generation: 5, LeaseUntilMS: 123}
	sealed := external
	sealed.Sealed, sealed.SealOwner = true, [32]byte{4}
	for name, head := range map[string]archiveHead{
		"empty":    {ConfigID: 1, Generation: 1, InlineFormat: true},
		"external": external, "inline": withTail, "maintenance": withLock, "sealed": sealed,
	} {
		t.Run(name, func(t *testing.T) {
			data, err := encodeHead(head)
			if err != nil {
				t.Fatal(err)
			}
			if string(data[:8]) != inlineHeadMagic || len(data) > maxInlineHeadSize {
				t.Fatal("invalid envelope")
			}
			if name == "external" && !bytes.Equal(data[inlineHeadHeaderSize:len(data)-archiveCRCSize], legacy) {
				t.Fatal("nested legacy bytes changed")
			}
			got, err := decodeHead(data)
			if err != nil || !reflect.DeepEqual(got, head) {
				t.Fatalf("round trip failed: %v", err)
			}
			if got.Maintenance != nil {
				got.Maintenance.version = &objstore.ObjectVersion{Value: "not-on-wire"}
			}
			encoded, err := encodeHead(got)
			if err != nil || !bytes.Equal(data, encoded) {
				t.Fatalf("noncanonical re-encoding: %v", err)
			}
			clear(data)
			if !bytes.Equal(got.Inline, head.Inline) {
				t.Fatal("decoded tail aliases caller buffer")
			}
		})
	}
}

func TestInlineHeadCodecRejectInvalidState(t *testing.T) {
	tail := []byte("stored extent")
	head := archiveHead{ConfigID: 1, Generation: 1, Tip: 1, TailObject: 1, InlineFormat: true, Inline: tail, TailHash: sha256.Sum256(tail)}
	for name, change := range map[string]func(*archiveHead){
		"legacy-tail": func(h *archiveHead) { h.InlineFormat = false },
		"legacy-lock": func(h *archiveHead) {
			h.InlineFormat, h.Inline = false, nil
			h.Maintenance = &archiveGCLock{OwnerID: "gc", Generation: 1, LeaseUntilMS: 1}
		},
		"hash":   func(h *archiveHead) { h.TailHash[0] ^= 1 },
		"object": func(h *archiveHead) { h.TailObject = 0 },
		"future": func(h *archiveHead) { h.TailObject++ },
		"oversize": func(h *archiveHead) {
			h.Inline = make([]byte, maxInlineExtentSize+1)
			h.TailHash = sha256.Sum256(h.Inline)
		},
	} {
		bad := head
		change(&bad)
		if _, err := encodeHead(bad); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
	for _, owner := range []string{"", " ", "a\x00b", "a\n", "\xff", strings.Repeat("x", maxInlineOwnerSize+1)} {
		head.Maintenance = &archiveGCLock{OwnerID: owner, Generation: 1, LeaseUntilMS: 1}
		if _, err := encodeHead(head); err == nil {
			t.Error("accepted invalid owner")
		}
	}
}

func TestInlineHeadCodecRejectCorruption(t *testing.T) {
	tail := []byte("stored extent")
	head := archiveHead{ConfigID: 1, Generation: 1, Tip: 1, TailObject: 1, InlineFormat: true, Inline: tail, TailHash: sha256.Sum256(tail),
		Maintenance: &archiveGCLock{OwnerID: "gc", Generation: 2, LeaseUntilMS: 3}}
	data, err := encodeHead(head)
	if err != nil {
		t.Fatal(err)
	}
	for i := range len(data) {
		if _, err := decodeHead(data[:i]); err == nil {
			t.Fatalf("accepted truncated length %d", i)
		}
	}
	bad := bytes.Clone(data)
	bad[len(bad)-1] ^= 1
	if _, err := decodeHead(bad); err == nil {
		t.Fatal("accepted bad checksum")
	}
	for name, change := range map[string]func([]byte){
		"size":          func(b []byte) { b[11]++ },
		"nested-size":   func(b []byte) { binary.BigEndian.PutUint32(b[12:], ^uint32(0)) },
		"tail-size":     func(b []byte) { b[16] = 0xff },
		"owner-size":    func(b []byte) { b[18] = 0xff },
		"no-owner":      func(b []byte) { b[19] = 0; b[17] += 2 },
		"no-generation": func(b []byte) { clear(b[20:28]) },
		"expired-zero":  func(b []byte) { clear(b[28:36]) },
		"negative":      func(b []byte) { b[28] = 0x80 },
		"nested-crc":    func(b []byte) { b[inlineHeadHeaderSize+20] ^= 1 },
		"tail-hash":     func(b []byte) { b[len(b)-archiveCRCSize-3] ^= 1 },
		"owner":         func(b []byte) { b[len(b)-archiveCRCSize-1] = 0xff },
	} {
		bad := bytes.Clone(data)
		change(bad)
		end := len(bad) - archiveCRCSize
		binary.BigEndian.PutUint32(bad[end:], crc32.Checksum(bad[:end], archiveCRCTable))
		if _, err := decodeHead(bad); err == nil {
			t.Errorf("accepted %s with valid outer CRC", name)
		}
	}
}
