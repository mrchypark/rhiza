package types

import (
	"bytes"
	"reflect"
	"testing"
)

func TestKVBinaryProfilesAndBatchFraming(t *testing.T) {
	c := KVCommand{RequestID: "a", Operation: "cas", Key: "key", Value: []byte{0, 255, kvNextItem}, Expected: []byte{}, ExpectedExists: true, TTLMS: 1, ObservedAtUnixMS: 22, ExpiresAtUnixMS: 23}
	ordinary, err := EncodeKVBatchItem(c)
	if err != nil {
		t.Fatal(err)
	}
	managed, err := EncodeManagedKVBatchItem(c)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := AssembleManagedKVBatch([][]byte{ordinary}); err == nil || AssembleKVBatch([][]byte{managed}) != nil {
		t.Fatal("cross-profile assembly accepted")
	}
	if len(AssembleKVBatch(nil)) != 7 {
		t.Fatal("batcher envelope size")
	}
	for _, tc := range []struct {
		item     []byte
		assemble func([][]byte) ([]byte, error)
		decode   func([]byte) ([]KVCommand, bool, error)
	}{
		{ordinary, func(items [][]byte) ([]byte, error) { return AssembleKVBatch(items), nil }, DecodeKVBatch},
		{managed, AssembleManagedKVBatch, DecodeManagedKVBatch},
	} {
		batch, err := tc.assemble([][]byte{tc.item, tc.item})
		if err != nil || len(batch) != 7+2*len(tc.item)+1 {
			t.Fatal("batcher sizing", err)
		}
		got, ok, err := tc.decode(batch)
		if err != nil || !ok || !reflect.DeepEqual(got, []KVCommand{c, c}) {
			t.Fatal("batch round trip", err)
		}
		reject := func(b []byte) {
			t.Helper()
			if got, ok, err := tc.decode(b); !ok || err == nil || got != nil {
				t.Fatal("bad batch exposed a prefix")
			}
		}
		for i := 5; i < len(batch); i++ {
			reject(batch[:i])
		}
		reject(append(bytes.Clone(batch), 0))
		for _, i := range []int{5, 6, 7, 7 + len(tc.item), 8 + len(tc.item)} {
			bad := bytes.Clone(batch)
			bad[i] ^= 1
			reject(bad)
		}
		clear(batch)
		got[0].Value[0] = 1
		if !reflect.DeepEqual(got[1], c) {
			t.Fatal("aliased payload")
		}
	}
	single, err := EncodeKVCommand(c)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, err := DecodeKVCommand(single); !ok || err != nil || !reflect.DeepEqual(got, c) {
		t.Fatal("ordinary singleton", err)
	}
	for _, bad := range [][]byte{append(single, 0), []byte("QKVC\x00{}"), append(bytes.Clone(kvCommandMagic), managed...)} {
		if _, ok, err := DecodeKVCommand(bad); !ok || err == nil {
			t.Fatal("invalid ordinary command")
		}
	}
}

func TestNotifyBinary(t *testing.T) {
	for _, blob := range [][]byte{nil, {}, {0, 255}} {
		c := NotifyCommand{RequestID: "id", Topic: "공지", Payload: blob}
		frame, err := EncodeNotifyCommand(c)
		if err != nil {
			t.Fatal(err)
		}
		got, ok, err := DecodeNotifyCommand(frame)
		if !ok || err != nil || !reflect.DeepEqual(got, c) {
			t.Fatal("notify roundtrip", err)
		}
		for i := 5; i < len(frame); i++ {
			if _, ok, err := DecodeNotifyCommand(frame[:i]); !ok || err == nil {
				t.Fatal("truncated notify")
			}
		}
		for _, bad := range [][]byte{append(bytes.Clone(frame), 0), []byte("QNTF\x00{}"), append(bytes.Clone(frame[:6]), 255, 255, 255, 255)} {
			if _, ok, err := DecodeNotifyCommand(bad); !ok || err == nil {
				t.Fatal("invalid notify")
			}
		}
		clear(frame)
		if !reflect.DeepEqual(got, c) {
			t.Fatal("notify aliases frame")
		}
	}
	c := NotifyCommand{RequestID: "n", Topic: "t", Payload: []byte{255}}
	got, err := NotifyFingerprint(c)
	if err != nil || got != FingerprintBatchItem("rhiza/notify", []byte(`{"request_id":"","topic":"t","payload":"/w=="}`)) {
		t.Fatal("notification fingerprint changed")
	}
}

func TestManagedKVBinaryPreservesFingerprint(t *testing.T) {
	c := KVCommand{RequestID: "n", Operation: "put", Key: "k", Value: []byte{255}, Expected: []byte{}, ObservedAtUnixMS: 22}
	got, err := ManagedKVFingerprint(c)
	want := FingerprintBatchItem("rhiza/managed-kv/v1", []byte(`{"request_id_b64":null,"operation":"put","key_b64":"aw==","value":"/w==","expected":null,"expected_exists":false,"ttl_ms":0}`))
	if err != nil || got != want {
		t.Fatal("managed fingerprint changed")
	}
}
