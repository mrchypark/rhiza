package qlog

import (
	"bytes"
	"testing"
	"testing/quick"
)

func TestEntryRoundTripProperty(t *testing.T) {
	cfg := &quick.Config{MaxCount: 200}
	err := quick.Check(func(slot uint64, hash [32]byte, entryType uint8, payload []byte) bool {
		if len(payload) > 16<<10 {
			payload = payload[:16<<10]
		}
		e := Entry{
			Slot:    slot,
			Hash:    hash,
			Type:    EntryType(entryType),
			Payload: payload,
		}
		encoded := e.Encode()
		decoded, consumed, err := DecodeEntry(encoded)
		if err != nil || consumed != len(encoded) {
			return false
		}
		return decoded.Slot == e.Slot &&
			decoded.Hash == e.Hash &&
			decoded.Type == e.Type &&
			bytes.Equal(decoded.Payload, e.Payload)
	}, cfg)
	if err != nil {
		t.Fatal(err)
	}
}

func FuzzDecodeEntry(f *testing.F) {
	valid := Entry{Slot: 1, Type: EntryProposal, Payload: []byte("hello")}.Encode()
	f.Add(valid)
	f.Add(valid[:len(valid)-1])
	f.Add([]byte(nil))
	f.Add([]byte{0xff, 0xff})
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _, _ = DecodeEntry(data)
	})
}
