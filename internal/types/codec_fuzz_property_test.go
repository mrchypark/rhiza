package types

import (
	"bytes"
	"testing"
	"testing/quick"
)

func TestNotifyCommandRoundTripProperty(t *testing.T) {
	cfg := &quick.Config{MaxCount: 200}
	err := quick.Check(func(reqID, topic string, payload []byte) bool {
		if reqID == "" || topic == "" {
			return true
		}
		cmd := NotifyCommand{RequestID: reqID, Topic: topic, Payload: payload}
		encoded, err := EncodeNotifyCommand(cmd)
		if err != nil {
			// Invalid/oversized inputs are rejected cleanly.
			return true
		}
		decoded, ok, err := DecodeNotifyCommand(encoded)
		if err != nil || !ok {
			return false
		}
		return decoded.RequestID == cmd.RequestID &&
			decoded.Topic == cmd.Topic &&
			bytes.Equal(decoded.Payload, cmd.Payload)
	}, cfg)
	if err != nil {
		t.Fatal(err)
	}
}

func TestReadBarrierRoundTripProperty(t *testing.T) {
	cfg := &quick.Config{MaxCount: 200}
	err := quick.Check(func(nonce [ReadBarrierNonceSize]byte) bool {
		encoded := EncodeReadBarrier(nonce)
		ok, err := DecodeReadBarrier(encoded)
		return err == nil && ok
	}, cfg)
	if err != nil {
		t.Fatal(err)
	}
}

func FuzzDecodeSQLBatch(f *testing.F) {
	if enc, err := EncodeSQLBatch([]SQLCommand{{RequestID: "r1", SQL: "SELECT 1"}}); err == nil {
		f.Add(enc)
	}
	f.Add([]byte(nil))
	f.Add([]byte{0})
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _, _ = DecodeSQLBatch(data)
	})
}

func FuzzDecodeKVBatch(f *testing.F) {
	if enc, err := EncodeKVCommand(KVCommand{RequestID: "r1", Operation: "put", Key: "k", Value: []byte("v")}); err == nil {
		f.Add(enc)
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _, _ = DecodeKVBatch(data)
	})
}

func FuzzDecodeNotifyCommand(f *testing.F) {
	if enc, err := EncodeNotifyCommand(NotifyCommand{RequestID: "r1", Topic: "t", Payload: []byte("p")}); err == nil {
		f.Add(enc)
	}
	f.Add([]byte(nil))
	f.Add([]byte{1, 2, 3})
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _, _ = DecodeNotifyCommand(data)
	})
}

func FuzzDecodeManagedKVBatch(f *testing.F) {
	if enc, err := EncodeManagedKVCommand(KVCommand{RequestID: "r1", Operation: "put", Key: "k", Value: []byte("v")}); err == nil {
		f.Add(enc)
	}
	f.Add([]byte(nil))
	f.Add([]byte("{}"))
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _, _ = DecodeManagedKVBatch(data)
	})
}

func FuzzDecodeManagedGraphOriginal(f *testing.F) {
	f.Add([]byte(nil))
	f.Add([]byte("{}"))
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = DecodeManagedGraphOriginal(data)
	})
}

func FuzzDecodeReadBarrier(f *testing.F) {
	f.Add(EncodeReadBarrier([ReadBarrierNonceSize]byte{}))
	f.Add([]byte(nil))
	f.Add([]byte{1, 2, 3})
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = DecodeReadBarrier(data)
	})
}
