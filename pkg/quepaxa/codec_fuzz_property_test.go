package quepaxa

import (
	"testing"
	"testing/quick"
)

func TestReadBarrierRoundTripProperty(t *testing.T) {
	cfg := &quick.Config{MaxCount: 200}
	err := quick.Check(func(nonce [ReadBarrierNonceSize]byte) bool {
		ok, err := DecodeReadBarrier(EncodeReadBarrier(nonce))
		return err == nil && ok
	}, cfg)
	if err != nil {
		t.Fatal(err)
	}
}

func TestLeaderScheduleRoundTripProperty(t *testing.T) {
	cfg := &quick.Config{MaxCount: 100}
	err := quick.Check(func(names []string) bool {
		if len(names) > 16 {
			names = names[:16]
		}
		members := make([]NodeID, 0, len(names))
		for _, n := range names {
			if n == "" || len(n) > 64 {
				continue
			}
			members = append(members, NodeID(n))
		}
		if len(members) == 0 {
			return true
		}
		encoded, err := EncodeLeaderSchedule(members)
		if err != nil {
			return true
		}
		decoded, ok, err := DecodeLeaderSchedule(encoded)
		if err != nil || !ok || len(decoded) != len(members) {
			return false
		}
		for i := range members {
			if decoded[i] != members[i] {
				return false
			}
		}
		return true
	}, cfg)
	if err != nil {
		t.Fatal(err)
	}
}

func FuzzDecodeCertificate(f *testing.F) {
	f.Add([]byte(certMagic))
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _, _ = DecodeCertificate(data)
	})
}

func FuzzDecodeCheckpointSeal(f *testing.F) {
	f.Add([]byte(nil))
	f.Add([]byte("{}"))
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _, _ = DecodeCheckpointSeal(data)
	})
}

func FuzzDecodeLeaderSchedule(f *testing.F) {
	if enc, err := EncodeLeaderSchedule([]NodeID{"n1", "n2", "n3"}); err == nil {
		f.Add(enc)
	}
	f.Add([]byte(nil))
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _, _ = DecodeLeaderSchedule(data)
	})
}

func FuzzDecodeReconfiguration(f *testing.F) {
	f.Add([]byte(nil))
	f.Add([]byte("{}"))
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = DecodeReconfiguration(data)
	})
}

func FuzzDecodeReadBarrier(f *testing.F) {
	f.Add(EncodeReadBarrier([ReadBarrierNonceSize]byte{}))
	f.Add([]byte(nil))
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = DecodeReadBarrier(data)
	})
}
