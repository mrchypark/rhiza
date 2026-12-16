package quepaxa

import (
	"crypto/sha256"
	"encoding/binary"
	"testing"
)

// BenchmarkPruneDeadValues4096 measures one unreferenced eviction candidate
// against a full resident window; no early exit for a still-live hash.
func BenchmarkPruneDeadValues4096(b *testing.B) {
	const resident = 4096
	payload := func(slot Slot) []byte {
		return binary.BigEndian.AppendUint64(nil, uint64(slot))
	}
	core := &Core{
		decided:          make(map[Slot]DecidedValue, resident),
		recorders:        make(map[Slot]ISR, resident),
		values:           make(map[ValueHash][]byte, resident+1),
		valueDurable:     make(map[ValueHash]bool, resident+1),
		maxRetainedSlots: resident,
	}
	for slot := Slot(1); slot <= resident; slot++ {
		value := payload(slot)
		hash := ValueHash(sha256.Sum256(value))
		core.decided[slot] = DecidedValue{Slot: slot, Hash: hash, Value: value}
		core.recorders[slot] = ISR{FirstCurrent: &Proposal{Hash: hash}}
		core.values[hash], core.valueDurable[hash] = value, true
	}
	value := payload(0)
	hash := ValueHash(sha256.Sum256(value))
	b.ReportAllocs()
	for b.Loop() {
		core.values[hash], core.valueDurable[hash] = value, true
		core.pruneDeadValuesLocked(map[ValueHash]struct{}{hash: {}})
	}
	if len(core.values) != resident || len(core.valueDurable) != resident {
		b.Fatal("unexpected resident count")
	}
}
