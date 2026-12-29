package materializer

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// BenchmarkOriginalWindowWrite starts with a full retention window so every
// measured application write expires a distinct original and receipt.
func BenchmarkOriginalWindowWrite(b *testing.B) {
	m, err := OpenManagedSQLKVWithOriginals(filepath.Join(b.TempDir(), "db.sqlite"), 1, 1024)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := m.Close(); err != nil {
			b.Error(err)
		}
	})
	command := types.KVCommand{Key: "key", Operation: "put", Value: []byte("value")}
	decision := func(slot uint64) quepaxa.DecidedValue {
		command.RequestID = fmt.Sprint(slot)
		item, err := types.EncodeManagedKVBatchItem(command)
		if err != nil {
			b.Fatal(err)
		}
		value, err := types.AssembleManagedKVBatch([][]byte{item})
		if err != nil {
			b.Fatal(err)
		}
		return quepaxa.DecidedValue{Slot: quepaxa.Slot(slot), Value: value}
	}
	page := make([]quepaxa.DecidedValue, 1024)
	for i := range page {
		page[i] = decision(uint64(i + 1))
	}
	ctx := b.Context()
	if err := m.ApplyBatch(ctx, page); err != nil {
		b.Fatal(err)
	}
	slot := uint64(len(page))
	checkWindow := func() {
		b.Helper()
		for _, table := range []string{"_rhiza_request_original", "_rhiza_idempotency"} {
			var count, first, last uint64
			if err := m.writer.QueryRowContext(ctx, "SELECT COUNT(*), MIN(commit_slot), MAX(commit_slot) FROM "+table).Scan(&count, &first, &last); err != nil {
				b.Fatal(err)
			}
			if count != uint64(len(page)) || first != slot-count+1 || last != slot {
				b.Fatalf("%s at slot %d: count=%d first=%d last=%d", table, slot, count, first, last)
			}
		}
	}
	checkWindow()
	slot++
	if err := m.ApplyBatch(ctx, []quepaxa.DecidedValue{decision(slot)}); err != nil {
		b.Fatal(err)
	}
	checkWindow()
	b.ReportAllocs()
	for b.Loop() {
		slot++
		if err := m.ApplyBatch(ctx, []quepaxa.DecidedValue{decision(slot)}); err != nil {
			b.Fatal(err)
		}
	}
	checkWindow()
}
