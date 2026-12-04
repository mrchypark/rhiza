package materializer

import (
	"fmt"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
	"github.com/mrchypark/rhiza/internal/types"
)

var graphPruneProfileKeySink []byte

// BenchmarkGraphPrunePhases uses the dense gap=1, batch=8 prune fixture.
// Each transaction measurement includes its begin and completion costs.
func BenchmarkGraphPrunePhases(b *testing.B) {
	const firstSlot, slotCount, batchSize = 257, 256, 8
	ids := make([]string, 0, slotCount*batchSize)
	keys := make([][]byte, 0, slotCount*(batchSize+1))
	for slot := firstSlot; slot < firstSlot+slotCount; slot++ {
		keys = append(keys, graphSlotKey(uint64(slot)))
		for item := 0; item < batchSize; item++ {
			id := fmt.Sprintf("slot-%d-request-%d", slot, item)
			ids = append(ids, id)
			keys = append(keys, graphRequestKey(id))
		}
	}

	b.Run("keys", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			for slot := firstSlot; slot < firstSlot+slotCount; slot++ {
				graphPruneProfileKeySink = graphSlotKey(uint64(slot))
				for item := 0; item < batchSize; item++ {
					graphPruneProfileKeySink = graphRequestKey(ids[(slot-firstSlot)*batchSize+item])
				}
			}
		}
	})

	for _, phase := range []string{"empty-update", "get-view", "delete-update"} {
		b.Run(phase, func(b *testing.B) {
			m, err := Open(b.TempDir()+"/graph.db", 1)
			if err != nil {
				b.Fatal(err)
			}
			defer m.Close()
			seed := func() error {
				return m.graph.db.Update(func(tx *latticedb.Tx) error {
					for slot := firstSlot; slot < firstSlot+slotCount; slot++ {
						for item := 0; item < batchSize; item++ {
							id := ids[(slot-firstSlot)*batchSize+item]
							request := graphRequest{Receipt: types.MutationReceipt{Slot: uint64(slot), Status: types.MutationCommitted, Applied: true}}
							if err := putRequest(tx, id, request); err != nil {
								return err
							}
						}
					}
					return nil
				})
			}
			if err := seed(); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if phase == "delete-update" {
					b.StopTimer()
					if err := seed(); err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
				}
				switch phase {
				case "empty-update":
					err = m.graph.db.Update(func(*latticedb.Tx) error { return nil })
				case "get-view":
					err = m.graph.db.View(func(tx *latticedb.Tx) error {
						for _, key := range keys {
							_, found, err := tx.GetAppMetadata(key)
							if err != nil {
								return err
							}
							if !found {
								return fmt.Errorf("missing metadata key %q", key)
							}
						}
						return nil
					})
				case "delete-update":
					err = m.graph.db.Update(func(tx *latticedb.Tx) error {
						for _, key := range keys {
							if err := tx.DeleteAppMetadata(key); err != nil {
								return err
							}
						}
						return nil
					})
				}
				if err != nil {
					b.Fatal(err)
				}
				if phase == "delete-update" {
					b.StopTimer()
					err = m.graph.db.View(func(tx *latticedb.Tx) error {
						for _, key := range keys {
							_, found, err := tx.GetAppMetadata(key)
							if err != nil {
								return err
							}
							if found {
								return fmt.Errorf("metadata key still exists: %q", key)
							}
						}
						return nil
					})
					if err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
				}
			}
		})
	}
}
