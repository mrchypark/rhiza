//go:build rhiza_local_testhooks

package materializer

import (
	"context"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/types"
)

func TestGraphPendingMetadataCalls(t *testing.T) {
	for _, n := range []int{1, 16, 64} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			value, err := types.EncodeGraphBatch(orderedBoundaryCommands(n))
			if err != nil {
				t.Fatal(err)
			}
			var puts, deletes, groups, signals atomic.Int32
			restore := localtesthooks.Set(func(event string) {
				switch event {
				case "materializer:graph:pending-put":
					puts.Add(1)
				case "materializer:graph:pending-delete":
					deletes.Add(1)
				case "materializer:graph:ordered-group":
					groups.Add(1)
				case "materializer:graph:publication-change":
					signals.Add(1)
				}
			})
			defer restore()
			if err := m.Apply(context.Background(), 1, value); err != nil {
				t.Fatal(err)
			}
			var want, wantGroups int32
			if n > 1 {
				want, wantGroups = 1, int32((n+31)/32)
			}
			if puts.Load() != want || deletes.Load() != want || groups.Load() != wantGroups {
				t.Fatalf("PUT=%d DELETE=%d groups=%d; want %d, %d, %d", puts.Load(), deletes.Load(), groups.Load(), want, want, wantGroups)
			}
			if wantGroups > 0 && signals.Load() != wantGroups {
				t.Fatalf("publication signals=%d, want one per ordered group (%d)", signals.Load(), wantGroups)
			}
			if _, found, err := m.graph.getMetadataValue(graphPendingKey); err != nil || found {
				t.Fatalf("pending after completion: found=%v err=%v", found, err)
			}
		})
	}
}

func TestGraphPendingConflictStillRejected(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.graph.update(func(tx *latticedb.Tx) error {
		return setPendingGraphApply(tx, 1, [32]byte{1})
	}); err != nil {
		t.Fatal(err)
	}
	for _, want := range []graphJournalEntry{{Slot: 2, Hash: [32]byte{1}}, {Slot: 1, Hash: [32]byte{2}}} {
		for _, advance := range []bool{false, true} {
			err := m.graph.update(func(tx *latticedb.Tx) error {
				if advance {
					return advanceGraphMetadata(tx, want.Slot, want.Hash, 0)
				}
				return setPendingGraphApply(tx, want.Slot, want.Hash)
			})
			if err == nil || !strings.Contains(err.Error(), "pending graph apply marker conflicts") {
				t.Fatalf("advance=%v conflict err=%v", advance, err)
			}
		}
	}
}
