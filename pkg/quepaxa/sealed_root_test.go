package quepaxa

import (
	"crypto/sha256"
	"testing"
)

func TestRecordSealedRootMonotonicAndDurableSlotPreservation(t *testing.T) {
	root := sha256.Sum256([]byte("dup-qckp-root"))

	t.Run("same-index out-of-order duplicates", func(t *testing.T) {
		c := &Core{
			sealedRoots:      make(map[[32]byte]SealedCheckpoint),
			earliestSealSlot: make(map[[32]byte]Slot),
			floor:            100,
			floorRoot:        root,
			durableThrough:   102,
		}
		seal := CheckpointSeal{Index: 100, RootHash: root}
		c.recordSealedRootLocked(seal, 105)
		c.recordSealedRootLocked(seal, 101)

		if got := c.sealedRoots[root].DecisionSlot; got != 105 {
			t.Fatalf("sealedRoots DecisionSlot = %d, want 105", got)
		}
		if got := c.earliestSealSlot[root]; got != 101 {
			t.Fatalf("earliestSealSlot = %d, want 101", got)
		}
		if slot, ok := c.durableSealSlotLocked(100, root); !ok || slot != 101 {
			t.Fatalf("durableSealSlotLocked = (%d, %v), want (101, true)", slot, ok)
		}
	})

	t.Run("cross-index ascending resets earliestSealSlot", func(t *testing.T) {
		c := &Core{
			sealedRoots:      make(map[[32]byte]SealedCheckpoint),
			earliestSealSlot: make(map[[32]byte]Slot),
			floor:            105,
			floorRoot:        root,
			durableThrough:   108,
		}
		c.recordSealedRootLocked(CheckpointSeal{Index: 100, RootHash: root}, 106)
		c.recordSealedRootLocked(CheckpointSeal{Index: 105, RootHash: root}, 110)

		if got := c.sealedRoots[root]; got.Index != 105 || got.DecisionSlot != 110 {
			t.Fatalf("sealedRoots = %+v, want Index=105 DecisionSlot=110", got)
		}
		if got := c.earliestSealSlot[root]; got != 110 {
			t.Fatalf("earliestSealSlot = %d, want 110 (must not retain slot 106 from Index 100)", got)
		}
		if slot, ok := c.durableSealSlotLocked(105, root); ok {
			t.Fatalf("expected undurable Index=105 seal to be rejected, got (%d, true)", slot)
		}
	})

	t.Run("cross-index descending ignores older index", func(t *testing.T) {
		c := &Core{
			sealedRoots:      make(map[[32]byte]SealedCheckpoint),
			earliestSealSlot: make(map[[32]byte]Slot),
			floor:            105,
			floorRoot:        root,
			durableThrough:   108,
		}
		c.recordSealedRootLocked(CheckpointSeal{Index: 105, RootHash: root}, 110)
		c.recordSealedRootLocked(CheckpointSeal{Index: 105, RootHash: root}, 106)
		c.recordSealedRootLocked(CheckpointSeal{Index: 100, RootHash: root}, 101)

		if got := c.sealedRoots[root]; got.Index != 105 || got.DecisionSlot != 110 {
			t.Fatalf("sealedRoots = %+v, want Index=105 DecisionSlot=110", got)
		}
		if got := c.earliestSealSlot[root]; got != 106 {
			t.Fatalf("earliestSealSlot = %d, want 106 (must ignore Index 100)", got)
		}
		if slot, ok := c.durableSealSlotLocked(105, root); !ok || slot != 106 {
			t.Fatalf("durableSealSlotLocked = (%d, %v), want (106, true)", slot, ok)
		}
	})

	t.Run("higher index with decisionSlot <= index clears stale earliestSealSlot", func(t *testing.T) {
		c := &Core{
			sealedRoots:      make(map[[32]byte]SealedCheckpoint),
			earliestSealSlot: make(map[[32]byte]Slot),
			floor:            105,
			floorRoot:        root,
			durableThrough:   108,
		}
		c.recordSealedRootLocked(CheckpointSeal{Index: 100, RootHash: root}, 106)
		c.recordSealedRootLocked(CheckpointSeal{Index: 105, RootHash: root}, 105)

		if _, has := c.earliestSealSlot[root]; has {
			t.Fatalf("expected stale earliestSealSlot to be cleared, got %d", c.earliestSealSlot[root])
		}
		if slot, ok := c.durableSealSlotLocked(105, root); ok {
			t.Fatalf("expected invalid decisionSlot<=index seal to be rejected, got (%d, true)", slot)
		}
	})
}
