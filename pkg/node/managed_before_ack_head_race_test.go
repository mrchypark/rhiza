package node

import (
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func TestCanWaitForInitialArchiveHead(t *testing.T) {
	t.Run("fresh unstarted guarded voter with tip zero", func(t *testing.T) {
		n := New(&types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityBeforeAck})
		n.archive = &recovery.Manager{}
		n.managedStartup = &ManagedStartupConfig{
			ExperimentalGenerationGuard: true,
			Identity:                    ManagedStartupIdentity{Fresh: true},
		}
		if !n.canWaitForInitialArchiveHead() {
			t.Fatal("expected fresh unstarted guarded voter with archive tip 0 to allow initial HEAD wait")
		}
	})

	t.Run("rejects non-fresh voter", func(t *testing.T) {
		n := New(&types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityBeforeAck})
		n.archive = &recovery.Manager{}
		n.managedStartup = &ManagedStartupConfig{
			ExperimentalGenerationGuard: true,
			Identity:                    ManagedStartupIdentity{Fresh: false},
		}
		if n.canWaitForInitialArchiveHead() {
			t.Fatal("expected non-fresh voter to fail closed on missing HEAD")
		}
	})

	t.Run("rejects existing registered WAL", func(t *testing.T) {
		n := New(&types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityBeforeAck})
		n.archive = &recovery.Manager{}
		n.managedStartup = &ManagedStartupConfig{
			ExperimentalGenerationGuard: true,
			Identity:                    ManagedStartupIdentity{Fresh: true},
			existingRegisteredWAL:       true,
		}
		if n.canWaitForInitialArchiveHead() {
			t.Fatal("expected existing registered WAL to fail closed on missing HEAD")
		}
	})

	t.Run("rejects after application start recorded", func(t *testing.T) {
		n := New(&types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityBeforeAck})
		n.archive = &recovery.Manager{}
		n.managedStartup = &ManagedStartupConfig{
			ExperimentalGenerationGuard: true,
			Identity:                    ManagedStartupIdentity{Fresh: true},
		}
		n.managedApplicationStartDone.Store(true)
		if n.canWaitForInitialArchiveHead() {
			t.Fatal("expected started node to fail closed on missing HEAD")
		}
	})

	t.Run("rejects without generation guard", func(t *testing.T) {
		n := New(&types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityBeforeAck})
		n.archive = &recovery.Manager{}
		n.managedStartup = &ManagedStartupConfig{
			ExperimentalGenerationGuard: false,
			Identity:                    ManagedStartupIdentity{Fresh: true},
		}
		if n.canWaitForInitialArchiveHead() {
			t.Fatal("expected unguarded node to skip initial HEAD wait")
		}
	})
}
