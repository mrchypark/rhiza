package node

import (
	"context"
	"errors"
	"testing"
	"time"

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

func TestWaitForInitialArchiveHeadWith(t *testing.T) {
	t.Run("default wait limit covers cold initial HEAD publication", func(t *testing.T) {
		if initialArchiveHeadWaitLimit < 30*time.Second {
			t.Fatalf("initialArchiveHeadWaitLimit=%s is too short for cold bootstrap HEAD publication", initialArchiveHeadWaitLimit)
		}
	})

	t.Run("succeeds after repeated missing HEAD polls", func(t *testing.T) {
		calls := 0
		err := waitForInitialArchiveHeadWith(t.Context(), recovery.ErrArchiveHeadMissing, 200*time.Millisecond, 5*time.Millisecond, func(context.Context) error {
			calls++
			if calls < 5 {
				return recovery.ErrArchiveHeadMissing
			}
			return nil
		})
		if err != nil {
			t.Fatalf("expected nil after HEAD appeared, got %v", err)
		}
		if calls != 5 {
			t.Fatalf("expected 5 polls, got %d", calls)
		}
	})

	t.Run("stops immediately on non-missing error", func(t *testing.T) {
		sentinel := errors.New("generation sealed")
		calls := 0
		err := waitForInitialArchiveHeadWith(t.Context(), recovery.ErrArchiveHeadMissing, 200*time.Millisecond, 5*time.Millisecond, func(context.Context) error {
			calls++
			return sentinel
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("expected %v, got %v", sentinel, err)
		}
		if calls != 1 {
			t.Fatalf("expected 1 poll, got %d", calls)
		}
	})

	t.Run("returns context error when cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err := waitForInitialArchiveHeadWith(ctx, recovery.ErrArchiveHeadMissing, 200*time.Millisecond, 50*time.Millisecond, func(context.Context) error {
			return recovery.ErrArchiveHeadMissing
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})

	t.Run("fails closed with missing HEAD when deadline expires", func(t *testing.T) {
		err := waitForInitialArchiveHeadWith(t.Context(), recovery.ErrArchiveHeadMissing, 25*time.Millisecond, 5*time.Millisecond, func(context.Context) error {
			return recovery.ErrArchiveHeadMissing
		})
		if !errors.Is(err, recovery.ErrArchiveHeadMissing) {
			t.Fatalf("expected ErrArchiveHeadMissing, got %v", err)
		}
	})
}
