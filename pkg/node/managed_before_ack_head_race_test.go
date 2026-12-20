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

	t.Run("rejects after HEAD previously observed", func(t *testing.T) {
		n := New(&types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityBeforeAck})
		n.archive = &recovery.Manager{}
		n.managedStartup = &ManagedStartupConfig{
			ExperimentalGenerationGuard: true,
			Identity:                    ManagedStartupIdentity{Fresh: true},
		}
		n.managedArchiveHeadObserved.Store(true)
		if n.canWaitForInitialArchiveHead() {
			t.Fatal("expected node that previously observed HEAD to fail closed")
		}
	})

	t.Run("rejects when archive or startup config is nil", func(t *testing.T) {
		n := New(&types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityBeforeAck})
		if n.canWaitForInitialArchiveHead() {
			t.Fatal("expected nil startup/archive to fail closed")
		}
		n.managedStartup = &ManagedStartupConfig{
			ExperimentalGenerationGuard: true,
			Identity:                    ManagedStartupIdentity{Fresh: true},
		}
		if n.canWaitForInitialArchiveHead() {
			t.Fatal("expected nil archive to fail closed")
		}
	})
}

func TestWaitForInitialArchiveHeadWith(t *testing.T) {
	alwaysWait := func() bool { return true }

	t.Run("succeeds once HEAD appears without arbitrary wall-clock cap", func(t *testing.T) {
		calls := 0
		err := waitForInitialArchiveHeadWith(t.Context(), recovery.ErrArchiveHeadMissing, time.Millisecond, alwaysWait, func(context.Context) error {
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
		err := waitForInitialArchiveHeadWith(t.Context(), recovery.ErrArchiveHeadMissing, time.Millisecond, alwaysWait, func(context.Context) error {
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

	t.Run("fails closed immediately when waiting is no longer allowed", func(t *testing.T) {
		allowed := true
		calls := 0
		err := waitForInitialArchiveHeadWith(t.Context(), recovery.ErrArchiveHeadMissing, time.Millisecond, func() bool { return allowed }, func(context.Context) error {
			calls++
			allowed = false
			return recovery.ErrArchiveHeadMissing
		})
		if !errors.Is(err, recovery.ErrArchiveHeadMissing) {
			t.Fatalf("expected ErrArchiveHeadMissing, got %v", err)
		}
		if calls != 1 {
			t.Fatalf("expected 1 poll before failing closed, got %d", calls)
		}
	})

	t.Run("returns context error when cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err := waitForInitialArchiveHeadWith(ctx, recovery.ErrArchiveHeadMissing, time.Hour, alwaysWait, func(context.Context) error {
			return recovery.ErrArchiveHeadMissing
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})
}

func TestCanWaitForInitialArchiveHeadBeforeAck(t *testing.T) {
	newFresh := func() *Node {
		n := New(&types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityBeforeAck})
		n.archive = &recovery.Manager{}
		n.managedStartup = &ManagedStartupConfig{
			ExperimentalGenerationGuard: true,
			Identity:                    ManagedStartupIdentity{Fresh: true},
		}
		return n
	}

	t.Run("allows fresh voter after application start when HEAD never observed", func(t *testing.T) {
		n := newFresh()
		n.managedApplicationStartDone.Store(true)
		if !n.canWaitForInitialArchiveHeadBeforeAck() {
			t.Fatal("expected fresh voter with unobserved HEAD to wait during before_ack")
		}
	})

	t.Run("fails closed once HEAD has been observed", func(t *testing.T) {
		n := newFresh()
		n.managedApplicationStartDone.Store(true)
		n.managedArchiveHeadObserved.Store(true)
		if n.canWaitForInitialArchiveHeadBeforeAck() {
			t.Fatal("expected node that previously observed HEAD to fail closed")
		}
	})

	t.Run("fails closed for existing registered WAL", func(t *testing.T) {
		n := newFresh()
		n.managedStartup.existingRegisteredWAL = true
		if n.canWaitForInitialArchiveHeadBeforeAck() {
			t.Fatal("expected existing registered WAL to fail closed")
		}
	})
	t.Run("fails closed for non-fresh non-bootstrap or recovery target", func(t *testing.T) {
		n := newFresh()
		n.managedStartup.Identity.Fresh = false
		n.managedStartup.BootstrapMember = false
		if n.canWaitForInitialArchiveHeadBeforeAck() {
			t.Fatal("expected non-fresh non-bootstrap voter to fail closed")
		}
		n.managedStartup.BootstrapMember = true
		n.managedStartup.RecoveryAnchorHash = [32]byte{1}
		if n.canWaitForInitialArchiveHeadBeforeAck() {
			t.Fatal("expected non-fresh recovery target to fail closed")
		}
	})
}

func TestCanWaitForPeerInitialArchiveHead(t *testing.T) {
	newSibling := func() *Node {
		n := New(&types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityBeforeAck})
		n.archive = &recovery.Manager{}
		n.managedStartup = &ManagedStartupConfig{
			ExperimentalGenerationGuard: true,
			BootstrapMember:             true,
			Identity:                    ManagedStartupIdentity{Fresh: false},
		}
		return n
	}

	t.Run("allows unregistered sibling bootstrap voter after E0 consumed", func(t *testing.T) {
		n := newSibling()
		if !n.canWaitForPeerInitialArchiveHead() {
			t.Fatal("expected sibling bootstrap voter to allow read-only initial HEAD wait")
		}
		if !n.canWaitForInitialArchiveHeadBeforeAck() {
			t.Fatal("expected before_ack barrier to allow read-only initial HEAD wait for sibling bootstrap voter")
		}
		if n.canWaitForInitialArchiveHead() {
			t.Fatal("sibling voter with Fresh=false must not gain HEAD origination privilege")
		}
	})

	t.Run("fails closed for recovery anchor target", func(t *testing.T) {
		n := newSibling()
		n.managedStartup.RecoveryAnchorHash = [32]byte{1}
		if n.canWaitForPeerInitialArchiveHead() {
			t.Fatal("expected DR target with recovery anchor to fail closed")
		}
	})

	t.Run("fails closed for non-bootstrap member", func(t *testing.T) {
		n := newSibling()
		n.managedStartup.BootstrapMember = false
		if n.canWaitForPeerInitialArchiveHead() {
			t.Fatal("expected non-bootstrap member to fail closed")
		}
	})

	t.Run("fails closed for existing registered WAL", func(t *testing.T) {
		n := newSibling()
		n.managedStartup.existingRegisteredWAL = true
		if n.canWaitForPeerInitialArchiveHead() {
			t.Fatal("expected existing registered WAL to fail closed")
		}
	})

	t.Run("fails closed once HEAD has been observed", func(t *testing.T) {
		n := newSibling()
		n.managedArchiveHeadObserved.Store(true)
		if n.canWaitForPeerInitialArchiveHead() {
			t.Fatal("expected node that previously observed HEAD to fail closed")
		}
	})

	t.Run("fails closed without generation guard or archive", func(t *testing.T) {
		n := newSibling()
		n.managedStartup.ExperimentalGenerationGuard = false
		if n.canWaitForPeerInitialArchiveHead() {
			t.Fatal("expected unguarded sibling to fail closed")
		}
		n.managedStartup.ExperimentalGenerationGuard = true
		n.archive = nil
		if n.canWaitForPeerInitialArchiveHead() {
			t.Fatal("expected nil archive to fail closed")
		}
	})
}
