package node

import (
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func TestGuardedMigrationOnlyRechecksPrivateAdmissionSignal(t *testing.T) {
	missing := errors.Join(network.ErrDurabilityUnavailable, recovery.ErrArchiveHeadMissing)
	pending := &migrationAdmissionPending{cause: missing}
	for _, failure := range []error{
		missing, recovery.ErrArchiveSealed, network.ErrNotReady,
		ErrManagedAdmissionHistoryPending, network.ErrCommitUnknown,
		errors.Join(pending, network.ErrCommitUnknown),
		errors.Join(pending, recovery.ErrArchiveSealed),
	} {
		calls := 0
		got := waitGuardedMigration(t.Context(), func(context.Context) error {
			calls++
			return failure
		})
		if got != failure || calls != 1 {
			t.Fatalf("retried or changed failure %v: calls=%d got=%v", failure, calls, got)
		}
	}
	calls := 0
	got := waitGuardedMigration(t.Context(), func(context.Context) error {
		calls++
		if calls == 1 {
			return pending
		}
		return recovery.ErrArchiveSealed
	})
	if got != recovery.ErrArchiveSealed || calls != 2 {
		t.Fatalf("ignored new authority failure: calls=%d got=%v", calls, got)
	}
}

func TestGuardedMigrationMissingHeadIsBounded(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		got := waitGuardedMigration(ctx, func(context.Context) error {
			calls++
			if canceled || calls > 26 {
				cancel()
			}
			return &migrationAdmissionPending{cause: recovery.ErrArchiveHeadMissing}
		})
		cancel()
		if canceled {
			if got != context.Canceled || calls != 1 {
				t.Fatalf("ignored cancellation: calls=%d got=%v", calls, got)
			}
		} else if got != recovery.ErrArchiveHeadMissing || calls != 26 {
			t.Fatalf("missing HEAD did not fail closed: calls=%d got=%v", calls, got)
		}
	}
}
