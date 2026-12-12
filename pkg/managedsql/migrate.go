package managedsql

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/node"
)

// Migration is the same ordered schema definition used by the embedded DB.
type Migration = types.Migration

// Migrate applies the complete ordered migration plan through the same retained
// original and receipt path as other SQL writes. DDL and the existing migration
// ledger row commit atomically. A repeated definition is a no-op; an unknown
// outcome retains its exact request ID for RequestStatus and RecoverRequest.
// The plan must contain contiguous versions starting at 1.
// Each version commits independently; an error can leave an applied prefix.
// Callers must not mutate the plan or statements until Migrate returns.
func (h *Host) Migrate(ctx context.Context, migrations []Migration) error {
	for i, migration := range migrations {
		if err := network.ValidateMigrationInput(migration.Version, migration.Name, migration.Statements); err != nil {
			return err
		}
		if migration.Version != int64(i+1) || migration.Name == "" || len(migration.Statements) == 0 {
			return fmt.Errorf("%w: migrations require contiguous versions starting at 1", network.ErrInvalidRequest)
		}
		if err := materializer.ValidateMigrationDefinition(migration); err != nil {
			return fmt.Errorf("%w: %v", network.ErrInvalidRequest, err)
		}
	}
	if len(migrations) > 0 {
		operationCtx, release := h.internalRequestContext(ctx)
		defer release()
		if err := waitMigrationAdmission(operationCtx, h.ensureInitialRequestAdmission); err != nil {
			return &SQLNotSubmittedError{Stage: SQLStageAdmission, Cause: err}
		}
	}
	for _, migration := range migrations {
		digest := types.MigrationChecksum(migration)
		checksum := hex.EncodeToString(digest[:])
		request := ExecuteRequest{RequestID: checksum, Statements: migration.Statements, Migration: &types.SQLMigration{Version: migration.Version, Name: migration.Name, Checksum: checksum}}
		if err := network.ValidateExecuteRequest(request); err != nil {
			return err
		}
		result, err := h.Execute(ctx, request)
		if err != nil {
			return err
		}
		if result.Status != types.MutationCommitted {
			return fmt.Errorf("migration %d failed: %s", request.Migration.Version, result.ErrorCode)
		}
	}
	return nil
}

// Concurrent startup migrations may advance recorded or certified history while
// another Host establishes initial admission. Wait only for these typed,
// pre-submission observations; every attempt rechecks quorum, history and live authority.
// UNKNOWN outcomes and all other errors are returned, never retried here.
func waitMigrationAdmission(ctx context.Context, admit func(context.Context) error) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := admit(ctx)
		if !errors.Is(err, node.ErrManagedAdmissionHistoryPending) && !errors.Is(err, node.ErrManagedAdmissionSnapshotChanged) {
			return err
		}
		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
