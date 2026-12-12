package managedsql

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/node"
	"github.com/mrchypark/rhiza/pkg/operator"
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
		if err := h.waitMigrationLearnerStartup(operationCtx); err != nil {
			return &SQLNotSubmittedError{Stage: SQLStageAdmission, Cause: err}
		}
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

// A newly adopted learner cannot submit schema work yet. Keep its peer/control
// runtime alive until actual promotion and its exact owning repair finish.
// A repair observation only delays startup: it never replaces the ordinary
// quorum/live admission below. An older promoted Pod's later repair is not its
// startup operation and is left to that unchanged admission gate.
func (h *Host) waitMigrationLearnerStartup(ctx context.Context) error {
	if h.cfg.Runtime.Learner == nil || h.initialAdmitted.Load() {
		return nil
	}
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := h.node.WaitForManagedLearnerPromotion(ctx); err != nil {
			return err
		}
		pending, err := h.migrationLearnerRepairPending(ctx, h.identity, h.cfg.Prepared == nil)
		if err != nil {
			return err
		}
		if !pending {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// ValidateManagedLearnerStartup is the Node's pre-promotion startup checker.
// It authenticates this exact repair, not application admission. Unlike an
// already-promoted retained restart it cannot accept a later repair as its own.
func (h *Host) ValidateManagedLearnerStartup(ctx context.Context, identity node.ManagedStartupIdentity) error {
	_, err := h.migrationLearnerRepairPending(ctx, identity, false)
	return err
}

func (h *Host) migrationLearnerRepairPending(ctx context.Context, identity node.ManagedStartupIdentity, retainedPromoted bool) (bool, error) {
	if identity != h.identity {
		return false, fmt.Errorf("migration learner execution identity changed")
	}
	var origin managedRepairOriginFile
	if json.Unmarshal(h.cfg.RepairOrigin, &origin) != nil || origin.Version != 1 || origin.Repair.PreparedHandoff == nil {
		return false, fmt.Errorf("migration learner lacks verified repair origin")
	}
	a, err := h.live(ctx)
	if err != nil {
		return false, err
	}
	if _, pending := a.Pending(); pending {
		return false, fmt.Errorf("migration learner startup has pending application write")
	}
	r, ok := a.Repair()
	if !ok || !reflect.DeepEqual(r.Plan, origin.Repair.Plan) {
		if retainedPromoted {
			return false, nil // Ordinary admission still owns any later repair's gate.
		}
		return false, fmt.Errorf("migration learner repair identity changed")
	}
	if !reflect.DeepEqual(r.PreparedHandoff, origin.Repair.PreparedHandoff) {
		return false, fmt.Errorf("migration learner prepared handoff changed")
	}
	binding, err := operator.ValidateV1Alpha2RepairPodBinding(ctx, h.cfg.Store, h.cfg.Ref, r.Plan)
	if err != nil {
		return false, err
	}
	if binding != origin.Binding {
		return false, fmt.Errorf("migration learner owner chain changed")
	}
	switch r.State {
	case "Completed":
		return false, nil
	case "Closed":
		return true, nil // Only the exact valid in-progress startup is a normal wait.
	default:
		return false, fmt.Errorf("migration learner repair is not active")
	}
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
