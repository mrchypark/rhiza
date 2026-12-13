//go:build rhiza_local_testhooks

package managedsql

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

type learnerStartupMutationKey struct{}

// No application HTTP listener is opened by this fixture. The authenticated
// learner RPC has already succeeded, while the survivor is held before ADD.
// Migrate must keep that actual peer alive instead of returning ErrNotReady;
// the ordinary admission and migration ledger still run after ADD/REMOVE.
func TestManagedMigrateWaitsForActualPreparedLearnerStartup(t *testing.T) {
	for _, restart := range []bool{false, true} {
		name := "new"
		if restart {
			name = "retained-before-promotion"
		}
		t.Run(name, func(t *testing.T) { runMigrationLearnerStartup(t, restart) })
	}
}

func runMigrationLearnerStartup(t *testing.T, restart bool) {
	runReplaceVoterWithStartup(t, nil, func(ctx context.Context, learner *Host, _ Config) func(*Host) {
		if err := learner.Ready(ctx); err == nil {
			t.Fatal("application admitted before actual learner promotion")
		}
		plan := []Migration{
			{Version: 1, Name: "learner-startup", Statements: []types.SQLStatement{{SQL: "CREATE TABLE learner_startup(id INTEGER PRIMARY KEY)"}}},
			{Version: 2, Name: "learner-startup-note", Statements: []types.SQLStatement{{SQL: "ALTER TABLE learner_startup ADD COLUMN note TEXT NOT NULL DEFAULT ''"}}},
		}
		migrationCtx, cancel := context.WithCancel(ctx)
		result := make(chan error, 1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			result <- learner.Migrate(migrationCtx, plan)
		}()
		t.Cleanup(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Error("startup migration did not drain after cancellation")
			}
		})
		select {
		case err := <-result:
			t.Fatalf("prepared learner ended schema startup before survivors could promote it: %v", err)
		case <-time.After(60 * time.Millisecond):
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if err := learner.Ready(ctx); err == nil {
			t.Fatal("waiting schema startup opened application readiness")
		}
		assertLearnerStartupRejectsChangedOperation(t, ctx, learner, plan)
		for _, fatal := range []error{network.ErrNotReady, network.ErrCommitUnknown, network.ErrRequestConflict, errors.New("authority unavailable"), errors.New("corrupt runtime")} {
			probe := context.WithValue(ctx, learnerStartupFailureKey{}, fatal)
			if err := learner.Migrate(probe, plan); !errors.Is(err, fatal) || !errors.Is(err, ErrSQLNotSubmitted) {
				t.Fatalf("startup must preserve hard failure %v: %v", fatal, err)
			}
		}
		canceled, stop := context.WithCancel(ctx)
		stop()
		if err := learner.Migrate(canceled, plan); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled learner startup: %v", err)
		}
		deadline, stopDeadline := context.WithTimeout(ctx, 25*time.Millisecond)
		defer stopDeadline()
		if err := learner.Migrate(deadline, plan); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("in-flight learner startup cancellation: %v", err)
		}
		first := true
		return func(active *Host) {
			if first {
				first = false
				select {
				case err := <-result:
					if err != nil {
						t.Fatalf("schema after actual ADD/REMOVE: %v", err)
					}
				case <-ctx.Done():
					t.Fatal("learner schema never finished after actual promotion", ctx.Err())
				}
			}
			if err := active.Migrate(ctx, plan); err != nil {
				t.Fatalf("same-init schema reopen/repeat: %v", err)
			}
			rows, err := active.Query(ctx, QueryRequest{SQL: "SELECT COUNT(*) FROM pragma_table_info('learner_startup') WHERE name='note'", Consistency: "linearizable"})
			if err != nil || len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 || (rows.Rows[0][0] != int64(1) && rows.Rows[0][0] != float64(1)) {
				t.Fatalf("promoted/reopened schema readback: %+v %v", rows, err)
			}
		}
	}, restart, true)
}

func assertLearnerStartupRejectsChangedOperation(t *testing.T, ctx context.Context, learner *Host, plan []Migration) {
	t.Helper()
	var changed atomic.Bool
	probe, cancel := context.WithCancel(context.WithValue(ctx, learnerStartupMutationKey{}, &changed))
	defer cancel()
	result := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		result <- learner.Migrate(probe, plan)
	}()
	defer func() { cancel(); <-done }()
	select {
	case err := <-result:
		t.Fatalf("negative probe did not enter exact startup wait: %v", err)
	case <-time.After(40 * time.Millisecond):
	}
	changed.Store(true)
	// The changed operation and re-bound handoff are still a well-formed live
	// status. Reject specifically its mismatch with this Pod's frozen origin,
	// not merely a malformed status decoder error.
	live, err := learner.live(probe)
	if err != nil {
		t.Fatalf("changed-operation status must remain independently readable: %v", err)
	}
	if repair, ok := live.Repair(); !ok || repair.Plan.OperationID == "" {
		t.Fatal("negative probe did not expose a valid repair")
	}
	select {
	case err := <-result:
		if err == nil || !errors.Is(err, ErrSQLNotSubmitted) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("changed operation was not immediately refused: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("changed operation remained in the pre-promotion wait")
	}
}

func TestManagedMigrateCloseCancelsActualLearnerStartup(t *testing.T) {
	runReplaceVoterWithStartup(t, nil, func(ctx context.Context, learner *Host, _ Config) func(*Host) {
		result := make(chan error, 1)
		plan := []Migration{{Version: 1, Name: "close-before-promotion", Statements: []types.SQLStatement{{SQL: "CREATE TABLE not_submitted(id INTEGER)"}}}}
		go func() { result <- learner.Migrate(ctx, plan) }()
		select {
		case err := <-result:
			t.Fatalf("learner startup returned before Close: %v", err)
		case <-time.After(40 * time.Millisecond):
		}
		if err := learner.Close(); err != nil {
			t.Fatalf("close waiting learner: %v", err)
		}
		select {
		case err := <-result:
			if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrSQLNotSubmitted) {
				t.Fatalf("Close must cancel, not admit or retry, startup: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("Close left startup migration running")
		}
		return nil
	}, false, true)
}
