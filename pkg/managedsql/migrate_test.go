package managedsql

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/node"
)

func TestMigrationAdmissionWaitsOnlyForRecordedHistory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	calls := 0
	err := waitMigrationAdmission(ctx, func(context.Context) error {
		calls++
		if calls == 1 {
			return node.ErrManagedAdmissionHistoryPending
		}
		return nil
	})
	if err != nil || calls != 2 {
		t.Fatalf("history wait did not recheck admission: calls=%d err=%v", calls, err)
	}
	calls = 0
	err = waitMigrationAdmission(ctx, func(context.Context) error {
		calls++
		if calls == 1 {
			return node.ErrManagedAdmissionSnapshotChanged
		}
		return nil
	})
	if err != nil || calls != 2 {
		t.Fatalf("snapshot change did not recheck admission: calls=%d err=%v", calls, err)
	}
	for _, terminal := range []error{network.ErrCommitUnknown, ErrSQLRecoveryRequired, network.ErrNotReady, errors.New("authority changed"), errors.New("history changed during application inspection")} {
		calls = 0
		err := waitMigrationAdmission(ctx, func(context.Context) error { calls++; return terminal })
		if !errors.Is(err, terminal) || calls != 1 {
			t.Fatalf("retried non-history outcome %v: calls=%d err=%v", terminal, calls, err)
		}
	}
}

func TestMigrationAdmissionPendingWaitHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	err := waitMigrationAdmission(ctx, func(context.Context) error {
		calls++
		cancel()
		return node.ErrManagedAdmissionHistoryPending
	})
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("canceled history wait: calls=%d err=%v", calls, err)
	}
}

func TestManagedMigrationChecksOrdinaryChargeBeforePreparation(t *testing.T) {
	plan := []Migration{{Version: 1, Name: "oversized", Statements: []types.SQLStatement{{SQL: strings.Repeat("x", 2<<20)}}}}
	want := network.ValidateMigrationInput(plan[0].Version, plan[0].Name, plan[0].Statements)
	if want == nil {
		t.Fatal("ordinary admission accepted oversized migration fixture")
	}
	// A zero Host cannot admit or execute. Oversize must fail at the identical
	// bounded input-accounting gate before checksumming/encoding or Host access.
	err := (&Host{}).Migrate(context.Background(), plan)
	if err == nil || err.Error() != want.Error() {
		t.Fatalf("preparation preceded admission charge: got=%v want=%v", err, want)
	}
}

func TestMigrationRequestIDMatchesExecutionSelector(t *testing.T) {
	migration := Migration{Version: 1, Name: "create", Statements: []types.SQLStatement{{SQL: "CREATE TABLE t(id INTEGER)"}}}
	got, err := MigrationRequestID(migration)
	if err != nil {
		t.Fatal(err)
	}
	digest := types.MigrationChecksum(migration)
	if got != hex.EncodeToString(digest[:]) {
		t.Fatalf("selector mismatch: %q", got)
	}
	changed := migration
	changed.Name = "other"
	other, err := MigrationRequestID(changed)
	if err != nil || other == got {
		t.Fatalf("different definition must have a different selector: %q %v", other, err)
	}
	if _, err := MigrationRequestID(Migration{}); err == nil {
		t.Fatal("invalid definition accepted")
	}
}

func TestManagedMigrateUsesAtomicLedger(t *testing.T) {
	configs, hosts, fixture := concurrentSQLHosts(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	plan := []Migration{{Version: 1, Name: "create", Statements: []types.SQLStatement{{SQL: "CREATE TABLE migration_app(id INTEGER PRIMARY KEY)"}}}}
	if err := hosts[0].Migrate(ctx, []Migration{{Version: 2, Name: "gap", Statements: plan[0].Statements}}); err == nil {
		t.Fatal("version gap accepted")
	}
	started := make(chan error, len(hosts))
	for _, host := range hosts {
		go func() { started <- host.Migrate(ctx, plan) }()
	}
	for range hosts {
		if err := <-started; err != nil {
			t.Fatalf("concurrent startup migration: %v", err)
		}
	}
	if err := hosts[1].Migrate(ctx, plan); err != nil {
		t.Fatalf("repeat: %v", err)
	}
	changed := []Migration{{Version: 1, Name: "changed", Statements: plan[0].Statements}}
	if err := hosts[0].Migrate(ctx, changed); err == nil {
		t.Fatal("changed migration accepted")
	}
	failed := append(append([]Migration{}, plan...), Migration{Version: 2, Name: "failed", Statements: []types.SQLStatement{{SQL: "ALTER TABLE migration_app ADD COLUMN value TEXT"}, {SQL: "INSERT INTO nonexistent VALUES(1)"}}})
	if err := hosts[0].Migrate(ctx, failed); err == nil {
		t.Fatal("failing migration accepted")
	}
	rows, err := hosts[0].Query(ctx, QueryRequest{SQL: "SELECT COUNT(*) FROM pragma_table_info('migration_app') WHERE name='value'", Consistency: "linearizable"})
	if err != nil || len(rows.Rows) != 1 {
		t.Fatalf("rollback query: %+v %v", rows, err)
	}
	if got := rows.Rows[0][0]; got != int64(0) && got != float64(0) {
		t.Fatalf("DDL was not rolled back: %v", got)
	}
	fixed := append(append([]Migration{}, plan...), Migration{Version: 2, Name: "fixed", Statements: []types.SQLStatement{{SQL: "ALTER TABLE migration_app ADD COLUMN value TEXT"}}})
	if err := hosts[0].Migrate(ctx, fixed); err != nil {
		t.Fatalf("failed ledger was retained: %v", err)
	}
	forged := ExecuteRequest{RequestID: "forged-migration", Statements: plan[0].Statements, Migration: &types.SQLMigration{Version: 1, Name: "create", Checksum: "0000000000000000000000000000000000000000000000000000000000000000"}}
	if _, err := hosts[0].Execute(ctx, forged); err == nil {
		t.Fatal("forged migration checksum accepted")
	}
	digest := types.MigrationChecksum(plan[0])
	id := hex.EncodeToString(digest[:])
	if _, err := hosts[0].RecoverRequest(ctx, network.RequestStatusRequest{Kind: "sql", RequestID: id}); err != nil {
		t.Fatalf("recover migration original: %v", err)
	}
	if err := hosts[0].Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := fixture.open(ctx, configs[0])
	if err != nil {
		t.Fatalf("reopen migration ledger: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if err := reopened.Migrate(ctx, fixed); err != nil {
		t.Fatalf("restarted migration: %v", err)
	}
}

func TestManagedMigrationUnknownRecoversRetainedOriginal(t *testing.T) {
	plan := []Migration{{Version: 1, Name: "unknown", Statements: []types.SQLStatement{{SQL: "CREATE TABLE unknown_migration(id INTEGER PRIMARY KEY)"}}}}
	digest := types.MigrationChecksum(plan[0])
	id := hex.EncodeToString(digest[:])
	var outage, armed atomic.Bool
	var attempts atomic.Int64
	var target atomic.Pointer[Host]
	entered, release := make(chan string, 8), make(chan struct{})
	var releaseOnce sync.Once
	_, hosts, _ := openInternalRequestHosts(t, &outage, &attempts, func(source *sqlWireControl) {
		source.putReady, source.putRelease = entered, release
		source.putSuffix, source.putEnabled = "archive/head.bin", &armed
		// Do not block an initial-admission/control HEAD. Only hold publication
		// once the migration's own committed receipt proves that Apply happened.
		source.putGate = func(ctx context.Context, _ string) bool {
			host := target.Load()
			if host == nil {
				return false
			}
			status, err := host.node.RequestStatusManaged(ctx, network.RequestStatusRequest{Kind: "sql", RequestID: id})
			return err == nil && status.Receipt != nil && status.Receipt.Status == types.MutationCommitted
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	for _, host := range hosts {
		awaitPublicInternalReady(t, ctx, host)
	}
	// Ready proves local startup, not initial request admission. Finish the
	// public admission/read barrier before injecting a post-Apply outage.
	for _, host := range hosts {
		if _, err := host.Query(ctx, QueryRequest{SQL: "SELECT 1", Consistency: "linearizable"}); err != nil {
			t.Fatalf("initial request admission: %v", err)
		}
	}
	target.Store(hosts[0])
	operationCtx, stopOperation := context.WithCancel(ctx)
	done := make(chan error, 1)
	var caller sync.WaitGroup
	t.Cleanup(func() { armed.Store(false); releaseOnce.Do(func() { close(release) }); stopOperation(); caller.Wait() })
	armed.Store(true)
	caller.Add(1)
	go func() { defer caller.Done(); done <- hosts[0].Migrate(operationCtx, plan) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("migration returned before archive gate: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		status, err := hosts[0].node.RequestStatusManaged(ctx, network.RequestStatusRequest{Kind: "sql", RequestID: id})
		if err == nil && status.Receipt != nil && status.Receipt.Status == types.MutationCommitted {
			break
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("migration was not applied", ctx.Err())
		}
	}
	stopOperation()
	select {
	case err := <-done:
		if !errors.Is(err, network.ErrCommitUnknown) {
			t.Fatalf("actual canceled migration outcome=%v", err)
		}
	case <-ctx.Done():
		t.Fatal("migration did not return cancellation", ctx.Err())
	}
	armed.Store(false)
	releaseOnce.Do(func() { close(release) })
	result, err := hosts[0].RecoverRequest(ctx, network.RequestStatusRequest{Kind: "sql", RequestID: id})
	if err != nil || result.SQL == nil || result.SQL.Status != types.MutationCommitted {
		t.Fatalf("recover actual unknown migration: %+v %v", result, err)
	}
	original, found, err := hosts[0].node.RetainedRequest(ctx, "sql", id)
	if err != nil || !found || original.SQL == nil || original.SQL.Migration == nil || original.SQL.Migration.Checksum != id {
		t.Fatalf("retained migration metadata missing: found=%t err=%v", found, err)
	}
	if err := hosts[0].Migrate(ctx, plan); err != nil {
		t.Fatalf("same migration retry: %v", err)
	}
}
