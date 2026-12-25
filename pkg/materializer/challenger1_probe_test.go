package materializer

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/ncruces/go-sqlite3"
)

func TestChallenger1SingleCommandSavepointOmissionBoundaries(t *testing.T) {
	ctx := context.Background()

	t.Run("fk-violation-and-trigger-abort-omit-savepoint-and-roll-back-cleanly", func(t *testing.T) {
		m, err := Open(filepath.Join(t.TempDir(), "fk-trig.db"), 1)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()

		// Setup schema, FK parent/child, and an AFTER INSERT trigger that writes
		// to audit before failing with RAISE(ABORT, ...).
		setup := []string{
			"CREATE TABLE parents (id INTEGER PRIMARY KEY)",
			"CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES parents(id))",
			"CREATE TABLE audit (msg TEXT)",
			"CREATE TABLE items (id INTEGER PRIMARY KEY, v INTEGER)",
			"CREATE TRIGGER tr_audit_fail AFTER INSERT ON items WHEN new.v < 0 BEGIN INSERT INTO audit(msg) VALUES ('side-effect'); SELECT RAISE(ABORT, 'negative v'); END",
			"INSERT INTO parents VALUES (1)",
		}
		for i, q := range setup {
			val, err := types.EncodeSQLBatch([]types.SQLCommand{{
				RequestID: "setup-" + string(rune('a'+i)),
				SQL:       q,
			}})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(ctx, uint64(i+1), val); err != nil {
				t.Fatalf("setup %d (%s): %v", i, q, err)
			}
		}

		w := writerWitnessForTest(t, m)
		savepointsBefore := w.savepointCount.Load()

		// 1. FK violation with RequestID != "" (must omit SAVEPOINT, roll back, record MutationRejected).
		fkCmd, err := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: "fk-fail",
			SQL:       "INSERT INTO children(id, parent_id) VALUES (1, 999)",
		}})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, uint64(len(setup)+1), fkCmd); err != nil {
			t.Fatalf("FK Apply: %v", err)
		}
		if got := w.savepointCount.Load(); got != savepointsBefore {
			t.Fatalf("FK violation used SAVEPOINT: before=%d after=%d", savepointsBefore, got)
		}
		r, found, err := m.MutationReceipt(ctx, types.MutationSQL, "fk-fail")
		if err != nil || !found || r.Status != types.MutationRejected || r.ErrorCode != types.MutationErrorCodeExecutionFailed {
			t.Fatalf("fk-fail receipt=%+v found=%v err=%v", r, found, err)
		}

		// 2. Trigger side-effect + RAISE(ABORT) with RequestID != "" (must omit SAVEPOINT,
		// roll back BOTH the trigger's audit row and the items row, and record MutationRejected).
		trigCmd, err := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: "trig-fail",
			SQL:       "INSERT INTO items(id, v) VALUES (10, -5)",
		}})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, uint64(len(setup)+2), trigCmd); err != nil {
			t.Fatalf("Trigger Apply: %v", err)
		}
		if got := w.savepointCount.Load(); got != savepointsBefore {
			t.Fatalf("Trigger failure used SAVEPOINT: before=%d after=%d", savepointsBefore, got)
		}
		r, found, err = m.MutationReceipt(ctx, types.MutationSQL, "trig-fail")
		if err != nil || !found || r.Status != types.MutationRejected {
			t.Fatalf("trig-fail receipt=%+v found=%v err=%v", r, found, err)
		}

		// 3. Multi-row INSERT OR FAIL inside trigger/FK must not leak partial rows.
		failCmd, err := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: "fk-or-fail",
			SQL:       "INSERT OR FAIL INTO children(id, parent_id) VALUES (2, 1), (3, 999)",
		}})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, uint64(len(setup)+3), failCmd); err != nil {
			t.Fatalf("FK OR FAIL Apply: %v", err)
		}
		r, found, err = m.MutationReceipt(ctx, types.MutationSQL, "fk-or-fail")
		if err != nil || !found || r.Status != types.MutationRejected {
			t.Fatalf("fk-or-fail receipt=%+v found=%v err=%v", r, found, err)
		}

		// Verify zero leaked rows in children, items, and audit.
		for _, table := range []string{"children", "items", "audit"} {
			res, err := m.QueryResult(ctx, "SELECT COUNT(*) FROM "+table, nil)
			if err != nil {
				t.Fatal(err)
			}
			if res.Rows[0][0] != int64(0) {
				t.Fatalf("table %s leaked partial state: count=%v", table, res.Rows[0][0])
			}
		}

		// 4. Subsequent normal DML continues working cleanly on the same connection.
		okCmd, err := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: "ok-after-rejects",
			SQL:       "INSERT INTO children(id, parent_id) VALUES (100, 1)",
		}})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, uint64(len(setup)+4), okCmd); err != nil {
			t.Fatalf("ok-after-rejects Apply: %v", err)
		}
		res, err := m.QueryResult(ctx, "SELECT id FROM children", nil)
		if err != nil || len(res.Rows) != 1 || res.Rows[0][0] != int64(100) {
			t.Fatalf("unexpected children after recovery: %+v err=%v", res.Rows, err)
		}
	})

	t.Run("on-conflict-rollback-single-command-does-not-poison", func(t *testing.T) {
		m, err := Open(filepath.Join(t.TempDir(), "conflict-rollback.db"), 1)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()

		ddl, _ := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: "ddl",
			SQL:       "CREATE TABLE uniq (id INTEGER PRIMARY KEY, code TEXT UNIQUE ON CONFLICT ROLLBACK)",
		}})
		if err := m.Apply(ctx, 1, ddl); err != nil {
			t.Fatal(err)
		}
		seed, _ := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: "seed",
			SQL:       "INSERT INTO uniq(id, code) VALUES (1, 'dup')",
		}})
		if err := m.Apply(ctx, 2, seed); err != nil {
			t.Fatal(err)
		}

		w := writerWitnessForTest(t, m)
		savepointsBefore := w.savepointCount.Load()

		// Single-command INSERT hitting ON CONFLICT ROLLBACK (GetAutocommit becomes true).
		// Must not poison materializer with ErrGraphCommitUnknown and must retire conn cleanly.
		conflictVal, _ := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: "conflict-rb",
			SQL:       "INSERT INTO uniq(id, code) VALUES (2, 'dup')",
		}})
		err = m.Apply(ctx, 3, conflictVal)
		if err == nil || !errors.Is(err, sqlite3.CONSTRAINT) || errors.Is(err, ErrGraphCommitUnknown) {
			t.Fatalf("unexpected ON CONFLICT ROLLBACK error: %v", err)
		}
		if got := w.savepointCount.Load(); got != savepointsBefore {
			t.Fatalf("ON CONFLICT ROLLBACK used SAVEPOINT unexpectedly: %d -> %d", savepointsBefore, got)
		}
		if !w.autoRollbackSkipped() {
			t.Fatal("expected rollbackWitnessConn to detect native auto-rollback")
		}
		if err := m.Health(ctx); err != nil {
			t.Fatalf("ON CONFLICT ROLLBACK poisoned materializer health: %v", err)
		}
		if m.Tip() != 2 {
			t.Fatalf("tip=%d, want 2 after auto-rollback", m.Tip())
		}

		// Subsequent valid write on replacement connection at slot 3 succeeds.
		nextVal, _ := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: "after-rb",
			SQL:       "INSERT INTO uniq(id, code) VALUES (2, 'fresh')",
		}})
		if err := m.Apply(ctx, 3, nextVal); err != nil {
			t.Fatalf("Apply after ON CONFLICT ROLLBACK: %v", err)
		}
		res, err := m.QueryResult(ctx, "SELECT code FROM uniq WHERE id = 2", nil)
		if err != nil || len(res.Rows) != 1 || res.Rows[0][0] != "fresh" {
			t.Fatalf("unexpected row after recovery: %+v err=%v", res.Rows, err)
		}
	})

	t.Run("semicolon-multi-statement-uses-savepoint-and-rolls-back-atomically", func(t *testing.T) {
		m, err := Open(filepath.Join(t.TempDir(), "semicolon.db"), 1)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()

		ddl, _ := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: "ddl",
			SQL:       "CREATE TABLE items (id INTEGER PRIMARY KEY)",
		}})
		if err := m.Apply(ctx, 1, ddl); err != nil {
			t.Fatal(err)
		}
		w := writerWitnessForTest(t, m)
		savepointsBefore := w.savepointCount.Load()

		// Multi-statement SQL with semicolon: first INSERT succeeds, second fails.
		// Must NOT omit SAVEPOINT, must roll back the first INSERT, and record MutationRejected.
		semiErrVal, _ := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: "semi-fail",
			SQL:       "INSERT INTO items VALUES (1); INSERT INTO items VALUES (1)",
		}})
		if err := m.Apply(ctx, 2, semiErrVal); err != nil {
			t.Fatalf("semi-fail Apply: %v", err)
		}
		if got := w.savepointCount.Load(); got != savepointsBefore+1 {
			t.Fatalf("semicolon multi-statement skipped SAVEPOINT: before=%d after=%d", savepointsBefore, got)
		}
		r, found, err := m.MutationReceipt(ctx, types.MutationSQL, "semi-fail")
		if err != nil || !found || r.Status != types.MutationRejected {
			t.Fatalf("semi-fail receipt=%+v found=%v err=%v", r, found, err)
		}
		res, err := m.QueryResult(ctx, "SELECT COUNT(*) FROM items", nil)
		if err != nil || res.Rows[0][0] != int64(0) {
			t.Fatalf("semicolon multi-statement leaked row: %+v err=%v", res.Rows, err)
		}

		// Trailing semicolon on single DML also forces SAVEPOINT.
		trailingVal, _ := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: "trailing-semi",
			SQL:       "INSERT INTO items VALUES (5);",
		}})
		if err := m.Apply(ctx, 3, trailingVal); err != nil {
			t.Fatalf("trailing-semi Apply: %v", err)
		}
		if got := w.savepointCount.Load(); got != savepointsBefore+2 {
			t.Fatalf("trailing semicolon skipped SAVEPOINT: before=%d after=%d", savepointsBefore, got)
		}
	})

	t.Run("multi-slot-batch-with-eligible-dml-uses-savepoint", func(t *testing.T) {
		m, err := Open(filepath.Join(t.TempDir(), "multislot.db"), 1)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()

		ddl, _ := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: "ddl",
			SQL:       "CREATE TABLE items (id INTEGER PRIMARY KEY)",
		}})
		if err := m.Apply(ctx, 1, ddl); err != nil {
			t.Fatal(err)
		}
		w := writerWitnessForTest(t, m)
		savepointsBefore := w.savepointCount.Load()

		v2, _ := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: "s2", SQL: "INSERT INTO items VALUES (1)"}})
		v3, _ := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: "s3", SQL: "INSERT INTO items VALUES (1)"}})
		if err := m.ApplyBatch(ctx, []quepaxa.DecidedValue{{Slot: 2, Value: v2}, {Slot: 3, Value: v3}}); err != nil {
			t.Fatalf("ApplyBatch: %v", err)
		}
		// Multi-slot batch uses SAVEPOINT on each slot, reusing the tx-local prepared
		// SAVEPOINT statement (so PrepareContext runs once for the batch: +1).
		if got := w.savepointCount.Load(); got != savepointsBefore+1 {
			t.Fatalf("multi-slot batch savepoint prepare count: before=%d after=%d, want +1", savepointsBefore, got)
		}
		r2, found2, _ := m.MutationReceipt(ctx, types.MutationSQL, "s2")
		r3, found3, _ := m.MutationReceipt(ctx, types.MutationSQL, "s3")
		if !found2 || r2.Status != types.MutationCommitted || !found3 || r3.Status != types.MutationRejected {
			t.Fatalf("unexpected receipts: r2=%+v (%v) r3=%+v (%v)", r2, found2, r3, found3)
		}
	})
}
