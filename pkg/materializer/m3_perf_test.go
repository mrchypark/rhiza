package materializer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func writerWitnessForTest(t *testing.T, m *Materializer) *rollbackWitnessConn {
	t.Helper()
	conn, err := m.writer.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var w *rollbackWitnessConn
	if err := conn.Raw(func(raw any) error {
		w = raw.(*rollbackWitnessConn)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return w
}

func TestM3PersistentAuthorizerAndStmtCache(t *testing.T) {
	ctx := context.Background()
	m, err := Open(filepath.Join(t.TempDir(), "auth-cache.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	ddl, err := types.EncodeSQLBatch([]types.SQLCommand{{
		RequestID: "ddl-1",
		SQL:       "CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT)",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1, ddl); err != nil {
		t.Fatal(err)
	}

	w := writerWitnessForTest(t, m)
	if got := w.setAuthorizerCount.Load(); got != 1 {
		t.Fatalf("setAuthorizerCount = %d, want 1 (installed once at open)", got)
	}
	refreshesAfterDDL := w.authRefreshCount.Load()
	if refreshesAfterDDL != 1 {
		t.Fatalf("authRefreshCount after initial DDL = %d, want 1", refreshesAfterDDL)
	}

	// Apply 10 consecutive DML batches; authorizer must not be reinstalled and
	// unsupported table list must not refresh when schema_version is unchanged.
	for i := 0; i < 10; i++ {
		slot := uint64(i + 2)
		val, err := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: fmt.Sprintf("ins-%d", i),
			SQL:       "INSERT INTO items(id, v) VALUES (?, ?)",
			Args:      []any{int64(i + 1), "ok"},
		}})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, slot, val); err != nil {
			t.Fatalf("Apply slot %d: %v", slot, err)
		}
	}

	if got := w.setAuthorizerCount.Load(); got != 1 {
		t.Fatalf("setAuthorizerCount after DML batches = %d, want 1", got)
	}
	if got := w.authRefreshCount.Load(); got > refreshesAfterDDL+1 {
		t.Fatalf("authRefreshCount grew across unchanged DML batches: got=%d before=%d", got, refreshesAfterDDL)
	}
	if got := w.stmtCacheHits.Load(); got == 0 {
		t.Fatalf("expected writer driver statement cache hits > 0, got 0")
	}

	// External DDL on m.db bumps PRAGMA schema_version; next Apply must detect
	// the schema change, refresh unsupported virtual tables, and deny writes to it.
	if _, err := m.db.ExecContext(ctx, "CREATE VIRTUAL TABLE docs USING fts5(body)"); err != nil {
		t.Fatal(err)
	}
	beforeRefresh := w.authRefreshCount.Load()
	bad, err := types.EncodeSQLBatch([]types.SQLCommand{{
		RequestID: "vtable-write",
		SQL:       "INSERT INTO docs(body) VALUES ('forbidden')",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 12, bad); err != nil {
		t.Fatal(err)
	}
	if w.authRefreshCount.Load() <= beforeRefresh {
		t.Fatalf("authRefreshCount did not refresh after external schema change")
	}
	receipt, found, err := m.MutationReceipt(ctx, types.MutationSQL, "vtable-write")
	if err != nil || !found || receipt.Status != types.MutationRejected {
		t.Fatalf("virtual table write was not rejected after schema refresh: receipt=%+v found=%v err=%v", receipt, found, err)
	}
}

func TestM3BatchMetaAndPruneSkip(t *testing.T) {
	ctx := context.Background()
	const window = 1024
	m, err := Open(filepath.Join(t.TempDir(), "batch-meta.db"), 1, window)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	// Empty DB: oldestReceiptSlot == 0; ReadBarrier batch past window skips prune.
	var barriers []quepaxa.DecidedValue
	for slot := uint64(1); slot <= 1030; slot++ {
		barriers = append(barriers, quepaxa.DecidedValue{
			Slot:  quepaxa.Slot(slot),
			Value: types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{byte(slot)}),
		})
	}
	if err := m.ApplyBatch(ctx, barriers); err != nil {
		t.Fatal(err)
	}
	if m.Tip() != 1030 || m.StateTip() != 0 || m.oldestReceiptSlot != 0 {
		t.Fatalf("after barriers: tip=%d stateTip=%d oldest=%d", m.Tip(), m.StateTip(), m.oldestReceiptSlot)
	}

	// Mixed batch: slot 1031 mutates state, slot 1032 is ReadBarrier.
	// state_slot must equal 1031 while applied_slot equals 1032.
	ddl, err := types.EncodeSQLBatch([]types.SQLCommand{{
		RequestID: "create-t",
		SQL:       "CREATE TABLE t (id INTEGER PRIMARY KEY)",
	}})
	if err != nil {
		t.Fatal(err)
	}
	mixed := []quepaxa.DecidedValue{
		{Slot: 1031, Value: ddl},
		{Slot: 1032, Value: types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{})},
	}
	if err := m.ApplyBatch(ctx, mixed); err != nil {
		t.Fatal(err)
	}
	if m.Tip() != 1032 || m.StateTip() != 1031 || m.oldestReceiptSlot != 1031 {
		t.Fatalf("after mixed batch: tip=%d stateTip=%d oldest=%d", m.Tip(), m.StateTip(), m.oldestReceiptSlot)
	}
	var appliedMeta, stateMeta string
	if err := m.writer.QueryRow(`SELECT value FROM _rhiza_meta WHERE key='applied_slot'`).Scan(&appliedMeta); err != nil || appliedMeta != "1032" {
		t.Fatalf("applied_slot=%q err=%v", appliedMeta, err)
	}
	if err := m.writer.QueryRow(`SELECT value FROM _rhiza_meta WHERE key='state_slot'`).Scan(&stateMeta); err != nil || stateMeta != "1031" {
		t.Fatalf("state_slot=%q err=%v", stateMeta, err)
	}

	// Advance past expiry of slot 1031 (1031 + 1024 = 2055 -> tip 2055 expires 1031).
	var expire []quepaxa.DecidedValue
	for slot := uint64(1033); slot <= 2055; slot++ {
		expire = append(expire, quepaxa.DecidedValue{
			Slot:  quepaxa.Slot(slot),
			Value: types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{byte(slot)}),
		})
	}
	if err := m.ApplyBatch(ctx, expire); err != nil {
		t.Fatal(err)
	}
	if m.oldestReceiptSlot != 0 {
		t.Fatalf("expected oldestReceiptSlot=0 after all receipts pruned, got %d", m.oldestReceiptSlot)
	}
	if _, found, err := m.MutationReceipt(ctx, types.MutationSQL, "create-t"); err != nil || found {
		t.Fatalf("expired receipt still present: found=%v err=%v", found, err)
	}
}

func TestM3OmittedSavepointSingleCommand(t *testing.T) {
	ctx := context.Background()
	m, err := Open(filepath.Join(t.TempDir(), "savepoint.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	// DDL uses SAVEPOINT (1).
	ddl, err := types.EncodeSQLBatch([]types.SQLCommand{{
		RequestID: "ddl",
		SQL:       "CREATE TABLE items (id INTEGER PRIMARY KEY, note TEXT)",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1, ddl); err != nil {
		t.Fatal(err)
	}
	w := writerWitnessForTest(t, m)
	if got := w.savepointCount.Load(); got != 1 {
		t.Fatalf("DDL savepointCount = %d, want 1", got)
	}

	// Eligible single-command DML omits SAVEPOINT (count stays 1).
	for i, cmd := range []types.SQLCommand{
		{RequestID: "ins-1", SQL: "INSERT INTO items(id, note) VALUES (?, ?)", Args: []any{int64(1), "a"}},
		{RequestID: "upd-1", SQL: "UPDATE items SET note = ? WHERE id = ?", Args: []any{"b", int64(1)}},
		{RequestID: "del-1", SQL: "DELETE FROM items WHERE id = ?", Args: []any{int64(99)}},
	} {
		val, err := types.EncodeSQLBatch([]types.SQLCommand{cmd})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, uint64(i+2), val); err != nil {
			t.Fatal(err)
		}
	}
	if got := w.savepointCount.Load(); got != 1 {
		t.Fatalf("eligible single-command DML used SAVEPOINT: count=%d, want 1", got)
	}

	// Failure paths with savepoint omitted must roll back completely and record MutationRejected:
	// 1. UNIQUE constraint failure.
	// 2. Partial multi-row INSERT OR FAIL (first row would commit if tx not rolled back!).
	// 3. Max rowid (errSQLRowIDExhausted).
	for i, cmd := range []types.SQLCommand{
		{RequestID: "dup-pk", SQL: "INSERT INTO items(id, note) VALUES (1, 'dup')"},
		{RequestID: "or-fail", SQL: "INSERT OR FAIL INTO items(id, note) VALUES (10, 'partial'), (10, 'conflict')"},
		{RequestID: "max-rowid", SQL: "INSERT INTO items(id, note) VALUES (9223372036854775807, 'max')"},
	} {
		val, err := types.EncodeSQLBatch([]types.SQLCommand{cmd})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, uint64(i+5), val); err != nil {
			t.Fatalf("%s Apply failed: %v", cmd.RequestID, err)
		}
		r, found, err := m.MutationReceipt(ctx, types.MutationSQL, cmd.RequestID)
		if err != nil || !found || r.Status != types.MutationRejected {
			t.Fatalf("%s receipt=%+v found=%v err=%v", cmd.RequestID, r, found, err)
		}
	}
	if got := w.savepointCount.Load(); got != 1 {
		t.Fatalf("single-command DML failure used SAVEPOINT: count=%d, want 1", got)
	}

	rows, err := m.QueryResult(ctx, "SELECT id, note FROM items ORDER BY id", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows.Rows) != 1 || rows.Rows[0][0] != int64(1) || rows.Rows[0][1] != "b" {
		t.Fatalf("partial failure leaked rows: %+v", rows.Rows)
	}

	// Ineligible commands (WantRows, ExpectedRowsAffected, multi-command) still use SAVEPOINT.
	expected := int64(1)
	for i, batch := range [][]types.SQLCommand{
		{{RequestID: "want-rows", SQL: "INSERT INTO items(id, note) VALUES (2, 'c') RETURNING id", WantRows: true}},
		{{RequestID: "precond", Statements: []types.SQLStatement{{SQL: "UPDATE items SET note='d' WHERE id=2", ExpectedRowsAffected: &expected}}}},
		{{RequestID: "multi-a", SQL: "INSERT INTO items(id, note) VALUES (3, 'e')"}, {RequestID: "multi-b", SQL: "INSERT INTO items(id, note) VALUES (4, 'f')"}},
	} {
		val, err := types.EncodeSQLBatch(batch)
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, uint64(i+8), val); err != nil {
			t.Fatal(err)
		}
	}
	if got := w.savepointCount.Load(); got != 4 {
		t.Fatalf("ineligible batches savepointCount = %d, want 4", got)
	}
}

func TestM3WantRowsCacheAndAppliedSQLReceipt(t *testing.T) {
	ctx := context.Background()
	m, err := Open(filepath.Join(t.TempDir(), "want-rows-cache.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	ddl, _ := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: "ddl", SQL: "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"}})
	if err := m.Apply(ctx, 1, ddl); err != nil {
		t.Fatal(err)
	}

	cmdRows := types.SQLCommand{RequestID: "ret-1", SQL: "INSERT INTO t VALUES (1, 'hello') RETURNING id, v", WantRows: true}
	cmdEmpty := types.SQLCommand{RequestID: "ret-empty", SQL: "UPDATE t SET v='none' WHERE id=999 RETURNING id", WantRows: true}
	cmdRejected := types.SQLCommand{RequestID: "ret-err", SQL: "INSERT INTO t VALUES (1, 'dup') RETURNING id", WantRows: true}
	for i, cmd := range []types.SQLCommand{cmdRows, cmdEmpty, cmdRejected} {
		val, err := types.EncodeSQLBatch([]types.SQLCommand{cmd})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, uint64(i+2), val); err != nil {
			t.Fatal(err)
		}
	}

	// Occupy the single reader connection so any SQLite fallback would block and fail.
	readerConn, err := m.readers[0].Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer readerConn.Close()

	for i, cmd := range []types.SQLCommand{cmdRows, cmdEmpty, cmdRejected} {
		fp, err := types.SQLFingerprint(cmd)
		if err != nil {
			t.Fatal(err)
		}
		lookCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		r1, res1, found1, match1, err1 := m.SQLRequestResultFingerprint(lookCtx, cmd.RequestID, fp, true)
		cancel()
		if err1 != nil || !found1 || !match1 {
			t.Fatalf("%s SQLRequestResultFingerprint cache miss/err: found=%v match=%v err=%v", cmd.RequestID, found1, match1, err1)
		}
		r2, res2, found2, match2, err2 := m.AppliedSQLReceipt(cmd.RequestID, uint64(i+2), fp, true)
		if err2 != nil || !found2 || !match2 || r1 != r2 || !reflect.DeepEqual(res1, res2) {
			t.Fatalf("%s AppliedSQLReceipt mismatch: r1=%+v r2=%+v err=%v", cmd.RequestID, r1, r2, err2)
		}
	}
}

func TestM3ClosedMaterializerRejectsCachedReceipts(t *testing.T) {
	ctx := context.Background()
	m, err := Open(filepath.Join(t.TempDir(), "closed-cache.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	cmdPlain := types.SQLCommand{RequestID: "plain", SQL: "CREATE TABLE t(id INTEGER PRIMARY KEY)"}
	cmdRows := types.SQLCommand{RequestID: "rows", SQL: "INSERT INTO t VALUES (1) RETURNING id", WantRows: true}
	for i, cmd := range []types.SQLCommand{cmdPlain, cmdRows} {
		val, err := types.EncodeSQLBatch([]types.SQLCommand{cmd})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, uint64(i+1), val); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	for i, cmd := range []types.SQLCommand{cmdPlain, cmdRows} {
		fp, err := types.SQLFingerprint(cmd)
		if err != nil {
			t.Fatal(err)
		}
		for _, wantRows := range []bool{false, true} {
			if _, _, found, _, err := m.SQLRequestResultFingerprint(ctx, cmd.RequestID, fp, wantRows); !errors.Is(err, sql.ErrConnDone) || found {
				t.Fatalf("%s SQLRequestResultFingerprint(wantRows=%v) after Close: found=%v err=%v, want sql.ErrConnDone", cmd.RequestID, wantRows, found, err)
			}
			if _, _, found, _, err := m.AppliedSQLReceipt(cmd.RequestID, uint64(i+1), fp, wantRows); !errors.Is(err, sql.ErrConnDone) || found {
				t.Fatalf("%s AppliedSQLReceipt(wantRows=%v) after Close: found=%v err=%v, want sql.ErrConnDone", cmd.RequestID, wantRows, found, err)
			}
		}
	}
}

func TestM3MidSlotPruneWithOmittedSavepointRollback(t *testing.T) {
	ctx := context.Background()
	const window = 1024

	t.Run("expired-duplicate-failing-dml", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "expired-dup.db")
		m, err := OpenManagedSQLKV(path, 1, window)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()

		for slot, cmd := range []types.SQLCommand{
			{RequestID: "ddl", SQL: "CREATE TABLE t(id INTEGER PRIMARY KEY)"},
			{RequestID: "reuse-id", SQL: "INSERT INTO t(id) VALUES (1)"},
		} {
			val, err := types.EncodeSQLBatch([]types.SQLCommand{cmd})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(ctx, uint64(slot+1), val); err != nil {
				t.Fatal(err)
			}
		}
		var barriers []quepaxa.DecidedValue
		for slot := uint64(3); slot <= window+1; slot++ {
			barriers = append(barriers, quepaxa.DecidedValue{
				Slot:  quepaxa.Slot(slot),
				Value: types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{byte(slot)}),
			})
		}
		if err := m.ApplyBatch(ctx, barriers); err != nil {
			t.Fatal(err)
		}

		// Slot window+2 (1026) reuses expired "reuse-id" with a failing single-command DML
		// that qualifies for canOmitSavepoint. Mid-slot prune must survive statement rollback.
		failCmd := types.SQLCommand{RequestID: "reuse-id", SQL: "INSERT INTO t(id) VALUES (1)"}
		failVal, err := types.EncodeSQLBatch([]types.SQLCommand{failCmd})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, window+2, failVal); err != nil {
			t.Fatalf("Apply with expired duplicate and failing DML: %v", err)
		}
		r, found, err := m.MutationReceipt(ctx, types.MutationSQL, "reuse-id")
		if err != nil || !found || r.Slot != window+2 || r.Status != types.MutationRejected {
			t.Fatalf("receipt=%+v found=%v err=%v", r, found, err)
		}
		var count int
		if err := m.writer.QueryRow(`SELECT COUNT(*) FROM _rhiza_idempotency`).Scan(&count); err != nil || count != 1 {
			t.Fatalf("idempotency row count=%d err=%v, want 1", count, err)
		}
		if m.oldestReceiptSlot != window+2 || m.sqlReceiptRetention.receipts != 1 {
			t.Fatalf("oldest=%d receipts=%d", m.oldestReceiptSlot, m.sqlReceiptRetention.receipts)
		}
		if _, err := m.InspectManagedApplicationState(ctx); err != nil {
			t.Fatalf("InspectManagedApplicationState: %v", err)
		}
	})

	t.Run("admits0-mid-slot-prune-failing-dml", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "admits0-prune.db")
		m, err := OpenManagedSQLKV(path, 1, window)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()

		for slot, cmd := range []types.SQLCommand{
			{RequestID: "ddl", SQL: "CREATE TABLE t(id INTEGER PRIMARY KEY)"},
			{RequestID: "seed", SQL: "INSERT INTO t(id) VALUES (1)"},
		} {
			val, err := types.EncodeSQLBatch([]types.SQLCommand{cmd})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(ctx, uint64(slot+1), val); err != nil {
				t.Fatal(err)
			}
		}
		var barriers []quepaxa.DecidedValue
		for slot := uint64(3); slot <= window+1; slot++ {
			barriers = append(barriers, quepaxa.DecidedValue{
				Slot:  quepaxa.Slot(slot),
				Value: types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{byte(slot)}),
			})
		}
		if err := m.ApplyBatch(ctx, barriers); err != nil {
			t.Fatal(err)
		}

		// Force !admits(0) while expired receipts (slots 1 and 2) are still present.
		limit := uint64(types.MaxSQLCommandsPerDecidedValue) * m.idempotencyWindow
		m.mu.Lock()
		m.sqlReceiptRetention.receipts = limit
		m.mu.Unlock()

		failCmd := types.SQLCommand{RequestID: "new-fail", SQL: "INSERT INTO t(id) VALUES (1)"}
		failVal, err := types.EncodeSQLBatch([]types.SQLCommand{failCmd})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, window+2, failVal); err != nil {
			t.Fatalf("Apply with !admits(0) mid-slot prune and failing DML: %v", err)
		}
		r, found, err := m.MutationReceipt(ctx, types.MutationSQL, "new-fail")
		if err != nil || !found || r.Slot != window+2 || r.Status != types.MutationRejected {
			t.Fatalf("receipt=%+v found=%v err=%v", r, found, err)
		}
		var count int
		if err := m.writer.QueryRow(`SELECT COUNT(*) FROM _rhiza_idempotency`).Scan(&count); err != nil || count != 1 {
			t.Fatalf("idempotency row count=%d err=%v, want 1 (mid-slot prune was lost)", count, err)
		}
		if m.oldestReceiptSlot != window+2 || m.sqlReceiptRetention.receipts != limit-1 {
			t.Fatalf("oldest=%d receipts=%d want=%d", m.oldestReceiptSlot, m.sqlReceiptRetention.receipts, limit-1)
		}
	})
}

func TestM3ReceiptReadsDoNotBlockOnApplyLock(t *testing.T) {
	ctx := context.Background()

	t.Run("unmanaged", func(t *testing.T) {
		m, err := Open(filepath.Join(t.TempDir(), "lock-split.db"), 1)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()

		sqlCmd := types.SQLCommand{RequestID: "s1", SQL: "SELECT 42 AS answer", WantRows: true}
		sqlVal, _ := types.EncodeSQLBatch([]types.SQLCommand{sqlCmd})
		if err := m.Apply(ctx, 1, sqlVal); err != nil {
			t.Fatal(err)
		}
		kvCmd := types.KVCommand{RequestID: "k1", Operation: "put", Key: "a", Value: []byte("b")}
		kvVal, _ := types.EncodeKVCommand(kvCmd)
		if err := m.Apply(ctx, 2, kvVal); err != nil {
			t.Fatal(err)
		}
		sqlFP, _ := types.SQLFingerprint(sqlCmd)

		// Hold m.mu exclusively (simulating ApplyBatch in SQLite execution phase).
		m.mu.Lock()
		defer m.mu.Unlock()

		done := make(chan error, 1)
		go func() {
			if m.Tip() != 2 || m.StateTip() != 2 {
				done <- fmt.Errorf("unexpected tip=%d stateTip=%d", m.Tip(), m.StateTip())
				return
			}
			if _, res, found, matches, err := m.SQLRequestResultFingerprint(ctx, sqlCmd.RequestID, sqlFP, true); err != nil || !found || !matches || len(res.Statements) != 1 {
				done <- fmt.Errorf("SQLRequestResultFingerprint: found=%v matches=%v err=%v", found, matches, err)
				return
			}
			if _, res, found, matches, err := m.AppliedSQLReceipt(sqlCmd.RequestID, 1, sqlFP, true); err != nil || !found || !matches || len(res.Statements) != 1 {
				done <- fmt.Errorf("AppliedSQLReceipt: found=%v matches=%v err=%v", found, matches, err)
				return
			}
			if r, found, matches, err := m.KVRequestStatus(ctx, kvCmd); err != nil || !found || !matches || r.Slot != 2 {
				done <- fmt.Errorf("KVRequestStatus: r=%+v found=%v matches=%v err=%v", r, found, matches, err)
				return
			}
			done <- nil
		}()

		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("receipt/tip reads blocked on m.mu")
		}
	})

	t.Run("managed-graph", func(t *testing.T) {
		m, err := OpenManagedSQLKVGraphWithAppendOnlyOriginals(filepath.Join(t.TempDir(), "graph-lock-split.db"), 1, 1024)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()

		gCmd := types.GraphCommand{RequestID: "g1", Cypher: "CREATE (:Item {id: 'x'})"}
		gVal, _ := types.EncodeManagedGraphExecution(gCmd)
		if err := m.Apply(ctx, 1, gVal); err != nil {
			t.Fatal(err)
		}
		gFP, _ := types.ManagedGraphIntentFingerprint(gCmd)

		m.mu.Lock()
		defer m.mu.Unlock()

		done := make(chan error, 1)
		go func() {
			r, found, matches, err := m.GraphRequestStatusFingerprint(ctx, gCmd.RequestID, gFP)
			if err != nil || !found || !matches || r.Slot != 1 {
				done <- fmt.Errorf("GraphRequestStatusFingerprint: r=%+v found=%v matches=%v err=%v", r, found, matches, err)
				return
			}
			done <- nil
		}()

		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("GraphRequestStatusFingerprint blocked on m.mu")
		}
	})
}

func BenchmarkWriterAuthorizerBeginUserSQL(b *testing.B) {
	for _, count := range []int{1, 64, 256} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			db, err := openSQLite(b.TempDir()+"/schema.db", true)
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()
			for i := range count {
				if _, err := db.Exec(fmt.Sprintf("CREATE TABLE table_%d (id INTEGER)", i)); err != nil {
					b.Fatal(err)
				}
			}
			conn, err := db.Conn(b.Context())
			if err != nil {
				b.Fatal(err)
			}
			defer conn.Close()
			tx, err := conn.BeginTx(b.Context(), nil)
			if err != nil {
				b.Fatal(err)
			}
			defer tx.Rollback()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				restore, err := beginUserSQL(conn, "INSERT INTO table_0(id) VALUES (1)")
				if err != nil {
					b.Fatal(err)
				}
				if err := restore(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
