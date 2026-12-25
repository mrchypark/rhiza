package materializer

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/ncruces/go-sqlite3"
)

func TestMaterializerObservableSQLiteCounts(t *testing.T) {
	ctx := context.Background()
	const window = 1024
	m, err := Open(filepath.Join(t.TempDir(), "obs.db"), 1, window)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	ddl, err := types.EncodeSQLBatch([]types.SQLCommand{{
		RequestID: "ddl-init",
		SQL:       "CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT)",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1, ddl); err != nil {
		t.Fatal(err)
	}

	// Advance to slot 1023 with ReadBarriers so slot 1025 crosses the 1024-slot window.
	var prep []quepaxa.DecidedValue
	for slot := uint64(2); slot <= 1023; slot++ {
		prep = append(prep, quepaxa.DecidedValue{
			Slot:  quepaxa.Slot(slot),
			Value: types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{byte(slot)}),
		})
	}
	if err := m.ApplyBatch(ctx, prep); err != nil {
		t.Fatal(err)
	}

	w := writerWitnessForTest(t, m)

	var metaUpserts atomic.Int64
	var pruneCountQueries atomic.Int64
	var pruneDeleteQueries atomic.Int64
	var savepointExecs atomic.Int64
	var traceEnabled atomic.Bool

	conn, err := m.writer.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Raw(func(raw any) error {
		return raw.(*rollbackWitnessConn).Conn.Raw().Trace(sqlite3.TRACE_STMT, func(_ sqlite3.TraceEvent, arg1, arg2 any) error {
			if !traceEnabled.Load() {
				return nil
			}
			sqlText, _ := arg2.(string)
			if sqlText == "" {
				if stmt, ok := arg1.(*sqlite3.Stmt); ok {
					sqlText = stmt.SQL()
				}
			}
			switch {
			case strings.Contains(sqlText, "INSERT INTO _rhiza_meta"):
				metaUpserts.Add(1)
			case strings.Contains(sqlText, "COUNT(*) FROM _rhiza_idempotency"):
				pruneCountQueries.Add(1)
			case strings.Contains(sqlText, "DELETE FROM _rhiza_idempotency"):
				pruneDeleteQueries.Add(1)
			case strings.Contains(sqlText, "SAVEPOINT rhiza_command"):
				savepointExecs.Add(1)
			}
			return nil
		})
	}); err != nil {
		conn.Close()
		t.Fatal(err)
	}
	conn.Close()

	// 1. 1-slot batch at slot 1024 (tip == window): _rhiza_meta UPSERT runs 1 time,
	// pruneReceipts skips all SQLite queries (tip <= idempotencyWindow).
	val1024, err := types.EncodeSQLBatch([]types.SQLCommand{{
		RequestID: "b0-1024",
		SQL:       "INSERT INTO items(id, v) VALUES (?, ?)",
		Args:      []any{int64(1024), "v"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	traceEnabled.Store(true)
	if err := m.ApplyBatch(ctx, []quepaxa.DecidedValue{{Slot: 1024, Value: val1024}}); err != nil {
		t.Fatal(err)
	}
	traceEnabled.Store(false)

	if got := metaUpserts.Load(); got != 1 {
		t.Fatalf("slot 1024 ApplyBatch executed _rhiza_meta UPSERT %d times, want 1", got)
	}
	if pruneCountQueries.Load() != 0 || pruneDeleteQueries.Load() != 0 {
		t.Fatalf("within-window ApplyBatch ran pruneReceipts queries: count=%d del=%d", pruneCountQueries.Load(), pruneDeleteQueries.Load())
	}
	if got := w.setAuthorizerCount.Load(); got != 1 {
		t.Fatalf("setAuthorizerCount=%d, want 1", got)
	}

	// 2. 5-slot batch past window (slots 1025..1029, floor=6 > oldestReceiptSlot=1):
	// _rhiza_meta UPSERT runs 1 time (NOT 5), and pruneReceipts runs 1 time (NOT 5).
	metaUpserts.Store(0)
	pruneCountQueries.Store(0)
	pruneDeleteQueries.Store(0)
	batchPrune := make([]quepaxa.DecidedValue, 0, 5)
	for slot := uint64(1025); slot <= 1029; slot++ {
		val, err := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: fmt.Sprintf("b2-%d", slot),
			SQL:       "INSERT INTO items(id, v) VALUES (?, ?)",
			Args:      []any{int64(slot), "v2"},
		}})
		if err != nil {
			t.Fatal(err)
		}
		batchPrune = append(batchPrune, quepaxa.DecidedValue{Slot: quepaxa.Slot(slot), Value: val})
	}
	traceEnabled.Store(true)
	if err := m.ApplyBatch(ctx, batchPrune); err != nil {
		t.Fatal(err)
	}
	traceEnabled.Store(false)

	if got := metaUpserts.Load(); got != 1 {
		t.Fatalf("5-slot ApplyBatch executed _rhiza_meta UPSERT %d times, want 1", got)
	}
	if pruneCountQueries.Load() != 1 || pruneDeleteQueries.Load() != 1 {
		t.Fatalf("5-slot ApplyBatch ran pruneReceipts count=%d del=%d, want 1/1", pruneCountQueries.Load(), pruneDeleteQueries.Load())
	}
	if got := w.setAuthorizerCount.Load(); got != 1 {
		t.Fatalf("setAuthorizerCount=%d after 5-slot batch, want 1", got)
	}

	// 3. Subsequent 4-slot batch (slots 1030..1033, floor=10 <= oldestReceiptSlot=1024):
	// pruneReceipts skips ALL SQLite queries via oldestReceiptSlot fast-path, and _rhiza_meta runs 1 time!
	metaUpserts.Store(0)
	pruneCountQueries.Store(0)
	pruneDeleteQueries.Store(0)
	batchSkipAfterPrune := make([]quepaxa.DecidedValue, 0, 4)
	for slot := uint64(1030); slot <= 1033; slot++ {
		val, err := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: fmt.Sprintf("b3-%d", slot),
			SQL:       "INSERT INTO items(id, v) VALUES (?, ?)",
			Args:      []any{int64(slot), "v3"},
		}})
		if err != nil {
			t.Fatal(err)
		}
		batchSkipAfterPrune = append(batchSkipAfterPrune, quepaxa.DecidedValue{Slot: quepaxa.Slot(slot), Value: val})
	}
	traceEnabled.Store(true)
	if err := m.ApplyBatch(ctx, batchSkipAfterPrune); err != nil {
		t.Fatal(err)
	}
	traceEnabled.Store(false)
	if got := metaUpserts.Load(); got != 1 {
		t.Fatalf("4-slot ApplyBatch executed _rhiza_meta UPSERT %d times, want 1", got)
	}
	if pruneCountQueries.Load() != 0 || pruneDeleteQueries.Load() != 0 {
		t.Fatalf("oldestReceiptSlot fast-path failed: count=%d del=%d, want 0/0", pruneCountQueries.Load(), pruneDeleteQueries.Load())
	}

	// 4. Single-command plain DML via Statements slice (REPLACE) omits SAVEPOINT.
	savepointExecs.Store(0)
	beforeSP := w.savepointCount.Load()
	singleReplace, err := types.EncodeSQLBatch([]types.SQLCommand{{
		RequestID:  "single-replace",
		Statements: []types.SQLStatement{{SQL: "REPLACE INTO items(id, v) VALUES (1024, 'replaced')"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	traceEnabled.Store(true)
	if err := m.Apply(ctx, 1034, singleReplace); err != nil {
		t.Fatal(err)
	}
	traceEnabled.Store(false)
	if savepointExecs.Load() != 0 || w.savepointCount.Load() != beforeSP {
		t.Fatalf("eligible single REPLACE executed SAVEPOINT: trace=%d countDelta=%d", savepointExecs.Load(), w.savepointCount.Load()-beforeSP)
	}

	// 5. Verify PreUpdateHook rowIDWatcher remains active across statements/batches without re-installation.
	maxRowIDCmd, err := types.EncodeSQLBatch([]types.SQLCommand{{
		RequestID: "max-rowid-still-watched",
		SQL:       "INSERT INTO items(id, v) VALUES (9223372036854775807, 'bad')",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1035, maxRowIDCmd); err != nil {
		t.Fatal(err)
	}
	rec, found, err := m.MutationReceipt(ctx, types.MutationSQL, "max-rowid-still-watched")
	if err != nil || !found || rec.Status != types.MutationRejected {
		t.Fatalf("PreUpdateHook max-rowid guard failed on subsequent batch: rec=%+v found=%v err=%v", rec, found, err)
	}
}
