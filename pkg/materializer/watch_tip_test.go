package materializer

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
)

func TestMaterializerWatchTipCoalescesAndCloses(t *testing.T) {
	ctx := context.Background()
	m, err := Open(filepath.Join(t.TempDir(), "state.db"), 1)
	if err != nil {
		t.Fatal(err)
	}

	ch, cancel, err := m.WatchTip()
	if err != nil {
		t.Fatalf("WatchTip: %v", err)
	}
	defer cancel()

	// Apply 3 slots without reading from ch; the watcher must coalesce to slot 3.
	for slot := uint64(1); slot <= 3; slot++ {
		val, err := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: "req-" + string(rune('0'+slot)),
			SQL:       "CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY)",
		}})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, slot, val); err != nil {
			t.Fatalf("Apply slot %d: %v", slot, err)
		}
	}

	select {
	case got := <-ch:
		if got != 3 {
			t.Fatalf("coalesced tip = %d, want 3", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for coalesced tip")
	}

	// Cancel is idempotent and stops future notifications.
	cancel()
	cancel()

	val4, err := types.EncodeSQLBatch([]types.SQLCommand{{
		RequestID: "req-4",
		SQL:       "INSERT INTO t (id) VALUES (4)",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 4, val4); err != nil {
		t.Fatalf("Apply slot 4: %v", err)
	}
	select {
	case got, ok := <-ch:
		if ok {
			t.Fatalf("canceled watcher unexpectedly received tip %d", got)
		}
	case <-time.After(30 * time.Millisecond):
	}

	// Active watcher channel closes when Materializer.Close runs.
	ch2, _, err := m.WatchTip()
	if err != nil {
		t.Fatalf("WatchTip(2): %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case _, ok := <-ch2:
		if ok {
			t.Fatal("expected ch2 to be closed after Materializer.Close")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ch2 close")
	}

	if _, _, err := m.WatchTip(); !errors.Is(err, ErrClosed) {
		t.Fatalf("WatchTip after Close: got err=%v, want ErrClosed", err)
	}
}

func TestMaterializerWatchTipSubscriberLimit(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "limit.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	cancels := make([]func(), 0, notificationSubscriberLimit)
	for i := range notificationSubscriberLimit {
		_, cancel, err := m.WatchTip()
		if err != nil {
			t.Fatalf("WatchTip #%d: %v", i, err)
		}
		cancels = append(cancels, cancel)
	}
	if _, _, err := m.WatchTip(); err == nil {
		t.Fatal("expected error when exceeding tip watcher limit")
	}
	cancels[0]()
	_, cancel, err := m.WatchTip()
	if err != nil {
		t.Fatalf("WatchTip after freeing one slot: %v", err)
	}
	cancel()
	for _, c := range cancels[1:] {
		c()
	}
}

func TestMaterializerWatchTablesFiltersAndCoalesces(t *testing.T) {
	ctx := context.Background()
	m, err := Open(filepath.Join(t.TempDir(), "tables.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	// Create two tables first.
	ddl, err := types.EncodeSQLBatch([]types.SQLCommand{{
		RequestID: "ddl",
		Statements: []types.SQLStatement{
			{SQL: "CREATE TABLE messages (id INTEGER PRIMARY KEY, body TEXT)"},
			{SQL: "CREATE TABLE audit_logs (id INTEGER PRIMARY KEY, note TEXT)"},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1, ddl); err != nil {
		t.Fatalf("Apply DDL: %v", err)
	}

	// Reject invalid table watch arguments.
	if _, _, err := m.WatchTables(); err == nil {
		t.Fatal("expected error for empty table list")
	}
	if _, _, err := m.WatchTables("  "); err == nil {
		t.Fatal("expected error for blank table name")
	}

	msgCh, cancelMsg, err := m.WatchTables("Messages")
	if err != nil {
		t.Fatalf("WatchTables: %v", err)
	}
	if m.tableWatchers.Load() != 1 {
		t.Fatalf("tableWatchers = %d, want 1", m.tableWatchers.Load())
	}

	// Write to unrelated table must NOT wake msgCh.
	auditWrite, err := types.EncodeSQLBatch([]types.SQLCommand{{
		RequestID: "audit-1",
		SQL:       "INSERT INTO audit_logs (id, note) VALUES (1, 'login')",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 2, auditWrite); err != nil {
		t.Fatalf("Apply audit write: %v", err)
	}
	select {
	case got := <-msgCh:
		t.Fatalf("WatchTables(messages) unexpectedly woke on audit_logs write (slot %d)", got)
	case <-time.After(30 * time.Millisecond):
	}

	// Two consecutive writes to messages must coalesce to slot 4.
	for _, tc := range []struct {
		slot uint64
		id   int
	}{{3, 1}, {4, 2}} {
		val, err := types.EncodeSQLBatch([]types.SQLCommand{{
			RequestID: "msg-" + string(rune('0'+tc.id)),
			SQL:       "INSERT INTO messages (id, body) VALUES (?, 'hi')",
			Args:      []any{tc.id},
		}})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, tc.slot, val); err != nil {
			t.Fatalf("Apply msg %d: %v", tc.id, err)
		}
	}
	select {
	case got := <-msgCh:
		if got != 4 {
			t.Fatalf("coalesced messages tip = %d, want 4", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for WatchTables(messages)")
	}

	// Idempotent cancel decrements tableWatchers back to 0.
	cancelMsg()
	cancelMsg()
	if m.tableWatchers.Load() != 0 {
		t.Fatalf("tableWatchers after cancel = %d, want 0", m.tableWatchers.Load())
	}

	// WITHOUT ROWID tables must also wake WatchTables (SQLite UpdateHook does
	// not fire for WITHOUT ROWID tables, so PreUpdateHook must capture them).
	ddlWR, err := types.EncodeSQLBatch([]types.SQLCommand{{
		RequestID: "ddl-wr",
		SQL:       "CREATE TABLE presence (user_id TEXT PRIMARY KEY, status TEXT) WITHOUT ROWID",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 5, ddlWR); err != nil {
		t.Fatalf("Apply WITHOUT ROWID DDL: %v", err)
	}
	wrCh, cancelWR, err := m.WatchTables("presence")
	if err != nil {
		t.Fatalf("WatchTables(presence): %v", err)
	}
	defer cancelWR()
	wrWrite, err := types.EncodeSQLBatch([]types.SQLCommand{{
		RequestID: "wr-1",
		SQL:       "INSERT INTO presence (user_id, status) VALUES ('u1', 'online')",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 6, wrWrite); err != nil {
		t.Fatalf("Apply WITHOUT ROWID insert: %v", err)
	}
	select {
	case got := <-wrCh:
		if got != 6 {
			t.Fatalf("WITHOUT ROWID tip = %d, want 6", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for WatchTables on WITHOUT ROWID table")
	}
}
