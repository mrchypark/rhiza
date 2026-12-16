package materializer

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
)

func TestKVGetAtBindingPlan(t *testing.T) {
	ctx := t.Context()
	// One physical reader lets us inspect the exact statement KVGetAt used.
	m, err := Open(filepath.Join(t.TempDir(), "kv.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	for i, key := range []string{"a", "b", "permanent"} {
		expiry := int64(10)
		if key == "permanent" {
			expiry = 0
		}
		if err := m.Apply(ctx, uint64(i+1), mustKVValue(t, types.KVCommand{
			RequestID: key, Key: key, Operation: "put", Value: []byte(key), ObservedAtUnixMS: 1, ExpiresAtUnixMS: expiry,
		})); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct {
		key   string
		now   int64
		found bool
	}{
		{"a", 8, true}, {"a", 8, true}, {"b", 8, true}, {"b", 9, true},
		{"b", 10, false}, {"absent", 11, false}, {"permanent", 1 << 62, true},
		{"a", -1, true},
	}
	for _, tc := range cases {
		v, found, slot, err := m.KVGetAt(ctx, tc.key, time.UnixMilli(tc.now))
		if err != nil || slot != 3 || found != tc.found || (found && string(v) != tc.key) || (!found && v != nil) {
			t.Fatalf("%+v: value=%q found=%t slot=%d err=%v", tc, v, found, slot, err)
		}
	}

	conn, err := m.readers[0].Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var runs, reparses int
	if err := conn.Raw(func(raw any) error {
		for stmt := range raw.(sqlite3driver.Conn).Raw().Stmts() {
			if stmt.SQL() == kvGetAtSQL {
				runs += stmt.Status(sqlite3.STMTSTATUS_RUN, false)
				reparses += stmt.Status(sqlite3.STMTSTATUS_REPREPARE, false)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if runs != len(cases) || reparses != 0 {
		t.Fatalf("KVGetAt runs=%d reprepare=%d, want %d and 0", runs, reparses, len(cases))
	}

	rows, err := conn.QueryContext(ctx, "EXPLAIN QUERY PLAN "+kvGetAtSQL, "a", 9)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, detail)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"meta", "kv"} {
		if !strings.Contains(strings.Join(plan, "\n"), "SEARCH "+table+" USING INDEX sqlite_autoindex__rhiza_"+table+"_1 (key=?)") {
			t.Fatalf("missing %s primary key lookup: %v", table, plan)
		}
	}
}

func TestKVGetAtPreparedRestore(t *testing.T) {
	ctx := t.Context()
	m, err := Open(filepath.Join(t.TempDir(), "kv.db"), 3)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	put := func(slot uint64, value string) {
		t.Helper()
		if err := m.Apply(ctx, slot, mustKVValue(t, types.KVCommand{
			RequestID: value, Key: "key", Value: []byte(value), Operation: "put", ObservedAtUnixMS: 1, ExpiresAtUnixMS: 10,
		})); err != nil {
			t.Fatal(err)
		}
	}
	put(1, "first")
	files, _, cleanup, err := m.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	put(2, "second")
	before := m.kvRead
	check := func(t *testing.T, want string, slot uint64) {
		t.Helper()
		value, found, got, err := m.KVGetAt(ctx, "key", time.UnixMilli(9))
		if err != nil || !found || got != slot || string(value) != want {
			t.Fatalf("value=%q found=%v slot=%d err=%v", value, found, got, err)
		}
		clear(value)
	}
	check(t, "second", 2)
	if err := m.RestoreCheckpoint(ctx, files); err != nil {
		t.Fatal(err)
	}
	if m.kvRead == before || before.refs.Load() != 0 {
		t.Fatal("old reader statement survived replacement")
	}
	after := m.kvRead
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, _, err := m.KVGetAt(canceled, "key", time.UnixMilli(9)); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled lookup: %v", err)
	}
	t.Run("concurrent", func(t *testing.T) {
		for range 12 {
			t.Run("lookup", func(t *testing.T) {
				t.Parallel()
				check(t, "first", 1)
			})
		}
	})
	for _, key := range []string{"key", "missing"} {
		if v, ok, slot, err := m.KVGetAt(ctx, key, time.UnixMilli(10)); err != nil || ok || v != nil || slot != 1 {
			t.Fatalf("%s value=%q found=%v slot=%d err=%v", key, v, ok, slot, err)
		}
	}
	if m.kvRead != after || after.refs.Load() != 1 {
		t.Fatal("statement not reused or reader leaked")
	}
}

func TestKVRequestStatusPreparedRestoreAndReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "kv.db")
	open := func() *Materializer {
		t.Helper()
		m, err := Open(path, 1, 1024)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { m.Close() })
		return m
	}
	m := open()
	first := types.KVCommand{RequestID: "first", Key: "key", Operation: "put", Value: []byte("one"), ObservedAtUnixMS: 1}
	second := first
	second.RequestID = "second"
	second.Value = []byte("two")
	check := func(cmd types.KVCommand, slot uint64, match bool) {
		t.Helper()
		r, found, matches, err := m.KVRequestStatus(ctx, cmd)
		if err != nil || found != (slot != 0) || matches != match || r.Slot != slot {
			t.Fatalf("%s slot=%d found=%v matches=%v err=%v", cmd.RequestID, r.Slot, found, matches, err)
		}
		intent := cmd
		intent.ObservedAtUnixMS, intent.ExpiresAtUnixMS = 0, 0
		fp, err := types.KVFingerprint(intent)
		if err != nil {
			t.Fatal(err)
		}
		if got, ok, same, err := m.KVRequestStatusByIntentHash(ctx, cmd.RequestID, fp); err != nil || got != r || ok != found || same != matches {
			t.Fatalf("precomputed %s receipt=%+v found=%v matches=%v err=%v", cmd.RequestID, got, ok, same, err)
		}
	}
	check(first, 0, true)
	if err := m.Apply(ctx, 1, mustKVValue(t, first)); err != nil {
		t.Fatal(err)
	}
	check(first, 1, true)
	conflict := first
	conflict.Value = second.Value
	check(conflict, 1, false)
	files, _, cleanup, err := m.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if err := m.Apply(ctx, 2, mustKVValue(t, second)); err != nil {
		t.Fatal(err)
	}
	check(first, 1, true)
	check(second, 2, true)
	if err := m.RestoreCheckpoint(ctx, files); err != nil {
		t.Fatal(err)
	}
	check(second, 0, true)
	check(first, 1, true)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := m.KVRequestStatus(ctx, first); !errors.Is(err, sql.ErrConnDone) {
		t.Fatalf("closed lookup: %v", err)
	}
	m = open()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, _, err := m.KVRequestStatus(canceled, first); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled lookup: %v", err)
	}
	check(first, 1, true)
	check(second, 0, true)
}

func TestKVGetAtCloseWithQueuedReaders(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	m, err := Open(filepath.Join(t.TempDir(), "kv.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	pool, stmt := m.readers[0], m.kvRead
	conn, err := pool.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	const readers = 4
	done := make(chan error, readers)
	for i := range readers {
		go func() {
			if i == 1 {
				_, _, _, err := m.KVRequestStatusByIntentHash(ctx, "lookup", [32]byte{})
				done <- err
				return
			}
			if i%2 != 0 {
				_, _, _, err := m.KVRequestStatus(ctx, types.KVCommand{RequestID: "lookup", Key: "key", Operation: "put", Value: []byte("one"), ObservedAtUnixMS: 1})
				done <- err
				return
			}
			_, _, _, err := m.KVGetAt(ctx, "key", time.Time{})
			done <- err
		}()
	}
	for pool.Stats().WaitCount < readers {
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		runtime.Gosched()
	}
	if got := stmt.refs.Load(); got != readers+1 {
		t.Fatalf("queued KV readers did not share statement lifetime: refs=%d", got)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	for range readers {
		if err := <-done; err == nil || ctx.Err() != nil {
			t.Fatalf("close did not retire queued read: %v ctx=%v", err, ctx.Err())
		}
	}
	if stmt.refs.Load() != 0 {
		t.Fatal("reader reference leaked")
	}
	if _, _, _, err := m.KVGetAt(ctx, "key", time.Time{}); !errors.Is(err, sql.ErrConnDone) {
		t.Fatalf("closed read: %v", err)
	}
}

func TestKVGetAtManagedReaderBoundary(t *testing.T) {
	m := managedMaterializer(t)
	if _, found, matches, err := m.KVRequestStatusByIntentHash(t.Context(), "lookup", [32]byte{}); err == nil || found || matches {
		t.Fatal("managed reader accepted a direct intent hash")
	}
	if m.kvRead != nil {
		t.Fatal("managed reader acquired an ordinary KV statement")
	}
	m.mu.Lock()
	m.commitUnknown = true
	m.mu.Unlock()
	if _, _, _, err := m.KVGetAt(t.Context(), "key", time.Time{}); err == nil {
		t.Fatal("uncertain managed read succeeded")
	}
}
