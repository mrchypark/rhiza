package materializer

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
)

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
	for range readers {
		go func() {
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
