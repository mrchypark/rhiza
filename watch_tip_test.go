package rhiza_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

func TestDBWatchTipEmitsOnSQLCommitAndCloses(t *testing.T) {
	ctx := context.Background()
	db, err := rhiza.Open(ctx, rhiza.Config{NodeID: "node-1", DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	ch, cancel, err := db.WatchTip()
	if err != nil {
		db.Close()
		t.Fatalf("WatchTip: %v", err)
	}
	defer cancel()

	if _, err := db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: "create-events",
		SQL:       "CREATE TABLE events (id INTEGER PRIMARY KEY, body TEXT)",
	}); err != nil {
		db.Close()
		t.Fatalf("create table: %v", err)
	}

	var firstTip uint64
	select {
	case firstTip = <-ch:
		if firstTip == 0 {
			db.Close()
			t.Fatal("expected non-zero tip after DDL commit")
		}
	case <-time.After(2 * time.Second):
		db.Close()
		t.Fatal("timed out waiting for tip after DDL commit")
	}

	res, err := db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: "insert-event-1",
		SQL:       "INSERT INTO events (id, body) VALUES (?, ?)",
		Args:      []any{1, "hello"},
	})
	if err != nil {
		db.Close()
		t.Fatalf("insert: %v", err)
	}

	select {
	case tip := <-ch:
		if tip < res.Slot || tip <= firstTip {
			db.Close()
			t.Fatalf("got tip %d, want >= %d and > %d", tip, res.Slot, firstTip)
		}
	case <-time.After(2 * time.Second):
		db.Close()
		t.Fatal("timed out waiting for tip after insert")
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if _, _, err := db.WatchTip(); !errors.Is(err, rhiza.ErrNotReady) {
		t.Fatalf("WatchTip after Close: got %v, want ErrNotReady", err)
	}
}

func TestDBWatchTablesAndEphemeral(t *testing.T) {
	ctx := context.Background()
	db, err := rhiza.Open(ctx, rhiza.Config{NodeID: "node-1", DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if _, err := db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: "init-chat-schema",
		Statements: []rhiza.SQLStatement{
			{SQL: "CREATE TABLE messages (id INTEGER PRIMARY KEY, body TEXT)"},
			{SQL: "CREATE TABLE audit_logs (id INTEGER PRIMARY KEY, note TEXT)"},
		},
	}); err != nil {
		db.Close()
		t.Fatalf("init schema: %v", err)
	}

	msgCh, cancelMsg, err := db.WatchTables("messages")
	if err != nil {
		db.Close()
		t.Fatalf("WatchTables: %v", err)
	}
	defer cancelMsg()

	// Unrelated table write should not trigger messages watcher.
	if _, err := db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: "audit-1",
		SQL:       "INSERT INTO audit_logs (id, note) VALUES (?, ?)",
		Args:      []any{1, "noop"},
	}); err != nil {
		db.Close()
		t.Fatalf("audit insert: %v", err)
	}
	select {
	case tip := <-msgCh:
		db.Close()
		t.Fatalf("WatchTables(messages) woke on audit_logs insert (tip=%d)", tip)
	case <-time.After(40 * time.Millisecond):
	}

	// Write to messages should trigger immediately.
	res, err := db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: "msg-1",
		SQL:       "INSERT INTO messages (id, body) VALUES (?, ?)",
		Args:      []any{1, "hello"},
	})
	if err != nil {
		db.Close()
		t.Fatalf("messages insert: %v", err)
	}
	select {
	case tip := <-msgCh:
		if tip < res.Slot {
			db.Close()
			t.Fatalf("got tip %d, want >= %d", tip, res.Slot)
		}
	case <-time.After(2 * time.Second):
		db.Close()
		t.Fatal("timed out waiting for WatchTables(messages)")
	}

	// Ephemeral pub/sub delivers locally without advancing tip.
	ephCh, cancelEph, err := db.EphemeralSubscribe("room:general")
	if err != nil {
		db.Close()
		t.Fatalf("EphemeralSubscribe: %v", err)
	}
	defer cancelEph()

	if err := db.EphemeralPublish(ctx, "room:general", []byte("alice:typing")); err != nil {
		db.Close()
		t.Fatalf("EphemeralPublish: %v", err)
	}
	select {
	case got := <-ephCh:
		if string(got) != "alice:typing" {
			db.Close()
			t.Fatalf("got ephemeral %q, want alice:typing", string(got))
		}
	case <-time.After(time.Second):
		db.Close()
		t.Fatal("timed out waiting for ephemeral message")
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, _, err := db.WatchTables("messages"); !errors.Is(err, rhiza.ErrNotReady) {
		t.Fatalf("WatchTables after Close: got %v, want ErrNotReady", err)
	}
	if err := db.EphemeralPublish(ctx, "room:general", []byte("late")); !errors.Is(err, rhiza.ErrNotReady) {
		t.Fatalf("EphemeralPublish after Close: got %v, want ErrNotReady", err)
	}
	if _, _, err := db.EphemeralSubscribe("room:general"); !errors.Is(err, rhiza.ErrNotReady) {
		t.Fatalf("EphemeralSubscribe after Close: got %v, want ErrNotReady", err)
	}
}
