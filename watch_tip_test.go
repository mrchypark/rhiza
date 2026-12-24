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
