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
