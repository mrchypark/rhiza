package qlog

import (
	"os"
	"sync"
	"testing"
	"time"
)

func TestWALSyncAllowsConcurrentAppendAndRetainsDirty(t *testing.T) {
	w, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := w.Close(); err != nil {
			t.Error(err)
		}
	})

	if err := w.Append(Entry{Type: EntryProposal, Slot: 1, Payload: []byte("first")}); err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var gateOnce sync.Once
	w.syncFile = func(f *os.File) error {
		gateOnce.Do(func() {
			close(entered)
			<-release
		})
		return f.Sync()
	}

	syncErr := make(chan error, 1)
	go func() {
		syncErr <- w.Sync()
	}()
	<-entered

	// AppendAt MUST proceed without blocking on the in-flight fsync(2).
	appended := make(chan error, 1)
	go func() {
		appended <- w.Append(Entry{Type: EntryProposal, Slot: 2, Payload: []byte("second")})
	}()
	select {
	case err := <-appended:
		if err != nil {
			close(release)
			t.Fatalf("concurrent Append failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("Append blocked behind in-flight WAL.Sync fsync")
	}

	close(release)
	if err := <-syncErr; err != nil {
		t.Fatalf("first Sync failed: %v", err)
	}
	if got := w.SyncCount(); got != 1 {
		t.Fatalf("SyncCount after first sync = %d, want 1", got)
	}

	// Because slot 2 was appended while the first Sync was in flight, w.dirty
	// must remain true so a second Sync flushes it.
	if err := w.Sync(); err != nil {
		t.Fatalf("second Sync failed: %v", err)
	}
	if got := w.SyncCount(); got != 2 {
		t.Fatalf("SyncCount after second sync = %d, want 2 (dirty was cleared prematurely)", got)
	}

	// Now with no further appends, a third Sync is a no-op.
	if err := w.Sync(); err != nil {
		t.Fatalf("third Sync failed: %v", err)
	}
	if got := w.SyncCount(); got != 2 {
		t.Fatalf("SyncCount after no-op sync = %d, want 2", got)
	}
}
