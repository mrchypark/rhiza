//go:build rhiza_local_testhooks

package materializer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/types"
)

func TestCheckpointCanceledAfterGraphBackup(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	called := false
	restore := localtesthooks.Set(func(event string) {
		if event == "materializer:graph:after-backup" {
			called = true
			cancel()
		}
	})
	defer restore()
	files, _, cleanup, err := m.CheckpointFilesAt(ctx)
	if cleanup != nil {
		cleanup()
	}
	if !called || !errors.Is(err, context.Canceled) || len(files) != 0 {
		t.Fatalf("called=%v files=%v err=%v", called, files, err)
	}
}

func TestCheckpointCancelAndCloseStatePriority(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := m.graph.db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	atSnapshot, afterUnlock, releaseSnapshot, releaseMapping := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	var snapshotOnce, mappingOnce, enteredOnce sync.Once
	t.Cleanup(func() {
		snapshotOnce.Do(func() { close(releaseSnapshot) })
		mappingOnce.Do(func() { close(releaseMapping) })
		_ = writer.Rollback()
		_ = m.Close()
	})
	restore := localtesthooks.Set(func(event string) {
		switch event {
		case "materializer:graph:before-snapshot-attempt":
			enteredOnce.Do(func() { close(atSnapshot); <-releaseSnapshot })
		case "materializer:checkpoint:after-unlock":
			close(afterUnlock)
			<-releaseMapping
		}
	})
	defer restore()
	checkpoint := make(chan error, 1)
	go func() {
		_, _, cleanup, err := m.CheckpointFilesAt(ctx)
		if cleanup != nil {
			cleanup()
		}
		checkpoint <- err
	}()
	select {
	case <-atSnapshot:
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot attempt not reached")
	}
	cancel()
	snapshotOnce.Do(func() { close(releaseSnapshot) })
	select {
	case <-afterUnlock:
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot did not release lock")
	}
	if err := writer.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	mappingOnce.Do(func() { close(releaseMapping) })
	select {
	case err := <-checkpoint:
		if !errors.Is(err, errGraphNotOpen) || errors.Is(err, context.Canceled) {
			t.Fatalf("expected closed state before mapping, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("checkpoint did not return")
	}
}

func TestCheckpointGraphBackupConcurrentClose(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	value, err := types.EncodeGraphCommand(types.GraphCommand{RequestID: "seed", Cypher: `CREATE (:Item {id: 'seed'})`})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatal(err)
	}
	afterBackup, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }); _ = m.Close() })
	restore := localtesthooks.Set(func(event string) {
		if event == "materializer:graph:after-backup" {
			close(afterBackup)
			<-release
		}
	})
	defer restore()
	type result struct {
		files   []CheckpointFile
		cleanup func()
		err     error
	}
	checkpoint := make(chan result, 1)
	go func() {
		files, _, cleanup, err := m.CheckpointFilesAt(context.Background())
		checkpoint <- result{files, cleanup, err}
	}()
	select {
	case <-afterBackup:
	case <-time.After(5 * time.Second):
		t.Fatal("graph backup not reached")
	}
	closed := make(chan error, 1)
	go func() { closed <- m.Close() }()
	deadline := time.Now().Add(5 * time.Second)
	observedClose := false
	for !observedClose && time.Now().Before(deadline) {
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
			closed <- nil
			observedClose = true
		default:
			if m.mu.TryRLock() {
				m.mu.RUnlock()
				runtime.Gosched()
			} else {
				observedClose = true
			}
		}
	}
	if !observedClose {
		t.Fatal("close did not start")
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case result := <-checkpoint:
		if result.cleanup != nil {
			defer result.cleanup()
		}
		if result.err != nil {
			t.Fatalf("checkpoint after backup: %v", result.err)
		}
		if len(result.files) != 2 {
			t.Fatalf("files=%v", result.files)
		}
		for _, file := range result.files {
			info, err := os.Stat(file.Path)
			if err != nil || info.Size() == 0 {
				t.Fatalf("file %s: info=%v err=%v", file.Role, info, err)
			}
		}
		restored, err := Open(filepath.Join(t.TempDir(), "restored"), 1, 1024)
		if err != nil {
			t.Fatal(err)
		}
		defer restored.Close()
		if err := restored.RestoreCheckpoint(context.Background(), result.files); err != nil {
			t.Fatalf("restore checkpoint: %v", err)
		}
		rows, err := restored.GraphQuery(context.Background(), `MATCH (n:Item {id: 'seed'}) RETURN n.id`, nil)
		if err != nil || len(rows.Rows) != 1 {
			t.Fatalf("restored rows=%v err=%v", rows.Rows, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("checkpoint did not finish")
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("close did not finish")
	}
}
