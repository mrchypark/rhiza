//go:build rhiza_local_testhooks

package materializer

import (
	"context"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
)

type reenterDuringGraphQueryContext struct {
	context.Context
	m      *Materializer
	nested atomic.Bool
}

func (c *reenterDuringGraphQueryContext) Err() error {
	buf := make([]byte, 16384)
	if strings.Contains(string(buf[:runtime.Stack(buf, false)]), "latticedb-go") && c.nested.CompareAndSwap(false, true) {
		_, _ = c.m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n`, nil)
	}
	return c.Context.Err()
}

func TestGraphReadConcurrentCloseReentrantContext(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	opened, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }); _ = m.Close() })
	restore := localtesthooks.Set(func(event string) {
		if event == "materializer:graph:read-open" {
			close(opened)
			<-release
		}
	})
	defer restore()
	ctx := &reenterDuringGraphQueryContext{Context: context.Background(), m: m}
	readDone := make(chan error, 1)
	go func() { _, err := m.GraphQuery(ctx, `MATCH (n:Item) RETURN n`, nil); readDone <- err }()
	select {
	case <-opened:
	case <-time.After(5 * time.Second):
		t.Fatal("read did not open")
	}
	closeDone := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { closeDone <- m.Close() }()
	}
	deadline := time.Now().Add(5 * time.Second)
	for m.mu.TryRLock() {
		m.mu.RUnlock()
		if time.Now().After(deadline) {
			t.Fatal("close did not acquire or wait for lock")
		}
		runtime.Gosched()
	}
	select {
	case <-closeDone:
		t.Fatal("Close returned before active read finished")
	default:
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-readDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("read blocked during Close")
	}
	for i := 0; i < 2; i++ {
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Close did not finish")
		}
	}
	if ctx.nested.Load() {
		t.Fatal("caller context was invoked inside the active Graph transaction")
	}
	if _, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n`, nil); err == nil {
		t.Fatal("new read succeeded after Close")
	}
}
