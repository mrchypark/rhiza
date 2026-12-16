package materializer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/safeapply"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/ncruces/go-sqlite3"
)

type poisonOnCancelContext struct {
	context.Context
	m     *Materializer
	fired atomic.Bool
}

type poisonAfterPreflightContext struct {
	context.Context
	m     *Materializer
	done  chan struct{}
	calls atomic.Int32
}

func (c *poisonAfterPreflightContext) Done() <-chan struct{} { return c.done }
func (c *poisonAfterPreflightContext) Err() error {
	if c.calls.Add(1) == 1 {
		close(c.done)
		return nil
	}
	c.m.mu.Lock()
	c.m.commitUnknown = true
	c.m.mu.Unlock()
	return context.Canceled
}

func TestCombinedSnapshotCancelMappingPreservesUnknown(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	ctx := &poisonAfterPreflightContext{Context: context.Background(), m: m, done: make(chan struct{})}
	_, _, cleanup, err := m.CheckpointFilesAt(ctx)
	if cleanup != nil {
		cleanup()
	}
	if ctx.calls.Load() < 2 || !errors.Is(err, ErrGraphCommitUnknown) {
		t.Fatalf("calls=%d err=%v", ctx.calls.Load(), err)
	}
}

type closeOnCancelContext struct {
	context.Context
	m     *Materializer
	fired atomic.Bool
}

func (c *closeOnCancelContext) Err() error {
	if c.fired.CompareAndSwap(false, true) {
		_ = c.m.Close()
	}
	return context.Canceled
}

func TestSQLiteSnapshotCancellationPreservesClosedPriority(t *testing.T) {
	for _, mode := range []string{"managed", "read", "plain"} {
		t.Run(mode, func(t *testing.T) {
			m := managedMaterializer(t)
			ctx := &closeOnCancelContext{Context: context.Background(), m: m}
			var err error
			switch mode {
			case "managed":
				_, _, _, err = m.CheckpointFilesAt(ctx)
			case "read":
				_, err = m.beginSQLiteReadSnapshot(ctx)
			case "plain":
				_, err = m.beginSQLiteSnapshot(ctx)
			}
			if !ctx.fired.Load() || !errors.Is(err, sql.ErrConnDone) {
				t.Fatalf("fired=%v err=%v", ctx.fired.Load(), err)
			}
		})
	}
}

func (c *poisonOnCancelContext) Err() error {
	if c.fired.CompareAndSwap(false, true) {
		c.m.mu.Lock()
		c.m.commitUnknown = true
		c.m.mu.Unlock()
	}
	return context.Canceled
}

func TestSQLiteSnapshotCancellationPreservesUnknownPriority(t *testing.T) {
	for _, mode := range []string{"managed", "read", "plain"} {
		t.Run(mode, func(t *testing.T) {
			m := managedMaterializer(t)
			ctx := &poisonOnCancelContext{Context: context.Background(), m: m}
			var err error
			switch mode {
			case "managed":
				_, _, _, err = m.CheckpointFilesAt(ctx)
			case "read":
				_, err = m.beginSQLiteReadSnapshot(ctx)
			case "plain":
				_, err = m.beginSQLiteSnapshot(ctx)
			}
			if !ctx.fired.Load() || !errors.Is(err, ErrGraphCommitUnknown) {
				t.Fatalf("fired=%v err=%v", ctx.fired.Load(), err)
			}
		})
	}
}

func TestCombinedSnapshotCancellationPreservesUnknownPriority(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	ctx := &poisonOnCancelContext{Context: context.Background(), m: m}
	_, _, cleanup, err := m.CheckpointFilesAt(ctx)
	if cleanup != nil {
		cleanup()
	}
	if !ctx.fired.Load() || !errors.Is(err, ErrGraphCommitUnknown) {
		t.Fatalf("fired=%v err=%v", ctx.fired.Load(), err)
	}
}

func TestCombinedSnapshotCancellationPreservesClosedPriority(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	ctx := &closeOnCancelContext{Context: context.Background(), m: m}
	_, _, cleanup, err := m.CheckpointFilesAt(ctx)
	if cleanup != nil {
		cleanup()
	}
	if !ctx.fired.Load() || err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("fired=%v err=%v", ctx.fired.Load(), err)
	}
}

func TestSnapshotRelayMapsWrappedCancellationAndInterrupt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	r, err := newSnapshotRelay(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	<-r.ctx.Done()
	r.close()
	for _, cause := range []error{fmt.Errorf("wrapped: %w", context.Canceled), fmt.Errorf("sqlite: %w", sqlite3.INTERRUPT)} {
		got := r.mapError(cause)
		if !errors.Is(got, context.Canceled) || !errors.Is(got, cause) {
			t.Fatalf("cause=%v got=%v", cause, got)
		}
	}
}

func TestSnapshotRelayWrappedDeadlineNotCanceled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	r, err := newSnapshotRelay(ctx)
	if err != nil {
		t.Fatal(err)
	}
	<-ctx.Done()
	<-r.ctx.Done()
	r.close()
	marker := errors.New("other cause")
	wrapped := errors.Join(fmt.Errorf("wrapped: %w", context.Canceled), marker)
	got := r.mapError(wrapped)
	if !errors.Is(got, context.DeadlineExceeded) || errors.Is(got, context.Canceled) || !errors.Is(got, marker) {
		t.Fatalf("mapped error=%v deadline=%v canceled=%v marker=%v", got, errors.Is(got, context.DeadlineExceeded), errors.Is(got, context.Canceled), errors.Is(got, marker))
	}
}

func TestSnapshotDeadlineErrorPreservesTypedCause(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	r, err := newSnapshotRelay(ctx)
	if err != nil {
		t.Fatal(err)
	}
	<-ctx.Done()
	<-r.ctx.Done()
	r.close()
	pathErr := &os.PathError{Op: "read", Path: "fixture", Err: errors.New("io failure")}
	got := r.mapError(errors.Join(fmt.Errorf("wrapped: %w", context.Canceled), pathErr))
	var found *os.PathError
	if !errors.As(got, &found) || found != pathErr || !errors.Is(got, pathErr) {
		t.Fatalf("typed cause lost: %v", got)
	}
	if errors.Unwrap(got) != context.DeadlineExceeded || errors.Is(got, context.Canceled) {
		t.Fatalf("unwrap=%v mapped=%v", errors.Unwrap(got), got)
	}
}

type graphReadTxReentrantContext struct {
	context.Context
	m     *Materializer
	fired atomic.Bool
}

func (c *graphReadTxReentrantContext) Err() error {
	buf := make([]byte, 16384)
	stack := string(buf[:runtime.Stack(buf, false)])
	if strings.Contains(stack, "latticedb-go") && c.fired.CompareAndSwap(false, true) {
		value, err := types.EncodeGraphBatch([]types.GraphCommand{{RequestID: "writer", Cypher: `CREATE (:Item {id: 'writer'})`}})
		if err != nil {
			panic(err)
		}
		done := make(chan error, 1)
		go func() { done <- c.m.Apply(context.Background(), 1, value) }()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if !c.m.mu.TryRLock() {
				println("writer-held-or-waiting")
				_, _ = c.m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n`, nil)
				return c.Context.Err()
			}
			c.m.mu.RUnlock()
			select {
			case err := <-done:
				if err != nil {
					panic(err)
				}
				println("writer-completed-before-overlap")
				return c.Context.Err()
			default:
				runtime.Gosched()
			}
		}
		panic("writer neither completed nor acquired materializer lock")
	}
	return c.Context.Err()
}

func TestGraphQueryReadTransactionReentrantContext(t *testing.T) {
	if os.Getenv("RHIZA_GRAPH_READTX_REENTRANT_CHILD") == "1" {
		m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		ctx := &graphReadTxReentrantContext{Context: context.Background(), m: m}
		if _, err := m.GraphQuery(ctx, `MATCH (n:Item) RETURN n`, nil); err != nil {
			t.Fatal(err)
		}
		if ctx.fired.Load() {
			t.Fatal("caller context was invoked inside the LatticeDB read transaction")
		}
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestGraphQueryReadTransactionReentrantContext$")
	cmd.Env = append(os.Environ(), "RHIZA_GRAPH_READTX_REENTRANT_CHILD=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("child=%v deadline=%v output=%s", err, ctx.Err(), out)
	}
	t.Logf("child output: %s", out)
}

type graphTracingContext struct {
	context.Context
	stacks []string
	values []string
}

type sqliteSnapshotReentrantContext struct {
	context.Context
	m     *Materializer
	match string
	fired atomic.Bool
}

func (c *sqliteSnapshotReentrantContext) Err() error {
	buf := make([]byte, 16384)
	stack := string(buf[:runtime.Stack(buf, false)])
	if strings.Contains(stack, c.match) && c.fired.CompareAndSwap(false, true) {
		if c.m.mu.TryLock() {
			c.m.mu.Unlock()
			c.fired.Store(false)
		} else {
			println("sqlite-context-reentry")
			_ = c.m.Close()
		}
	}
	return c.Context.Err()
}

func TestSQLiteSnapshotReentrantContext(t *testing.T) {
	mode := os.Getenv("RHIZA_SQLITE_SNAPSHOT_REENTRANT_CHILD")
	if mode != "" {
		var m *Materializer
		var err error
		if mode == "managed" {
			m = managedMaterializer(t)
		} else {
			m, err = Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
			if err != nil {
				t.Fatal(err)
			}
		}
		defer m.Close()
		ctx := &sqliteSnapshotReentrantContext{Context: context.Background(), m: m, match: "beginSQLiteSnapshot"}
		switch mode {
		case "managed":
			_, _, cleanup, err := m.CheckpointFilesAt(ctx)
			if cleanup != nil {
				cleanup()
			}
			if err != nil {
				t.Fatal(err)
			}
		case "read":
			ctx.match = "beginPreparedSnapshot"
			snapshot, err := m.beginSQLiteReadSnapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if snapshot.tx == nil {
				_ = snapshot.Close()
				t.Fatal("expected prepared read snapshot")
			}
			_ = snapshot.Close()
		case "plain":
			snapshot, err := m.beginSQLiteSnapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			_ = snapshot.Close()
		}
		if ctx.fired.Load() {
			t.Fatal("caller context invoked inside locked SQLite snapshot")
		}
		return
	}
	for _, mode := range []string{"managed", "read", "plain"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSQLiteSnapshotReentrantContext$")
			cmd.Env = append(os.Environ(), "RHIZA_SQLITE_SNAPSHOT_REENTRANT_CHILD="+mode)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("child=%v deadline=%v output=%s", err, ctx.Err(), out)
			}
		})
	}
}

func (c *graphTracingContext) Value(key any) any {
	buf := make([]byte, 16384)
	c.values = append(c.values, string(buf[:runtime.Stack(buf, false)]))
	return c.Context.Value(key)
}

type graphSnapshotReentrantContext struct {
	context.Context
	m     *Materializer
	fired atomic.Bool
	calls atomic.Int32
}

func (c *graphSnapshotReentrantContext) Err() error {
	c.calls.Add(1)
	if c.m.mu.TryLock() {
		c.m.mu.Unlock()
		return c.Context.Err()
	}
	if c.fired.CompareAndSwap(false, true) {
		println("snapshot-context-reentry")
		_, _ = c.m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n`, nil)
	}
	return c.Context.Err()
}

func TestGraphSnapshotReentrantContext(t *testing.T) {
	if os.Getenv("RHIZA_GRAPH_SNAPSHOT_REENTRANT_CHILD") == "1" {
		m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		ctx := &graphSnapshotReentrantContext{Context: context.Background(), m: m}
		_, _, cleanup, err := m.CheckpointFilesAt(ctx)
		if err != nil {
			t.Fatal(err)
		}
		cleanup()
		if ctx.calls.Load() == 0 || ctx.fired.Load() {
			t.Fatalf("context checks=%d lock-held callback=%v", ctx.calls.Load(), ctx.fired.Load())
		}
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestGraphSnapshotReentrantContext$")
	cmd.Env = append(os.Environ(), "RHIZA_GRAPH_SNAPSHOT_REENTRANT_CHILD=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("child=%v deadline=%v output=%s", err, ctx.Err(), out)
	}
}

func (c *graphTracingContext) Err() error {
	buf := make([]byte, 16384)
	c.stacks = append(c.stacks, string(buf[:runtime.Stack(buf, false)]))
	return c.Context.Err()
}

func TestGraphQueryTracesContextInsideReadTransaction(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	ctx := &graphTracingContext{Context: context.Background()}
	if _, err := m.GraphQuery(ctx, `MATCH (n:Item) RETURN n`, nil); err != nil {
		t.Fatal(err)
	}
	for _, stack := range ctx.stacks {
		if strings.Contains(stack, "latticedb-go") {
			t.Logf("context invocation inside LatticeDB read: %s", stack)
			return
		}
	}
	t.Logf("no LatticeDB context.Err invocation observed in this query; total=%d", len(ctx.stacks))
}

func TestCheckpointContextObservationTrace(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	ctx := &graphTracingContext{Context: context.WithValue(context.Background(), "trace-key", "trace-value")}
	_, _, cleanup, err := m.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cleanup()
	t.Logf("snapshot observed Err=%d Value=%d", len(ctx.stacks), len(ctx.values))
	for _, stack := range ctx.values {
		t.Logf("Value invocation: %s", stack)
	}
}

func TestCheckpointCancellationRelayAndRecovery(t *testing.T) {
	for _, mode := range []string{"cancel", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.Close() })
			writer, err := m.graph.db.Begin(false)
			if err != nil {
				t.Fatal(err)
			}
			var ctx context.Context
			var cancel context.CancelFunc
			want := error(context.Canceled)
			if mode == "deadline" {
				ctx, cancel = context.WithTimeout(context.Background(), 100*time.Millisecond)
				want = context.DeadlineExceeded
			} else {
				ctx, cancel = context.WithCancel(context.Background())
				time.AfterFunc(100*time.Millisecond, cancel)
			}
			defer cancel()
			_, _, cleanup, err := m.CheckpointFilesAt(ctx)
			if cleanup != nil {
				cleanup()
			}
			if !errors.Is(err, want) {
				t.Fatalf("checkpoint error=%v want=%v", err, want)
			}
			if err := writer.Rollback(); err != nil {
				t.Fatal(err)
			}
			_, _, cleanup, err = m.CheckpointFilesAt(context.Background())
			if err != nil {
				t.Fatalf("checkpoint after writer released=%v", err)
			}
			cleanup()
		})
	}
}

func TestCheckpointCancellationRelayConcurrentClose(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := m.graph.db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	// This raw writer bypasses the materializer lock. Pin its database until
	// rollback, just as a snapshot user would, so Close cannot retire it.
	graph := m.graph
	graph.readPins.Add(1)
	release := func() {
		defer graph.readPins.Done()
		if err := writer.Rollback(); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	checkpoint := make(chan error, 1)
	go func() {
		_, _, cleanup, err := m.CheckpointFilesAt(ctx)
		if cleanup != nil {
			cleanup()
		}
		checkpoint <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for m.mu.TryRLock() {
		m.mu.RUnlock()
		if time.Now().After(deadline) {
			release()
			t.Fatal("checkpoint did not acquire lock")
		}
		runtime.Gosched()
	}
	closed := make(chan error, 1)
	go func() { closed <- m.Close() }()
	cancel()
	// Close signals under m.mu, after cancellation has released the
	// checkpoint lock. The checkpoint may still need m.mu to map its error,
	// so release the writer before waiting for the checkpoint to return.
	select {
	case <-m.notifyStop:
		release()
	case <-time.After(5 * time.Second):
		release()
		t.Fatal("close did not acquire checkpoint lock")
	}
	var checkpointErr error
	select {
	case checkpointErr = <-checkpoint:
	case <-time.After(5 * time.Second):
		t.Fatal("checkpoint did not cancel")
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("close did not complete")
	}
	if !errors.Is(checkpointErr, context.Canceled) && !errors.Is(checkpointErr, errGraphNotOpen) {
		t.Fatalf("checkpoint error=%v after completed close", checkpointErr)
	}
}

func TestGraphContextFallbackCommitAndCancellation(t *testing.T) {
	for _, tc := range []struct {
		name        string
		newContext  func() (context.Context, context.CancelFunc)
		wantCommits int
	}{
		{"background", func() (context.Context, context.CancelFunc) { return context.Background(), func() {} }, 1},
		{"todo", func() (context.Context, context.CancelFunc) { return context.TODO(), func() {} }, 1},
		{"cancelable", func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) }, 2},
		{"deadline", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), time.Minute)
		}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.Close() })
			ctx, cancel := tc.newContext()
			defer cancel()
			value, err := types.EncodeGraphBatch([]types.GraphCommand{
				{RequestID: "one", Cypher: `CREATE (:Item {id: 'one'})`},
				{RequestID: "two", Cypher: `CREATE (:Item {id: 'two'})`},
			})
			if err != nil {
				t.Fatal(err)
			}
			commits := 0
			m.graph.afterCommitError = func() error { commits++; return nil }
			if err := m.Apply(ctx, 1, value); err != nil {
				t.Fatal(err)
			}
			if commits != tc.wantCommits {
				t.Fatalf("commits=%d want=%d", commits, tc.wantCommits)
			}
		})
	}
	for _, tc := range []struct {
		name        string
		makeContext func() (context.Context, context.CancelFunc)
		want        error
	}{
		{"canceled", func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx, cancel
		}, context.Canceled},
		{"expired", func() (context.Context, context.CancelFunc) {
			return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		}, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.Close() })
			ctx, cancel := tc.makeContext()
			defer cancel()
			value, err := types.EncodeGraphBatch([]types.GraphCommand{{RequestID: "one", Cypher: `CREATE (:Item)`}, {RequestID: "two", Cypher: `CREATE (:Item)`}})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(ctx, 1, value); !errors.Is(err, tc.want) {
				t.Fatalf("Apply error=%v, want %v", err, tc.want)
			}
		})
	}
}

func TestGraphTrustedContextUnknownRemainsFailClosed(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	r := safeapply.NewRoot()
	defer r.Cancel()
	ctx, cancel := r.WithCancel()
	defer cancel()
	value, err := types.EncodeGraphBatch([]types.GraphCommand{{RequestID: "one", Cypher: `CREATE (:Item)`}, {RequestID: "two", Cypher: `CREATE (:Item)`}})
	if err != nil {
		t.Fatal(err)
	}
	cause := errors.New("lost acknowledgement")
	m.graph.afterCommitError = func() error { return cause }
	if err := m.Apply(ctx, 1, value); !errors.Is(err, ErrGraphCommitUnknown) || !errors.Is(err, cause) {
		t.Fatalf("error=%v", err)
	}
	if _, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n`, nil); !errors.Is(err, ErrGraphCommitUnknown) {
		t.Fatalf("query error=%v", err)
	}
}

// Exercise cancellation after a durable ordered chunk but before its caller
// receives an acknowledgement. The injected error models a lost response;
// it does not claim to reproduce a storage device's uncertain commit.
func TestGraphOrderedCancellationAndUnknownAfterCommitRecovery(t *testing.T) {
	for _, mode := range []string{"child-cancel", "root-shutdown"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db")
			m, err := Open(path, 1, 1024)
			if err != nil {
				t.Fatal(err)
			}
			r := safeapply.NewRoot()
			defer r.Cancel()
			ctx, cancel := r.WithCancel()
			defer cancel()
			value, err := types.EncodeGraphBatch(orderedBoundaryCommands(64))
			if err != nil {
				t.Fatal(err)
			}
			cause := errors.New("injected lost acknowledgement")
			calls := 0
			m.graph.afterCommitError = func() error {
				calls++
				if mode == "child-cancel" {
					cancel()
				} else {
					r.Cancel()
				}
				return errors.Join(cause, ctx.Err())
			}
			err = m.Apply(ctx, 1, value)
			if calls != 1 || !errors.Is(err, ErrGraphCommitUnknown) || !errors.Is(err, cause) || !errors.Is(err, context.Canceled) {
				t.Fatalf("calls=%d apply=%v", calls, err)
			}
			if _, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN count(n)`, nil); !errors.Is(err, ErrGraphCommitUnknown) {
				t.Fatalf("query while unknown=%v", err)
			}
			if _, _, err := m.GraphMutationReceipt(context.Background(), "request-0"); !errors.Is(err, ErrGraphCommitUnknown) {
				t.Fatalf("receipt while unknown=%v", err)
			}
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := Open(path, 1, 1024)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = reopened.Close() })
			if _, err := reopened.GraphQuery(context.Background(), `MATCH (n:Item) RETURN count(n)`, nil); !errors.Is(err, ErrGraphApplyPending) {
				t.Fatalf("query before replay=%v", err)
			}
			if err := reopened.Apply(context.Background(), 1, value); err != nil {
				t.Fatalf("replay=%v", err)
			}
			result, err := reopened.GraphQuery(context.Background(), `MATCH (n:Item) RETURN count(n)`, nil)
			if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(64) {
				t.Fatalf("rows=%v err=%v", result.Rows, err)
			}
			for _, id := range []string{"request-0", "request-31", "request-32", "request-63"} {
				receipt, found, err := reopened.GraphMutationReceipt(context.Background(), id)
				if err != nil || !found || receipt.Status != types.MutationCommitted {
					t.Fatalf("receipt %s=%+v found=%v err=%v", id, receipt, found, err)
				}
			}
		})
	}
}

// Run the deadlock reproducer in a subprocess so a regression cannot leak a
// blocked goroutine or hang the whole test suite.
func TestGraphReentrantContextApply(t *testing.T) {
	mode := os.Getenv("RHIZA_REENTRANT_CONTEXT_CASE")
	if mode == "" {
		for _, mode := range []string{"sequential", "ordered"} {
			t.Run(mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestGraphReentrantContextApply$")
				cmd.Env = append(os.Environ(), "RHIZA_REENTRANT_CONTEXT_CASE="+mode)
				out, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("%s: %v, context=%v, output=%s", mode, err, ctx.Err(), out)
				}
			})
		}
		return
	}
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	commands := []types.GraphCommand{
		{RequestID: "first", Cypher: `CREATE (:Item {id: 'first'})`},
		{RequestID: "second", Cypher: `CREATE (:Item {id: 'second'})`},
	}
	if mode == "sequential" {
		commands[0].Events = []types.GraphStreamEvent{{Stream: "events", Kind: "created", Payload: "first"}}
	}
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	err = m.Apply(newCancelAfterGraphCommitContext(m.graph.db), 1, value)
	if err != nil && err != context.Canceled {
		t.Fatal(err)
	}
}
