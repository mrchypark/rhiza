package network

import (
	"context"
	"encoding/hex"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestClusteredAsyncServerEliminatesFsync2AndPipelinesBatches(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("no-fsync2-in-async-vs-before-ack", func(t *testing.T) {
		_, _, asyncServers, _, asyncWALs, _, _ := newTestQUICPeerCluster(t, 3)
		for _, srv := range asyncServers {
			srv.SetDurabilityMode(types.ObjectStoreDurabilityAsync)
		}
		// Snapshot WAL sync counts before DDL so an in-flight DDL Record RPC
		// arriving late on the third voter cannot cross the measurement window.
		n1Before := asyncWALs["n1"].SyncCount()
		n2Before := asyncWALs["n2"].SyncCount()
		n3Before := asyncWALs["n3"].SyncCount()

		if _, err := asyncServers["n1"].Execute(ctx, ExecuteRequest{
			RequestID: "async-ddl",
			SQL:       "CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT)",
		}); err != nil {
			t.Fatal(err)
		}

		// Measure sequential steady-state SQL writes on proposer n1 and learners n2, n3.
		const nWrites = 5
		const totalSlots = 1 + nWrites
		for i := 1; i <= nWrites; i++ {
			if _, err := asyncServers["n1"].Execute(ctx, ExecuteRequest{
				RequestID: fmt.Sprintf("async-seq-%d", i),
				SQL:       "INSERT INTO items(id, v) VALUES (?, ?)",
				Args:      []any{int64(i), "ok"},
			}); err != nil {
				t.Fatalf("async Execute %d: %v", i, err)
			}
		}

		// Each slot does at most 1 sync in Record (fsync #1) on proposer and recorders;
		// EnsureLoggedThrough in applyDecisions and async OperationLearned must add 0 fsync #2.
		n1Syncs := asyncWALs["n1"].SyncCount() - n1Before
		n2Syncs := asyncWALs["n2"].SyncCount() - n2Before
		n3Syncs := asyncWALs["n3"].SyncCount() - n3Before
		if n1Syncs > totalSlots {
			t.Fatalf("proposer async WAL syncs=%d for %d slots, expected <= %d (fsync #2 should be eliminated)", n1Syncs, totalSlots, totalSlots)
		}
		if n2Syncs > totalSlots || n3Syncs > totalSlots {
			t.Fatalf("learner async WAL syncs n2=%d n3=%d for %d slots, expected <= %d (no fsync #2)", n2Syncs, n3Syncs, totalSlots, totalSlots)
		}

		// Contrast with BeforeAck mode on the same cluster topology: EnsureDurableThrough adds fsync #2!
		_, _, baServers, _, baWALs, _, _ := newTestQUICPeerCluster(t, 3)
		for _, srv := range baServers {
			srv.SetDurabilityMode(types.ObjectStoreDurabilityBeforeAck)
			srv.SetDurabilityBarrier(func(context.Context, quepaxa.Slot) error { return nil })
		}
		if _, err := baServers["n1"].Execute(ctx, ExecuteRequest{
			RequestID: "ba-ddl",
			SQL:       "CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT)",
		}); err != nil {
			t.Fatal(err)
		}
		baN1Before := baWALs["n1"].SyncCount()
		for i := 1; i <= nWrites; i++ {
			if _, err := baServers["n1"].Execute(ctx, ExecuteRequest{
				RequestID: fmt.Sprintf("ba-seq-%d", i),
				SQL:       "INSERT INTO items(id, v) VALUES (?, ?)",
				Args:      []any{int64(i), "ba"},
			}); err != nil {
				t.Fatalf("before-ack Execute %d: %v", i, err)
			}
		}
		// BeforeAck adds fsync #2 via EnsureDurableThrough; qlog WAL group commit
		// may coalesce an occasional OperationLearned sync with the next slot's
		// Record sync, so require strictly more than 1 sync per slot.
		baN1Syncs := baWALs["n1"].SyncCount() - baN1Before
		if baN1Syncs <= nWrites {
			t.Fatalf("before-ack proposer WAL syncs=%d for %d slots, expected > %d (fsync #1 + fsync #2)", baN1Syncs, nWrites, nWrites)
		}
	})

	t.Run("server-execute-pipelines-multiple-batches", func(t *testing.T) {
		_, _, servers, _, _, _, _ := newTestQUICPeerCluster(t, 3)
		srv := servers["n1"]
		srv.SetDurabilityMode(types.ObjectStoreDurabilityAsync)
		if _, err := srv.Execute(ctx, ExecuteRequest{
			RequestID: "pipe-ddl",
			SQL:       "CREATE TABLE pipe(id INTEGER PRIMARY KEY)",
		}); err != nil {
			t.Fatal(err)
		}

		origPropose := srv.sqlBatcher.propose
		var active atomic.Int32
		var peak atomic.Int32
		const wantConcurrent = 4
		reached := make(chan struct{})
		release := make(chan struct{})
		srv.sqlBatcher.propose = func(pCtx context.Context, val []byte) (quepaxa.Slot, error) {
			cur := active.Add(1)
			for {
				p := peak.Load()
				if cur <= p || peak.CompareAndSwap(p, cur) {
					break
				}
			}
			if cur >= wantConcurrent {
				select {
				case <-reached:
				default:
					close(reached)
				}
			}
			select {
			case <-release:
			case <-pCtx.Done():
				active.Add(-1)
				return 0, pCtx.Err()
			}
			defer active.Add(-1)
			return origPropose(pCtx, val)
		}

		const writers = 6
		var wg sync.WaitGroup
		errs := make(chan error, writers)
		for i := range writers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, err := srv.Execute(ctx, ExecuteRequest{
					RequestID: fmt.Sprintf("pipe-%d", idx),
					SQL:       "INSERT INTO pipe(id) VALUES (?)",
					Args:      []any{int64(idx + 1)},
				})
				errs <- err
			}(i)
			time.Sleep(500 * time.Microsecond)
		}

		select {
		case <-reached:
		case <-time.After(5 * time.Second):
			close(release)
			t.Fatalf("async Server.Execute did not pipeline >= %d concurrent batches; peak=%d", wantConcurrent, peak.Load())
		}
		close(release)
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("pipelined Execute failed: %v", err)
			}
		}
	})
}

func TestServerSQLEntrySingleEncodingPass(t *testing.T) {
	ctx := context.Background()
	core := mustCore(t, "n1", []quepaxa.Member{{ID: "n1"}}, nil, nil)
	mat, err := materializer.Open(t.TempDir()+"/state.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer mat.Close()
	srv := NewServer(core, mat, "cluster", true, nil)
	defer srv.Close()
	srv.SetDurabilityBarrier(func(context.Context, quepaxa.Slot) error { return nil })

	var batcherEncodeCalls atomic.Int64
	origEncode := srv.sqlBatcher.encodeItem
	srv.sqlBatcher.encodeItem = func(cmd types.SQLCommand) ([]byte, error) {
		batcherEncodeCalls.Add(1)
		return origEncode(cmd)
	}

	if _, err := srv.Execute(ctx, ExecuteRequest{
		RequestID: "enc-ddl",
		SQL:       "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Execute(ctx, ExecuteRequest{
		RequestID: "enc-ins",
		SQL:       "INSERT INTO t VALUES (?, ?)",
		Args:      []any{int64(1), "a"},
	}); err != nil {
		t.Fatal(err)
	}
	retResp, err := srv.ExecuteReturning(ctx, ExecuteRequest{
		RequestID: "enc-ret",
		SQL:       "INSERT INTO t VALUES (?, ?) RETURNING id, v",
		Args:      []any{int64(2), "b"},
	})
	if err != nil || len(retResp.Statements) != 1 || len(retResp.Statements[0].Rows) != 1 {
		t.Fatalf("ExecuteReturning resp=%+v err=%v", retResp, err)
	}
	migStmts := []types.SQLStatement{{SQL: "CREATE TABLE m(id INTEGER PRIMARY KEY)"}}
	migSum := types.MigrationChecksum(types.Migration{Version: 1, Name: "v1", Statements: migStmts})
	if _, err := srv.Migrate(ctx, MigrationRequest{
		RequestID:  "enc-mig",
		Version:    1,
		Name:       "v1",
		Checksum:   hex.EncodeToString(migSum[:]),
		Statements: migStmts,
	}); err != nil {
		t.Fatal(err)
	}

	if got := batcherEncodeCalls.Load(); got != 0 {
		t.Fatalf("sqlBatcher.encodeItem invoked %d times on SQL entry paths (expected 0; single-pass encodeSQLCommandWithFingerprint must be used)", got)
	}
}
