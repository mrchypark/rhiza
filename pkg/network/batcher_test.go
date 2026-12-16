package network

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestSQLBatcherIdleRequestUsesBoundedMicrobatchWindow(t *testing.T) {
	if wait := adaptiveWait(0, 1, 0); wait != maxAdaptiveLinger {
		t.Fatalf("idle batch wait=%v, want %v", wait, maxAdaptiveLinger)
	}
	proposed := make(chan []byte, 1)
	b := newSQLBatcher(func(_ context.Context, value []byte) (quepaxa.Slot, error) {
		proposed <- value
		return 1, nil
	}, func(context.Context, quepaxa.Slot) error { return nil })
	defer b.Close()

	done := make(chan error, 1)
	go func() {
		_, err := b.submit(context.Background(), types.SQLCommand{RequestID: "idle", SQL: "SELECT 1"})
		done <- err
	}()
	select {
	case value := <-proposed:
		commands, ok, err := types.DecodeSQLBatch(value)
		if err != nil || !ok || len(commands) != 1 || commands[0].RequestID != "idle" {
			t.Fatalf("decode batch: commands=%v ok=%v err=%v", commands, ok, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("idle request did not dispatch")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestObserveArrivalRateKeepsNewestTimestamp(t *testing.T) {
	start := time.Unix(1, 0)
	rate, last := observeArrivalRate(0, start, start.Add(time.Millisecond), 100)
	if rate != 100000 {
		t.Fatalf("initial rate=%v", rate)
	}
	for _, stamp := range []time.Time{last, start} {
		got, next := observeArrivalRate(rate, last, stamp, 500)
		if got != rate || !next.Equal(last) {
			t.Fatalf("non-increasing timestamp changed rate or baseline: %v %v", got, next)
		}
	}
	if got, _ := observeArrivalRate(rate, last, last.Add(idleRateReset-time.Nanosecond), 100); got == 0 {
		t.Fatal("reset before idle boundary")
	}
	idle := last.Add(idleRateReset)
	if got, next := observeArrivalRate(rate, last, idle, 100); got != 0 || !next.Equal(idle) {
		t.Fatalf("idle reset: %v %v", got, next)
	}
}

func TestSQLBatcherUsesEnqueueIntervalAcrossCarry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newSQLBatcher(func(context.Context, []byte) (quepaxa.Slot, error) {
			return 1, nil
		}, nil)
		defer b.Close()
		b.localMode = true // Always use the adaptive window, independent of worker completion.
		start := time.Now()
		var items []*batchItem
		for i, id := range []string{"a", "b"} {
			encoded, err := types.EncodeSQLBatchItem(types.SQLCommand{RequestID: id, SQL: "SELECT 1"})
			if err != nil {
				t.Fatal(err)
			}
			if i == 0 {
				b.valueLimit = b.baseSize + len(encoded) // The second command must carry.
			}
			item := &batchItem{
				ctx: t.Context(), requestID: id, encoded: encoded, reserved: len(encoded) + batchItemOverhead,
				enqueued: start.Add(-time.Millisecond + time.Duration(i)*time.Nanosecond), result: make(chan batchResult, 1),
			}
			if err := b.enqueue(item); err != nil {
				t.Fatal(err)
			}
			items = append(items, item)
		}
		// Both commands dequeue at the same virtual time, but their original
		// timestamps are distinct. The carry must retain its arrival interval.
		synctest.Wait()
		if len(items[0].result) != 1 || len(items[1].result) != 0 {
			t.Fatal("expected only the first command to dispatch immediately")
		}
		for _, item := range items {
			if result := <-item.result; result.err != nil {
				t.Fatal(result.err)
			}
		}
		if elapsed := time.Since(start); elapsed != minAdaptiveLinger {
			t.Fatalf("carry linger=%v, want %v", elapsed, minAdaptiveLinger)
		}
	})
}

func TestAdaptiveWaitBounds(t *testing.T) {
	if got := adaptiveWait(1<<40, 1, 0); got != minAdaptiveLinger {
		t.Fatalf("minimum wait=%v", got)
	}
	if got := adaptiveWait(1, 1, 0); got != maxAdaptiveLinger {
		t.Fatalf("maximum wait=%v", got)
	}
	if got := adaptiveWait(1, 1, maxOldestQueueAge); got != 0 {
		t.Fatalf("expired wait=%v", got)
	}
}

func TestSQLBatcherCloseStopsPendingWork(t *testing.T) {
	started := make(chan struct{})
	b := newSQLBatcher(func(ctx context.Context, _ []byte) (quepaxa.Slot, error) {
		close(started)
		<-ctx.Done()
		return 0, ctx.Err()
	}, func(context.Context, quepaxa.Slot) error { return nil })
	done := make(chan error, 1)
	go func() {
		_, err := b.submit(context.Background(), types.SQLCommand{RequestID: "pending", SQL: "SELECT 1"})
		done <- err
	}()
	<-started
	b.Close()
	if err := <-done; !errors.Is(err, ErrNotReady) {
		t.Fatalf("pending submit error=%v, want ErrNotReady", err)
	}
	if _, err := b.submit(context.Background(), types.SQLCommand{RequestID: "closed", SQL: "SELECT 1"}); !errors.Is(err, ErrNotReady) {
		t.Fatalf("closed submit error=%v, want ErrNotReady", err)
	}
}

// Read the worker result directly: submit can otherwise select the shutdown
// signal first and hide a misclassified worker cancellation.
func TestSQLBatcherShutdownWorkerResult(t *testing.T) {
	for _, slot := range []quepaxa.Slot{0, 7} {
		started := make(chan struct{})
		b := newSQLBatcher(func(ctx context.Context, _ []byte) (quepaxa.Slot, error) {
			close(started)
			<-ctx.Done()
			return slot, ctx.Err()
		}, nil)
		item := &batchItem{requestID: "pending", result: make(chan batchResult, 1)}
		b.inflight <- struct{}{}
		b.jobs <- batchJob{items: []*batchItem{item}}
		<-started
		b.Close()
		got := <-item.result
		var unknown *CommitUnknownError
		if !errors.Is(got.err, ErrNotReady) || !errors.As(got.err, &unknown) || unknown.RequestID != item.requestID || unknown.Slot != slot {
			t.Fatalf("slot %d: error=%v, want shutdown with original request and slot", slot, got.err)
		}
	}
}

func TestSQLBatcherReportsCommitUnknownAfterProposalStarts(t *testing.T) {
	b := newSQLBatcher(func(context.Context, []byte) (quepaxa.Slot, error) {
		return 7, quepaxa.ErrQuorumUnavailable
	}, func(context.Context, quepaxa.Slot) error { return nil })
	defer b.Close()

	requestID := "uncertain"
	_, err := b.submit(context.Background(), types.SQLCommand{RequestID: requestID, SQL: "INSERT INTO t VALUES (1)"})
	var unknown *CommitUnknownError
	if !errors.As(err, &unknown) || unknown.Slot != 7 || unknown.RequestID != requestID || unknown.RetryThroughSlot < 7 {
		t.Fatalf("commit unknown detail=%#v err=%v", unknown, err)
	}
}

func TestSQLBatcherCancellationAfterDispatchReportsCommitUnknown(t *testing.T) {
	started := make(chan struct{})
	release, unblock := newBatcherTestGate()
	b := newSQLBatcher(func(context.Context, []byte) (quepaxa.Slot, error) {
		close(started)
		<-release
		return 1, nil
	}, func(context.Context, quepaxa.Slot) error { return nil })
	defer func() { unblock(); b.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := b.submit(ctx, types.SQLCommand{RequestID: "canceled", SQL: "INSERT INTO t VALUES (1)"})
		done <- err
	}()
	<-started
	cancel()
	err := <-done
	var unknown *CommitUnknownError
	if !errors.As(err, &unknown) || unknown.Slot != 0 || unknown.RequestID != "canceled" || !errors.Is(err, context.Canceled) {
		t.Fatalf("commit unknown detail=%#v err=%v", unknown, err)
	}
	unblock()
}

// A fatal assertion must release a context-ignoring proposer before Close joins it.
func newBatcherTestGate() (chan struct{}, func()) {
	gate := make(chan struct{})
	var once sync.Once
	return gate, func() { once.Do(func() { close(gate) }) }
}

func TestSQLBatcherFatalAssertionReleasesGateBeforeClose(t *testing.T) {
	const marker = "RHIZA_BATCHER_FATAL_CLEANUP_CHILD"
	if os.Getenv(marker) == "1" {
		started := make(chan struct{})
		gate, unblock := newBatcherTestGate()
		b := newSQLBatcher(func(context.Context, []byte) (quepaxa.Slot, error) {
			close(started)
			<-gate
			return 1, nil
		}, nil)
		defer func() { unblock(); b.Close() }()
		go func() {
			_, _ = b.submit(context.Background(), types.SQLCommand{RequestID: "fatal-cleanup", SQL: "SELECT 1"})
		}()
		<-started
		t.Fatal("intentional gated assertion failure")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSQLBatcherFatalAssertionReleasesGateBeforeClose$")
	cmd.Env = append(os.Environ(), marker+"=1")
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("fatal assertion hung during cleanup: %v", ctx.Err())
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(string(output), "intentional gated assertion failure") {
		t.Fatalf("child did not preserve its assertion failure: error=%v output=%s", err, output)
	}
}

func TestSQLBatcherRejectsOversizedItemAtAdmission(t *testing.T) {
	b := newSQLBatcher(func(context.Context, []byte) (quepaxa.Slot, error) {
		t.Fatal("oversized item reached proposer")
		return 0, nil
	}, func(context.Context, quepaxa.Slot) error { return nil })
	defer b.Close()
	_, err := b.submit(context.Background(), types.SQLCommand{
		RequestID: "oversized", SQL: "INSERT INTO t VALUES (?)", Args: []any{make([]byte, quepaxa.MaxReplicatedValueBytes)},
	})
	if !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("error=%v, want ErrInvalidRequest", err)
	}
}

func TestBatchAssemblersMatchCanonicalJSON(t *testing.T) {
	commands := []types.SQLCommand{{RequestID: "a", SQL: "SELECT 1"}, {RequestID: "b", SQL: "SELECT 2"}}
	want, err := types.EncodeSQLBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	items := make([][]byte, len(commands))
	for i := range commands {
		items[i], err = types.EncodeSQLBatchItem(commands[i])
		if err != nil {
			t.Fatal(err)
		}
	}
	got := types.AssembleSQLBatch(items)
	if string(got) != string(want) {
		t.Fatalf("assembled=%q want=%q", got, want)
	}
}

func TestSQLBatcherCoalescesAgedBacklog(t *testing.T) {
	entered := make(chan struct{}, 64)
	release := make(chan struct{})
	sizes := make(chan int, 64)
	var slots atomic.Uint64
	batcher := newSQLBatcher(func(_ context.Context, value []byte) (quepaxa.Slot, error) {
		commands, ok, err := types.DecodeSQLBatch(value)
		if err != nil || !ok {
			return 0, errors.New("invalid SQL batch")
		}
		sizes <- len(commands)
		entered <- struct{}{}
		<-release
		return quepaxa.Slot(slots.Add(1)), nil
	}, nil)
	released := false
	defer func() {
		if !released {
			close(release)
		}
		batcher.Close()
	}()

	done := make(chan error, maxInflightBatches)
	submit := func(id int) {
		_, err := batcher.submit(context.Background(), types.SQLCommand{RequestID: strconv.Itoa(id), SQL: "INSERT INTO bench(value) VALUES (1)"})
		done <- err
	}
	for i := range maxInflightBatches {
		go submit(i)
		<-entered
	}
	backlog := make([]*batchItem, 0, maxMutationBatch)
	batcher.budgetMu.Lock()
	for i := range maxMutationBatch {
		id := strconv.Itoa(maxInflightBatches + i)
		encoded, err := types.EncodeSQLBatchItem(types.SQLCommand{RequestID: id, SQL: "INSERT INTO bench(value) VALUES (1)"})
		if err != nil {
			batcher.budgetMu.Unlock()
			t.Fatal(err)
		}
		item := &batchItem{
			ctx: context.Background(), requestID: id, encoded: encoded,
			reserved: len(encoded) + batchItemOverhead, enqueued: time.Now().Add(-maxOldestQueueAge - time.Millisecond), result: make(chan batchResult, 1),
		}
		batcher.queuedN++
		batcher.queuedByte += item.reserved
		batcher.input <- item
		backlog = append(backlog, item)
	}
	batcher.budgetMu.Unlock()
	close(release)
	released = true
	for range maxInflightBatches {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	for _, item := range backlog {
		if result := <-item.result; result.err != nil {
			t.Fatal(result.err)
		}
	}
	close(sizes)
	maxSize := 0
	for size := range sizes {
		if size > maxSize {
			maxSize = size
		}
	}
	if maxSize != maxMutationBatch {
		t.Fatalf("largest batch=%d, want %d", maxSize, maxMutationBatch)
	}
}

func BenchmarkSQLBatcherParallel(b *testing.B) {
	for _, parallelism := range []int{2, 32} {
		b.Run("c"+strconv.Itoa(parallelism*runtime.GOMAXPROCS(0)), func(b *testing.B) {
			var batches atomic.Uint64
			var batchSizes [maxMutationBatch + 1]atomic.Uint64
			batcher := newSQLBatcher(func(_ context.Context, value []byte) (quepaxa.Slot, error) {
				commands, ok, err := types.DecodeSQLBatch(value)
				if err != nil || !ok || len(commands) == 0 {
					b.Fatalf("decode batch: commands=%d ok=%v err=%v", len(commands), ok, err)
				}
				batchSizes[len(commands)].Add(1)
				time.Sleep(5 * time.Millisecond)
				return quepaxa.Slot(batches.Add(1)), nil
			}, nil)
			defer batcher.Close()
			var sequence atomic.Uint64
			b.SetParallelism(parallelism)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					id := strconv.FormatUint(sequence.Add(1), 10)
					if _, err := batcher.submit(context.Background(), types.SQLCommand{RequestID: id, SQL: "INSERT INTO bench(value) VALUES (1)"}); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.StopTimer()
			if count := batches.Load(); count != 0 {
				b.ReportMetric(float64(b.N)/float64(count), "commands/batch")
				middle := (count + 1) / 2
				var cumulative uint64
				for size := 1; size <= maxMutationBatch; size++ {
					cumulative += batchSizes[size].Load()
					if cumulative >= middle {
						b.ReportMetric(float64(size), "p50-commands/batch")
						break
					}
				}
			}
		})
	}
}

func TestSQLFirstWaveOverlappingReceiptLookups(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		values := make(chan []byte, 2)
		b := newSQLBatcher(func(_ context.Context, v []byte) (quepaxa.Slot, error) {
			values <- v
			return 1, nil
		}, nil)
		defer b.Close()
		b.participants.Add(2)
		done := make(chan error, 2)
		submit := func(id string) {
			_, err := b.submit(t.Context(), types.SQLCommand{RequestID: id, SQL: "SELECT 1"})
			done <- err
		}
		go submit("first")
		synctest.Wait()
		if len(values) != 0 {
			t.Fatal("first caller dispatched before concurrent receipt lookup could join")
		}
		go submit("second")
		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		if cmds, ok, err := types.DecodeSQLBatch(<-values); !ok || err != nil || len(cmds) != 2 {
			t.Fatalf("expected one two-command proposal: %v, %v", cmds, err)
		}
	})
}

func TestIdleMutationDispatchWithoutLinger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		propose := func(context.Context, []byte) (quepaxa.Slot, error) { return 1, nil }
		checkIdleDispatch(t, newSQLBatcher(propose, nil), types.SQLCommand{RequestID: "sql", SQL: "SELECT 1"})
		kv := types.KVCommand{RequestID: "kv", Operation: "put", Key: "k"}
		checkIdleDispatch(t, newKVBatcher(propose, nil), kv)
		checkIdleDispatch(t, newManagedKVBatcher(propose, nil), kv)
		graph := types.GraphCommand{RequestID: "graph", Cypher: "CREATE (:Item)"}
		checkIdleDispatch(t, newGraphBatcher(propose, nil), graph)
		checkIdleDispatch(t, newManagedGraphBatcher(propose, nil), graph)
	})
}

func checkIdleDispatch[T any](t *testing.T, b *mutationBatcher[T], command T) {
	t.Helper()
	defer b.Close()
	start := time.Now()
	slot, err := b.submit(context.Background(), command)
	if err != nil || slot != 1 || !time.Now().Equal(start) {
		t.Fatalf("%T: slot=%d err=%v virtual delay=%v", command, slot, err, time.Since(start))
	}
}

func TestBusyMutationCoalescesSuccessiveWaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		values := make(chan []byte, 10)
		release := make(chan struct{})
		b := newSQLBatcher(func(_ context.Context, v []byte) (quepaxa.Slot, error) {
			values <- v
			<-release
			return 1, nil
		}, nil)
		defer b.Close()
		done := make(chan error, 10)
		submit := func(id string) {
			_, err := b.submit(context.Background(), types.SQLCommand{RequestID: id, SQL: "SELECT 1"})
			done <- err
		}
		check := func(ids ...string) {
			t.Helper()
			cmds, ok, err := types.DecodeSQLBatch(<-values)
			if !ok || err != nil || len(cmds) != len(ids) {
				t.Fatalf("want %v, batch=%v err=%v", ids, cmds, err)
			}
			for i, id := range ids {
				if cmds[i].RequestID != id {
					t.Fatalf("want %v, batch=%v", ids, cmds)
				}
			}
		}
		// The first arrival overlaps a proposal that completes before its peers arrive.
		go submit("busy")
		check("busy")
		time.Sleep(idleRateReset)
		go submit("a")
		synctest.Wait()
		close(release)
		synctest.Wait()
		for _, wave := range [][]string{{"a", "b", "c"}, {"d", "e", "f"}} {
			if wave[0] == "d" {
				// No in-flight proposal: only the preceding burst signals demand.
				go submit("d")
				synctest.Wait()
			}
			for _, id := range wave[1:] {
				time.Sleep(maxAdaptiveLinger * 3 / 4)
				go submit(id)
				synctest.Wait()
			}
			check(wave...)
			synctest.Wait()
		}
		time.Sleep(idleRateReset)
		start := time.Now()
		go submit("idle")
		check("idle")
		if !time.Now().Equal(start) {
			t.Error("burst linger survived idle reset")
		}
		for range 8 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
	})
}

func TestLocalMutationRetainsRollingWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		values := make(chan []byte, 2)
		b := newSQLBatcher(func(_ context.Context, v []byte) (quepaxa.Slot, error) {
			values <- v
			return 1, nil
		}, nil)
		b.localMode = true
		defer b.Close()
		done := make(chan error, 2)
		submit := func(id string) {
			_, err := b.submit(context.Background(), types.SQLCommand{RequestID: id, SQL: "SELECT 1"})
			done <- err
		}
		go submit("a")
		synctest.Wait()
		time.Sleep(maxAdaptiveLinger / 2)
		go submit("b")
		synctest.Wait()
		time.Sleep(maxAdaptiveLinger / 2)
		synctest.Wait()
		if len(values) != 0 {
			t.Error("Local did not renew the linger window")
		}
		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		cmds, ok, err := types.DecodeSQLBatch(<-values)
		if !ok || err != nil || len(cmds) != 2 {
			t.Fatalf("batch=%v err=%v", cmds, err)
		}
	})
}

type pausedAdmissionContext struct {
	context.Context
	entered, resume chan struct{}
	once            sync.Once
}

func (c *pausedAdmissionContext) Done() <-chan struct{} {
	c.once.Do(func() {
		close(c.entered)
		<-c.resume
	})
	return c.Context.Done()
}

func TestMutationAdmissionDuringClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newSQLBatcher(nil, nil)
		ctx := &pausedAdmissionContext{Context: context.Background(), entered: make(chan struct{}), resume: make(chan struct{})}
		var released atomic.Int32
		lease := &mutationLease{release: func() { released.Add(1) }}
		done := make(chan error, 1)
		go func() {
			_, err := b.submit(ctx, types.SQLCommand{RequestID: "late", SQL: "SELECT 1"}, lease)
			done <- err
		}()
		<-ctx.entered // Lease transferred, send not yet selected.
		b.Close()
		close(ctx.resume)
		if err := <-done; err != ErrNotReady {
			t.Fatalf("late admission: %v", err)
		}
		if released.Load() != 1 || len(b.input) != 0 || b.queuedN != 0 || b.queuedByte != 0 {
			t.Fatalf("released=%d buffered=%d queued=%d bytes=%d", released.Load(), len(b.input), b.queuedN, b.queuedByte)
		}
	})
}

func TestMutationAdmissionFullDoesNotBlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &mutationBatcher[int]{input: make(chan *batchItem, 1)}
		b.input <- &batchItem{}
		if err := b.enqueue(&batchItem{ctx: context.Background(), reserved: 1}); err != ErrOverloaded || b.queuedN != 0 || b.queuedByte != 0 {
			t.Fatalf("full admission: err=%v queued=%d bytes=%d", err, b.queuedN, b.queuedByte)
		}
	})
}

func TestBeforeAckBatchOverlap(t *testing.T) {
	for _, mode := range []string{"waiting", "entering", "guarded-async", "failure"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &Server{}
				start := make(chan struct{})
				release := make(chan struct{})
				batches := make(chan []byte, 4)
				var slots atomic.Uint64
				b := newSQLBatcher(func(ctx context.Context, value []byte) (quepaxa.Slot, error) {
					slot := quepaxa.Slot(slots.Add(1))
					batches <- value
					select {
					case <-start:
					case <-ctx.Done():
						return slot, ctx.Err()
					}
					batch, _ := ctx.(publishingBatchContext)
					return slot, s.waitBatchDurable(ctx, slot, batch.hint)
				}, nil)
				defer b.Close()
				s.sqlBatcher = b
				s.SetDurabilityBarrier(func(ctx context.Context, slot quepaxa.Slot) error {
					select {
					case <-release:
						if mode == "failure" && slot == 1 {
							return errors.New("archive unavailable")
						}
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				})
				if mode != "guarded-async" {
					s.EnableBeforeAckBatchOverlap()
				}
				done := make(chan error, 10)
				submit := func(id string) {
					go func() {
						_, err := b.submit(t.Context(), types.SQLCommand{RequestID: id, SQL: "SELECT 1"})
						done <- err
					}()
					synctest.Wait()
				}
				submit("first")
				<-batches
				if mode != "entering" {
					close(start)
				}
				for _, id := range []string{"a", "b", "c"} {
					submit(id)
				}
				time.Sleep(2 * maxAdaptiveLinger)
				synctest.Wait()
				if len(batches) != 0 {
					t.Fatal("small follow-up dispatched")
				}
				submit("d")
				if mode == "entering" {
					close(start)
				}
				time.Sleep(2 * maxAdaptiveLinger)
				synctest.Wait()
				if mode == "guarded-async" {
					if len(batches) != 0 {
						t.Fatal("unrelated barrier enabled overlap")
					}
					close(release)
					for range 5 {
						if err := <-done; err != nil {
							t.Fatal(err)
						}
					}
					return
				}
				if len(batches) != 1 || len(b.inflight) != 2 {
					t.Fatal("expected one overlapping proposal with both workers charged")
				}
				if cmds, ok, err := types.DecodeSQLBatch(<-batches); err != nil || !ok || len(cmds) != 4 {
					t.Fatalf("second batch: %v, %v", cmds, err)
				}
				for _, id := range []string{"e", "f", "g", "h"} {
					submit(id)
				}
				time.Sleep(2 * maxAdaptiveLinger)
				synctest.Wait()
				if len(batches) != 0 || len(done) != 0 {
					t.Fatal("third wave accelerated or premature ACK")
				}
				close(release)
				unknown := 0
				for range 9 {
					if err := <-done; errors.Is(err, ErrCommitUnknown) {
						unknown++
					} else if err != nil {
						t.Fatal(err)
					}
				}
				if mode == "failure" && unknown != 1 || mode != "failure" && unknown != 0 {
					t.Fatalf("unexpected unknown count %d", unknown)
				}
			})
		})
	}
}

func TestMutationCompletionWait(t *testing.T) {
	for _, scenario := range []string{"settle", "stalled", "shutdown", "canceled", "sustained"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				values := make(chan []byte, 8)
				release := make(chan struct{})
				b := newSQLBatcher(func(ctx context.Context, value []byte) (quepaxa.Slot, error) {
					values <- value
					select {
					case <-release:
						return 1, nil
					case <-ctx.Done():
						return 0, ctx.Err()
					}
				}, nil)
				defer b.Close()
				var released atomic.Int32
				submit := func(ctx context.Context, id string) <-chan error {
					done := make(chan error, 1)
					lease := &mutationLease{release: func() { released.Add(1) }}
					go func() {
						_, err := b.submit(ctx, types.SQLCommand{RequestID: id, SQL: "SELECT 1"}, lease)
						done <- err
					}()
					synctest.Wait()
					return done
				}
				ctx := context.Background()
				submit(ctx, "blocked")
				<-values
				// Incidental overlap must not wait for a stalled worker.
				start := time.Now()
				submit(ctx, "incidental")
				<-values
				if time.Since(start) > maxAdaptiveLinger {
					t.Fatal("incidental overlap waited for completion")
				}

				start = time.Now()
				submit(ctx, "a")
				if scenario != "canceled" {
					submit(ctx, "b")
				}
				cancelCtx, cancel := context.WithCancel(ctx)
				canceled := submit(cancelCtx, "canceled")
				cancel()
				if err := <-canceled; !errors.Is(err, ErrCommitUnknown) {
					t.Fatalf("queued cancellation: %v", err)
				}
				time.Sleep(3 * maxAdaptiveLinger)
				synctest.Wait()
				if len(values) != 0 || released.Load() != 0 {
					t.Fatal("premature dispatch or lease release")
				}
				want := 2
				switch scenario {
				case "canceled":
					want = 1
				case "shutdown":
					b.Close()
					if len(values) != 0 || released.Load() != 5 {
						t.Fatal("shutdown dispatched pending work or leaked leases")
					}
					return
				case "settle":
					// Leave the second worker blocked. One completion must
					// suffice, with time left for a newly awakened writer.
					release <- struct{}{}
					synctest.Wait()
					time.Sleep(minAdaptiveLinger / 2)
					submit(ctx, "c")
					want++
				}
				cmds, ok, err := types.DecodeSQLBatch(<-values)
				if !ok || err != nil || len(cmds) != want {
					t.Fatalf("batch=%v err=%v", cmds, err)
				}
				for i, cmd := range cmds {
					if cmd.RequestID != []string{"a", "b", "c"}[i] {
						t.Fatalf("batch=%v", cmds)
					}
				}
				elapsed := time.Since(start)
				if scenario == "stalled" && elapsed != maxOldestQueueAge {
					t.Fatalf("stalled wait=%v", elapsed)
				}
				if scenario == "settle" && elapsed > 5*maxAdaptiveLinger {
					t.Fatalf("waited beyond one completion: %v", elapsed)
				}
				switch scenario {
				case "stalled", "canceled", "sustained":
					if scenario == "stalled" {
						time.Sleep(idleRateReset + time.Millisecond)
					}
					start = time.Now()
					submit(ctx, "singleton")
					<-values
					delay := time.Since(start)
					if scenario == "sustained" {
						if delay != maxOldestQueueAge {
							t.Fatalf("lost sustained grouping: %v", delay)
						}
					} else if delay > maxAdaptiveLinger {
						t.Fatalf("stale burst delayed singleton: %v", delay)
					}
					want++
				}
				close(release)
				synctest.Wait()
				if released.Load() != int32(want+3) {
					t.Fatal("lease leak")
				}
			})
		})
	}
}
