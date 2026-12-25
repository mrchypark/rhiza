package network

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

type latencyBucket struct {
	objstore.Bucket
	putDelay  time.Duration
	headDelay time.Duration
	getDelay  time.Duration
	puts      atomic.Int64
	heads     atomic.Int64
	gets      atomic.Int64
}

func (b *latencyBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	b.puts.Add(1)
	if b.putDelay > 0 {
		t := time.NewTimer(b.putDelay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		}
	}
	return b.Bucket.Upload(ctx, name, r, opts...)
}

func (b *latencyBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	b.heads.Add(1)
	if b.headDelay > 0 {
		t := time.NewTimer(b.headDelay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return objstore.ObjectAttributes{}, ctx.Err()
		}
	}
	return b.Bucket.Attributes(ctx, name)
}

func (b *latencyBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	b.gets.Add(1)
	if b.getDelay > 0 {
		t := time.NewTimer(b.getDelay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		}
	}
	return b.Bucket.Get(ctx, name)
}

func TestBeforeAckMultiBatchEpochPipelining(t *testing.T) {
	s := &Server{}
	release := make(chan struct{})
	var inflight atomic.Int32
	var peak atomic.Int32
	var slots atomic.Uint64

	b := newSQLBatcher(func(ctx context.Context, value []byte) (quepaxa.Slot, error) {
		slot := quepaxa.Slot(slots.Add(1))
		cur := inflight.Add(1)
		for {
			prev := peak.Load()
			if cur <= prev || peak.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inflight.Add(-1)
		batch, _ := ctx.(publishingBatchContext)
		return slot, s.waitBatchDurable(ctx, slot, batch.hint)
	}, nil)
	defer b.Close()
	s.sqlBatcher = b
	s.SetDurabilityBarrier(func(ctx context.Context, slot quepaxa.Slot) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	s.EnableBeforeAckBatchOverlap()

	// Submit 512 concurrent writers so multiple batches pipeline during the
	// blocked durability barrier instead of stalling at 2 in-flight batches.
	const total = 512
	var wg sync.WaitGroup
	errs := make(chan error, total)
	for i := range total {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			_, err := b.submit(t.Context(), types.SQLCommand{
				RequestID: "epoch-" + strconv.Itoa(id),
				SQL:       "SELECT 1",
			})
			errs <- err
		}(i)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && peak.Load() < 4 {
		time.Sleep(2 * time.Millisecond)
	}
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("submit failed: %v", err)
		}
	}
	if peak.Load() < 4 {
		t.Fatalf("before-ack batcher did not pipeline >=4 concurrent batches during barrier; peak=%d", peak.Load())
	}
}

func BenchmarkBeforeAckHighConcurrency(b *testing.B) {
	for _, concurrency := range []int{16, 64, 256, 512} {
		b.Run(fmt.Sprintf("c%d", concurrency), func(b *testing.B) {
			ctx := context.Background()
			cluster := newInMemoryThreePeerCluster(b, false)
			cluster.transport.benchmarkQuorum = true
			server := cluster.servers["n1"]

			if _, err := server.Execute(ctx, ExecuteRequest{
				RequestID: "init-schema",
				SQL:       "CREATE TABLE items (id TEXT PRIMARY KEY, v INT)",
			}); err != nil {
				b.Fatal(err)
			}

			rawBucket := objstore.NewInMemBucket()
			b.Cleanup(func() { _ = rawBucket.Close() })

			lb := &latencyBucket{
				Bucket:    rawBucket,
				putDelay:  10 * time.Millisecond,
				headDelay: 10 * time.Millisecond,
				getDelay:  10 * time.Millisecond,
			}
			archive, err := recovery.NewAppendOnlyManager(lb, "before-ack-bench/archive", 1)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(archive.Close)
			if err := archive.SyncThrough(ctx, cluster.cores["n1"], cluster.cores["n1"].Tip()); err != nil {
				b.Fatal(err)
			}

			server.SetDurabilityBarrier(func(barrierCtx context.Context, slot quepaxa.Slot) error {
				walDone := make(chan error, 1)
				go func() {
					walDone <- cluster.cores["n1"].EnsureDurable(slot)
				}()
				archErr := archive.SyncThrough(barrierCtx, cluster.cores["n1"], slot)
				walErr := <-walDone
				if archErr != nil {
					return archErr
				}
				return walErr
			})
			server.EnableBeforeAckBatchOverlap()

			lb.puts.Store(0)
			lb.heads.Store(0)
			lb.gets.Store(0)

			var seq atomic.Uint64
			var latMu sync.Mutex
			latencies := make([]time.Duration, 0, b.N)

			b.SetParallelism(concurrency / max(1, 8))
			if concurrency < 8 {
				b.SetParallelism(1)
			}
			start := time.Now()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				local := make([]time.Duration, 0, 64)
				for pb.Next() {
					id := seq.Add(1)
					t0 := time.Now()
					_, err := server.Execute(ctx, ExecuteRequest{
						RequestID: "req-" + strconv.FormatUint(id, 10),
						SQL:       "INSERT INTO items(id, v) VALUES(?, ?)",
						Args:      []any{"k-" + strconv.FormatUint(id, 10), int64(id)},
					})
					if err != nil {
						b.Error(err)
						return
					}
					local = append(local, time.Since(t0))
				}
				latMu.Lock()
				latencies = append(latencies, local...)
				latMu.Unlock()
			})
			elapsed := time.Since(start)
			b.StopTimer()

			n := float64(b.N)
			puts := float64(lb.puts.Load())
			b.ReportMetric(n/elapsed.Seconds(), "ops/s")
			b.ReportMetric(puts/n, "s3-puts/op")
			b.ReportMetric(float64(lb.heads.Load())/n, "s3-heads/op")
			b.ReportMetric(float64(lb.gets.Load())/n, "s3-gets/op")
			if puts > 0 {
				b.ReportMetric(n/puts, "ops/s3-put")
			}
			if len(latencies) > 0 {
				slices.Sort(latencies)
				p50 := latencies[len(latencies)/2]
				p99 := latencies[(len(latencies)*99)/100]
				b.ReportMetric(float64(p50)/float64(time.Millisecond), "p50-ms")
				b.ReportMetric(float64(p99)/float64(time.Millisecond), "p99-ms")
			}
		})
	}
}
