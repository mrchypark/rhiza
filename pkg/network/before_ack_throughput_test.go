package network

import (
	"bytes"
	"context"
	"errors"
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

var errSimCASConflict = errors.New("simulated s3 precondition failed")

type casObject struct {
	data []byte
	etag string
}

// casLatencyBucket simulates an S3/GCS bucket with real conditional writes
// (IfNotExists / IfMatch), strong ETag responses, and configurable network RTT.
type casLatencyBucket struct {
	objstore.Bucket
	putDelay  time.Duration
	headDelay time.Duration
	getDelay  time.Duration

	mu      sync.Mutex
	objects map[string]casObject
	seq     uint64

	puts  atomic.Int64
	heads atomic.Int64
	gets  atomic.Int64
}

func newCASLatencyBucket(rtt time.Duration) *casLatencyBucket {
	return &casLatencyBucket{
		Bucket:    objstore.NewInMemBucket(),
		putDelay:  rtt,
		headDelay: rtt,
		getDelay:  rtt,
		objects:   make(map[string]casObject),
	}
}

func (b *casLatencyBucket) SupportedObjectUploadOptions() []objstore.ObjectUploadOptionType {
	return []objstore.ObjectUploadOptionType{objstore.IfNotExists, objstore.IfMatch}
}

func (b *casLatencyBucket) IsConditionNotMetErr(err error) bool {
	return errors.Is(err, errSimCASConflict)
}

func (b *casLatencyBucket) IsObjNotFoundErr(err error) bool {
	return errors.Is(err, errSimNotFound) || b.Bucket.IsObjNotFoundErr(err)
}

var errSimNotFound = errors.New("simulated object not found")

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		t.Stop()
		return ctx.Err()
	}
}

func (b *casLatencyBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	b.puts.Add(1)
	if err := sleepCtx(ctx, b.putDelay); err != nil {
		return err
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	cfg := objstore.ApplyObjectUploadOptions(opts...)
	b.mu.Lock()
	existing, exists := b.objects[name]
	if cfg.IfNotExists && exists {
		b.mu.Unlock()
		return errSimCASConflict
	}
	if cfg.Condition != nil && (!exists || existing.etag != cfg.Condition.Value) {
		b.mu.Unlock()
		return errSimCASConflict
	}
	b.seq++
	etag := fmt.Sprintf("\"etag-%d\"", b.seq)
	b.objects[name] = casObject{data: data, etag: etag}
	b.mu.Unlock()
	return nil
}

func (b *casLatencyBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	b.heads.Add(1)
	if err := sleepCtx(ctx, b.headDelay); err != nil {
		return objstore.ObjectAttributes{}, err
	}
	b.mu.Lock()
	obj, exists := b.objects[name]
	b.mu.Unlock()
	if !exists {
		return objstore.ObjectAttributes{}, errSimNotFound
	}
	return objstore.ObjectAttributes{
		Size:         int64(len(obj.data)),
		LastModified: time.Now(),
		Version:      &objstore.ObjectVersion{Type: objstore.ETag, Value: obj.etag},
	}, nil
}

func (b *casLatencyBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	b.gets.Add(1)
	if err := sleepCtx(ctx, b.getDelay); err != nil {
		return nil, err
	}
	b.mu.Lock()
	obj, exists := b.objects[name]
	b.mu.Unlock()
	if !exists {
		return nil, errSimNotFound
	}
	return io.NopCloser(bytes.NewReader(obj.data)), nil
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

	// Submit 1024 concurrent writers so many batches pipeline during the
	// blocked durability barrier instead of stalling at 2 in-flight batches.
	const total = 1024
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
	for time.Now().Before(deadline) && peak.Load() < 8 {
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
	if peak.Load() < 8 {
		t.Fatalf("before-ack batcher did not pipeline >=8 concurrent batches during barrier; peak=%d", peak.Load())
	}
}

func BenchmarkBeforeAckHighConcurrency(b *testing.B) {
	for _, concurrency := range []int{1, 16, 64, 256, 1024, 2048} {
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

			lb := newCASLatencyBucket(10 * time.Millisecond)
			b.Cleanup(func() { _ = lb.Close() })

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
				return errors.Join(archErr, walErr)
			})
			server.EnableBeforeAckBatchOverlap()

			lb.puts.Store(0)
			lb.heads.Store(0)
			lb.gets.Store(0)

			var seq atomic.Uint64
			var latMu sync.Mutex
			latencies := make([]time.Duration, 0, b.N)

			if concurrency == 1 {
				start := time.Now()
				b.ResetTimer()
				for range b.N {
					id := seq.Add(1)
					t0 := time.Now()
					_, err := server.Execute(ctx, ExecuteRequest{
						RequestID: "req-" + strconv.FormatUint(id, 10),
						SQL:       "INSERT INTO items(id, v) VALUES(?, ?)",
						Args:      []any{"k-" + strconv.FormatUint(id, 10), int64(id)},
					})
					if err != nil {
						b.Fatal(err)
					}
					latencies = append(latencies, time.Since(t0))
				}
				elapsed := time.Since(start)
				b.StopTimer()
				reportBeforeAckBenchMetrics(b, lb, elapsed, latencies)
				return
			}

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
			reportBeforeAckBenchMetrics(b, lb, elapsed, latencies)
		})
	}
}

func reportBeforeAckBenchMetrics(b *testing.B, lb *casLatencyBucket, elapsed time.Duration, latencies []time.Duration) {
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
}
