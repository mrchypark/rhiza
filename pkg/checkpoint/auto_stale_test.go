package checkpoint

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/thanos-io/objstore"
)

func TestAutoCheckpointerClearsStaleCandidateAndReleasesClaim(t *testing.T) {
	bucket := objstore.NewInMemBucket()
	mgr := NewManager(bucket, "stale-clear", t.TempDir(), 1)
	mat, err := materializer.Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mat.Close() })

	// Apply slot 1 so materializer tip is 1.
	cmd1, err := types.EncodeKVCommand(types.KVCommand{RequestID: "r1", Operation: "put", Key: "k1", Value: []byte("v1")})
	if err != nil {
		t.Fatal(err)
	}
	if err := mat.Apply(context.Background(), 1, cmd1); err != nil {
		t.Fatal(err)
	}

	auto := NewAutoCheckpointer(mgr, mat, 1, time.Minute)
	auto.ConfigurePublisher("node-1", func() uint64 { return 0 }, func(ctx context.Context, reserved uint64) error {
		for mat.Tip() < reserved {
			next := mat.Tip() + 1
			c, err := types.EncodeKVCommand(types.KVCommand{
				RequestID: fmt.Sprintf("adv-%d", next),
				Operation: "put",
				Key:       fmt.Sprintf("k-%d", next),
				Value:     []byte("v"),
			})
			if err != nil {
				return err
			}
			if err := mat.Apply(ctx, next, c); err != nil {
				return err
			}
		}
		return nil
	})

	var seenIndices []uint64
	auto.ConfigurePublication(func() bool { return true }, func(ctx context.Context, root *Checkpoint) error {
		seenIndices = append(seenIndices, root.Index)
		if root.Index == 1 {
			return fmt.Errorf("%w: checkpoint crosses reconfiguration boundary at slot 1", ErrStaleCheckpoint)
		}
		return mgr.PromoteCertifiedCurrent(ctx, root)
	})

	// First attempt at tip 1 hits ErrStaleCheckpoint. Candidate must be cleared and claim released.
	if _, err := auto.create(context.Background()); err == nil {
		t.Fatal("expected stale checkpoint error at slot 1")
	}
	if auto.candidate != nil {
		t.Fatalf("expected stale candidate to be cleared, got index=%d", auto.candidate.Index)
	}

	// Advance tip to 2; second attempt must build a fresh candidate at slot 2 and succeed.
	cmd2, err := types.EncodeKVCommand(types.KVCommand{RequestID: "r2", Operation: "put", Key: "k2", Value: []byte("v2")})
	if err != nil {
		t.Fatal(err)
	}
	if err := mat.Apply(context.Background(), 2, cmd2); err != nil {
		t.Fatal(err)
	}
	idx, err := auto.create(context.Background())
	if err != nil {
		t.Fatalf("second create after stale candidate failed: %v", err)
	}
	if idx != 2 {
		t.Fatalf("expected promoted checkpoint index 2, got %d", idx)
	}
	if len(seenIndices) != 2 || seenIndices[0] != 1 || seenIndices[1] != 2 {
		t.Fatalf("unexpected publish indices: %v", seenIndices)
	}
}

func TestAutoCheckpointerBoundsFencedRetries(t *testing.T) {
	bucket := objstore.NewInMemBucket()
	mgr := NewManager(bucket, "fenced-bound", t.TempDir(), 1)
	mat, err := materializer.Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mat.Close() })
	cmd, err := types.EncodeKVCommand(types.KVCommand{RequestID: "r1", Operation: "put", Key: "k1", Value: []byte("v1")})
	if err != nil {
		t.Fatal(err)
	}
	if err := mat.Apply(context.Background(), 1, cmd); err != nil {
		t.Fatal(err)
	}
	auto := NewAutoCheckpointer(mgr, mat, 1, time.Minute)
	auto.ConfigurePublisher("node-1", func() uint64 { return 0 }, func(ctx context.Context, reserved uint64) error {
		for mat.Tip() < reserved {
			next := mat.Tip() + 1
			c, err := types.EncodeKVCommand(types.KVCommand{
				RequestID: fmt.Sprintf("adv-%d", next),
				Operation: "put",
				Key:       fmt.Sprintf("k-%d", next),
				Value:     []byte("v"),
			})
			if err != nil {
				return err
			}
			if err := mat.Apply(ctx, next, c); err != nil {
				return err
			}
		}
		return nil
	})
	attempts := 0
	auto.ConfigurePublication(func() bool { return true }, func(ctx context.Context, root *Checkpoint) error {
		attempts++
		if root.claim != nil {
			_ = mgr.ReleasePublisherClaim(ctx, root.claim)
		}
		return ErrPublisherFenced
	})
	if _, err := auto.create(context.Background()); err == nil {
		t.Fatal("expected ErrPublisherFenced after bounded retry")
	}
	if attempts != 2 {
		t.Fatalf("expected bounded 2 publish attempts (initial + 1 retry), got %d", attempts)
	}
	if auto.candidate != nil {
		t.Fatal("expected fenced candidate to be cleared")
	}
}

func TestConfigureLocalRPCTimeoutConcurrentRaceFree(t *testing.T) {
	t.Cleanup(func() { _ = ConfigureLocalRPCTimeout(defaultLocalRPCTimeout) })
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := range 50 {
				if (i+j)%2 == 0 {
					_ = ConfigureLocalRPCTimeout(time.Duration(5+j%5) * time.Second)
				} else {
					_ = localRPCTimeoutDuration()
				}
			}
		}(i)
	}
	wg.Wait()
}
