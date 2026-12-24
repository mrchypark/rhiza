package node

import (
	"context"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

type countingGetBucket struct {
	objstore.Bucket
	mu        sync.Mutex
	blockGets map[string]int
	rootGets  int
	delay     time.Duration
}

func (b *countingGetBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	if b.delay > 0 && strings.Contains(name, "checkpoint/blocks/") {
		select {
		case <-time.After(b.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	b.mu.Lock()
	if strings.Contains(name, "checkpoint/blocks/") {
		if b.blockGets == nil {
			b.blockGets = make(map[string]int)
		}
		b.blockGets[name]++
	} else if strings.Contains(name, "checkpoint/roots/") {
		b.rootGets++
	}
	b.mu.Unlock()
	return b.Bucket.Get(ctx, name)
}

func (b *countingGetBucket) maxBlockGets() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	max := 0
	for _, count := range b.blockGets {
		if count > max {
			max = count
		}
	}
	return max
}

func (b *countingGetBucket) totalBlockGets() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	total := 0
	for _, count := range b.blockGets {
		total += count
	}
	return total
}

func TestManagedAppendOnlyPreVerifySinglePassAndCache(t *testing.T) {
	n, core, _, bucket := newManagedAppendOnlySelectorFixture(t)
	n.config.DataDir = t.TempDir()
	n.config.Members = core.CurrentCluster().Members
	sealed, ok, err := core.LatestManagedCheckpointSeal()
	if err != nil || !ok {
		t.Fatalf("actual checkpoint fixture: exists=%t err=%v", ok, err)
	}

	counter := &countingGetBucket{Bucket: bucket.Bucket}
	bucket.Bucket = counter

	// Invalid seals are rejected and never cached.
	badAnchor := sealed.CheckpointSeal
	badAnchor.GenerationAnchorHash[0] ^= 0xff
	if err := n.preVerifyManagedAppendOnlySeal(t.Context(), badAnchor); err == nil {
		t.Fatal("pre-verify accepted wrong generation anchor")
	}
	zeroIdx := sealed.CheckpointSeal
	zeroIdx.Index = 0
	if err := n.preVerifyManagedAppendOnlySeal(t.Context(), zeroIdx); err == nil {
		t.Fatal("pre-verify accepted zero index")
	}

	// Pre-verify must download each checkpoint block at most ONCE (single-pass
	// DownloadAndVerifyRootFiles, no double S3 download).
	if err := n.preVerifyManagedAppendOnlySeal(t.Context(), sealed.CheckpointSeal); err != nil {
		t.Fatalf("preVerifyManagedAppendOnlySeal: %v", err)
	}
	if maxGets := counter.maxBlockGets(); maxGets != 1 {
		t.Fatalf("expected each checkpoint block fetched once during pre-verify, max=%d", maxGets)
	}
	blockGetsAfterPreVerify := counter.totalBlockGets()
	if blockGetsAfterPreVerify == 0 {
		t.Fatal("expected at least one block GET during initial pre-verify")
	}

	// Subsequent Record-path validation must hit the immutable candidate cache
	// with ZERO additional S3 block downloads.
	candidate := quepaxa.ManagedCheckpointCandidate{
		Seal:         sealed.CheckpointSeal,
		DecisionSlot: sealed.DecisionSlot,
	}
	if err := n.verifyManagedAppendOnlyCandidate(t.Context(), candidate); err != nil {
		t.Fatalf("verifyManagedAppendOnlyCandidate after pre-verify: %v", err)
	}
	if got := counter.totalBlockGets(); got != blockGetsAfterPreVerify {
		t.Fatalf("Record-path verify re-downloaded blocks after pre-verify: before=%d after=%d", blockGetsAfterPreVerify, got)
	}
}

func TestManagedAppendOnlyInflightDedupSurvivesCallerTimeout(t *testing.T) {
	n, core, _, bucket := newManagedAppendOnlySelectorFixture(t)
	n.config.DataDir = t.TempDir()
	n.config.Members = core.CurrentCluster().Members
	sealed, ok, err := core.LatestManagedCheckpointSeal()
	if err != nil || !ok {
		t.Fatalf("actual checkpoint fixture: exists=%t err=%v", ok, err)
	}

	counter := &countingGetBucket{Bucket: bucket.Bucket, delay: 120 * time.Millisecond}
	bucket.Bucket = counter

	// First caller has a very short RPC deadline and times out, simulating a
	// 5s peer Record timeout. The shared verification continues in the
	// background so the retry immediately reuses it without restarting S3 reads.
	shortCtx, shortCancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer shortCancel()
	if err := n.preVerifyManagedAppendOnlySeal(shortCtx, sealed.CheckpointSeal); err == nil {
		t.Fatal("expected short-timeout caller to time out")
	}

	// Concurrent retries deduplicate onto the same in-flight verification.
	var wg sync.WaitGroup
	var errs atomic.Int32
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := n.preVerifyManagedAppendOnlySeal(t.Context(), sealed.CheckpointSeal); err != nil {
				errs.Add(1)
			}
		}()
	}
	wg.Wait()
	if errs.Load() != 0 {
		t.Fatalf("retry pre-verify failed: errs=%d", errs.Load())
	}
	if maxGets := counter.maxBlockGets(); maxGets != 1 {
		t.Fatalf("expected deduplicated single block download across timeout + retries, max=%d", maxGets)
	}
}

func TestManagedCandidateCacheEvictsBounded(t *testing.T) {
	n := New(nil)
	for i := uint64(1); i <= maxVerifiedManagedCandidates+5; i++ {
		n.recordVerifiedManagedCandidate(managedCandidateCacheKey{index: i})
	}
	if n.isVerifiedManagedCandidate(managedCandidateCacheKey{index: 1}) {
		t.Fatal("oldest cache entry was not evicted")
	}
	if !n.isVerifiedManagedCandidate(managedCandidateCacheKey{index: maxVerifiedManagedCandidates + 5}) {
		t.Fatal("newest cache entry missing")
	}
}
