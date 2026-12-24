package node

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

type countingGetBucket struct {
	objstore.Bucket
	mu        sync.Mutex
	blockGets map[string]int
	rootGets  int
	gateOnce  sync.Once
	entered   chan struct{}
	release   chan struct{}
}

func (b *countingGetBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	if b.entered != nil && strings.Contains(name, "checkpoint/blocks/") {
		b.gateOnce.Do(func() {
			close(b.entered)
			select {
			case <-b.release:
			case <-ctx.Done():
			}
		})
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

	entered := make(chan struct{})
	release := make(chan struct{})
	counter := &countingGetBucket{Bucket: bucket.Bucket, entered: entered, release: release}
	bucket.Bucket = counter

	// First caller has a short RPC deadline (simulating a 5s Record RPC timeout)
	// while the S3 block download is deterministically paused at `entered`.
	// Because the caller has a deadline, the shared verification gets the 30s
	// floor and continues in the background so concurrent retries deduplicate.
	shortCtx, shortCancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer shortCancel()
	firstErr := make(chan error, 1)
	go func() {
		firstErr <- n.preVerifyManagedAppendOnlySeal(shortCtx, sealed.CheckpointSeal)
	}()
	<-entered
	if err := <-firstErr; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected timed-out caller error, got %v", err)
	}

	// Launch 3 concurrent retries while the single in-flight verification is
	// still blocked at `release`, then release it.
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
	close(release)
	wg.Wait()
	if errs.Load() != 0 {
		t.Fatalf("retry pre-verify failed: errs=%d", errs.Load())
	}
	if maxGets := counter.maxBlockGets(); maxGets != 1 {
		t.Fatalf("expected deduplicated single block download across timeout + retries, max=%d", maxGets)
	}
}

func TestManagedCandidateInflightCapAndContextBounds(t *testing.T) {
	n := New(nil)
	n.managedCandidateInflight = make(map[managedCandidateCacheKey]*managedCandidateVerifyCall)
	for i := uint64(1); i <= maxInflightManagedCandidates; i++ {
		n.managedCandidateInflight[managedCandidateCacheKey{index: i}] = &managedCandidateVerifyCall{done: make(chan struct{})}
	}
	err := n.verifyManagedAppendOnlyCandidateContent(t.Context(), n.checkpointValidation.Load(), 0, [32]byte{}, maxInflightManagedCandidates+1, [32]byte{}, [32]byte{})
	if !errors.Is(err, network.ErrOverloaded) {
		t.Fatalf("expected ErrOverloaded at inflight cap, got %v", err)
	}

	// Unbounded caller context (cold startup) must not be capped at 30s.
	unboundedCtx, cancelUnbounded := managedCandidateVerifyContext(context.Background())
	defer cancelUnbounded()
	if _, hasDeadline := unboundedCtx.Deadline(); hasDeadline {
		t.Fatal("unbounded caller context unexpectedly received a 30s cap")
	}

	// Longer caller deadline (>30s) must be preserved.
	longParent, cancelLong := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancelLong()
	longCtx, cancelLongDerived := managedCandidateVerifyContext(longParent)
	defer cancelLongDerived()
	dl, ok := longCtx.Deadline()
	if !ok || time.Until(dl) < time.Minute {
		t.Fatalf("longer caller deadline was truncated: ok=%t remaining=%s", ok, time.Until(dl))
	}

	// Short caller deadline (<30s, e.g. 5s Record RPC) uses the 30s floor.
	shortParent, cancelShort := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelShort()
	shortCtx, cancelShortDerived := managedCandidateVerifyContext(shortParent)
	defer cancelShortDerived()
	sdl, sok := shortCtx.Deadline()
	if !sok || time.Until(sdl) < 20*time.Second {
		t.Fatalf("short caller deadline did not get 30s floor: ok=%t remaining=%s", sok, time.Until(sdl))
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
