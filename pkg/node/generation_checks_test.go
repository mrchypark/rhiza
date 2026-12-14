package node

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

type generationProbeBucket struct {
	objstore.Bucket
	probes  int
	release chan struct{}
}

func (b *generationProbeBucket) Attributes(ctx context.Context, key string) (objstore.ObjectAttributes, error) {
	if key == "checks/archive/head.bin" {
		b.probes++
		if b.probes == 1 && b.release != nil {
			<-b.release
		}
	}
	return b.Bucket.Attributes(ctx, key)
}

func TestGenerationChecksBeforeAckCoverage(t *testing.T) {
	n := New(&types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityBeforeAck})
	n.managedStartup = &ManagedStartupConfig{ExperimentalGenerationGuard: true}
	n.core = managedAppendOnlyMembershipCores(t)["n1"]
	if _, _, err := n.core.Propose(t.Context(), types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{1})); err != nil {
		t.Fatal(err)
	}
	b := &generationProbeBucket{Bucket: objstore.NewInMemBucket()}
	defer b.Close()
	m, err := recovery.NewAppendOnlyManagerWithValueValidator(b, "checks", 1, types.ValidateManagedGraphExecutionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	n.archive = m
	if err := m.SyncThrough(t.Context(), n.core, 1); err != nil {
		t.Fatal(err)
	}
	b.probes = 0
	for range 3 {
		if err := n.checkManagedGeneration(t.Context(), 1); err != nil {
			t.Fatal(err)
		}
	}
	if b.probes != 3 {
		t.Fatalf("direct HEAD probes = %d, want 3", b.probes)
	}
	synctest.Test(t, func(t *testing.T) {
		b.probes = 0
		b.release = make(chan struct{})
		n.lifetime = t.Context()
		start := func(slot quepaxa.Slot) <-chan error {
			result := make(chan error, 1)
			go func() { result <- n.checkResponseGeneration(t.Context(), slot) }()
			synctest.Wait()
			return result
		}
		first, covered, uncovered := start(1), start(1), start(2)
		close(b.release)
		if err := errors.Join(<-first, <-covered); err != nil {
			t.Fatal(err)
		}
		if err := <-uncovered; !errors.Is(err, network.ErrDurabilityUnavailable) {
			t.Fatalf("uncovered slot: %v", err)
		}
		n.wg.Wait()
		if b.probes != 2 {
			t.Fatalf("batched HEAD probes = %d, want 2", b.probes)
		}
	})
}

func TestGenerationChecksFreezeBeforeRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var q generationChecks
		var wg sync.WaitGroup
		ctx := t.Context()
		const followers = 8
		reads := 0
		release := make(chan struct{})
		var remote error
		read := func(context.Context) (quepaxa.Slot, error) {
			reads++
			snapshot := remote
			if reads == 1 {
				<-release
			}
			if snapshot != nil {
				return 0, snapshot
			}
			return 7, nil
		}
		first := make(chan error, 1)
		go func() {
			tip, err := q.wait(ctx, ctx, &wg, read)
			if tip != 7 {
				t.Errorf("initial tip %d", tip)
			}
			first <- err
		}()
		synctest.Wait()
		remote = recovery.ErrArchiveSealed
		results := make(chan error, followers)
		for range followers {
			go func() {
				_, err := q.wait(ctx, ctx, &wg, read)
				results <- err
			}()
		}
		synctest.Wait()
		close(release)
		if err := <-first; err != nil {
			t.Fatal(err)
		}
		for range followers {
			if err := <-results; !errors.Is(err, recovery.ErrArchiveSealed) {
				t.Fatalf("late response reused pre-seal snapshot: %v", err)
			}
		}
		wg.Wait()
		if reads != 2 {
			t.Fatalf("got %d reads; want 2 for %d responses", reads, followers+1)
		}
		remote = recovery.ErrArchiveHeadMissing
		if _, err := q.wait(ctx, ctx, &wg, read); !errors.Is(err, remote) {
			t.Fatalf("cached prior result: %v", err)
		}
		wg.Wait()
		if reads != 3 {
			t.Fatalf("reads after new request: %d", reads)
		}
	})
}

func TestGenerationChecksCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var q generationChecks
		var wg sync.WaitGroup
		lifetime := t.Context()
		release := make(chan struct{})
		reads := 0
		read := func(ctx context.Context) (quepaxa.Slot, error) {
			reads++
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-release:
				return 1, nil
			}
		}
		start := func(ctx context.Context) <-chan error {
			result := make(chan error, 1)
			go func() {
				_, err := q.wait(ctx, lifetime, &wg, read)
				result <- err
			}()
			synctest.Wait()
			return result
		}
		first, cancelFirst := context.WithCancel(lifetime)
		defer cancelFirst()
		other, cancelOther := context.WithCancel(lifetime)
		defer cancelOther()
		a := start(first)
		b := start(other)
		c := start(lifetime)
		cancelFirst() // Last waiter for the first read.
		if err := <-a; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		synctest.Wait()
		if reads != 2 {
			t.Fatalf("abandoned read not canceled: %d reads", reads)
		}
		cancelOther()
		if err := <-b; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		close(release)
		if err := <-c; err != nil {
			t.Fatalf("surviving waiter: %v", err)
		}
		wg.Wait()
		if q.running || q.next != nil {
			t.Fatal("batch retained after drain")
		}
	})
}
