package rhiza

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestLearnerFencePrefersVerifiedVoterButRequestsFreshProof(t *testing.T) {
	dir := t.TempDir()
	source := newLearnerCheckpointSource(t, dir)
	r := openTestLearner(t, learnerReplicaConfig(t.TempDir(), dir, "reader"), source)
	r.syncMu.Lock()
	defer r.syncMu.Unlock()
	// Exercise voter selection at the empty prefix without changing the
	// certified history or invoking a real transport.
	members := r.config.Members
	defer func() { r.config.Members = members }()
	r.config.Members = []ReplicaMember{{ID: "a"}, {ID: "b"}, {ID: "c"}}
	var calls []quepaxa.NodeID
	var available quepaxa.NodeID
	r.fences.request = func(_ context.Context, id quepaxa.NodeID) (quepaxa.Slot, quepaxa.ValueHash, error) {
		calls = append(calls, id)
		if id != available {
			return 0, quepaxa.ValueHash{}, ErrQuorumUnavailable
		}
		return 0, quepaxa.ValueHash{}, nil
	}
	for _, tc := range []struct {
		voter quepaxa.NodeID
		want  []quepaxa.NodeID
	}{
		{"b", []quepaxa.NodeID{"a", "b"}},
		{"b", []quepaxa.NodeID{"b"}},
		{"a", []quepaxa.NodeID{"b", "c", "a"}},
		{"a", []quepaxa.NodeID{"a"}},
	} {
		available, calls = tc.voter, nil
		ctx, cancel := context.WithTimeout(t.Context(), learnerFenceBudget)
		_, err := r.verifyLearnerFence(ctx)
		cancel()
		if err != nil || !slices.Equal(calls, tc.want) {
			t.Fatalf("calls=%v want=%v err=%v", calls, tc.want, err)
		}
	}
}

func TestLearnerFenceSharesOneTimeoutAcrossVoters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		r := &ReadReplica{ctx: ctx, config: ReplicaConfig{Members: []ReplicaMember{{ID: "a"}, {ID: "b"}, {ID: "c"}}}}
		r.ready.Store(true)
		r.fences.wake = make(chan struct{}, 1)
		var calls atomic.Int32
		r.fences.request = func(ctx context.Context, id quepaxa.NodeID) (quepaxa.Slot, quepaxa.ValueHash, error) {
			calls.Add(1)
			<-ctx.Done()
			return 0, quepaxa.ValueHash{}, ctx.Err()
		}
		r.wg.Add(1)
		go r.runLearnerFences()
		defer func() { cancel(); r.wg.Wait() }()
		start := time.Now()
		if _, err := r.learnerReadFence(ctx); !errors.Is(err, ErrQuorumUnavailable) || time.Since(start) > 5*time.Second || calls.Load() != 3 {
			t.Fatalf("elapsed=%s calls=%d err=%v", time.Since(start), calls.Load(), err)
		}
		short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
		defer stop()
		if _, err := r.learnerReadFence(short); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("lost caller deadline: %v", err)
		}
	})
}

func TestLearnerFenceSeparatesLateReaders(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()
	source := newLearnerCheckpointSource(t, dir)
	r := openTestLearner(t, learnerReplicaConfig(t.TempDir(), dir, "reader"), source)
	source.execute(t, "CREATE TABLE items(id INTEGER PRIMARY KEY)")
	first := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	r.fences.request = func(ctx context.Context, id quepaxa.NodeID) (quepaxa.Slot, quepaxa.ValueHash, error) {
		slot := source.core.Tip()
		prefix, ok := source.core.PrefixHash(slot)
		if !ok || id != "n1" {
			return 0, quepaxa.ValueHash{}, errors.New("missing voter prefix")
		}
		switch calls.Add(1) {
		case 1:
			close(first)
			select {
			case <-ctx.Done():
				return 0, quepaxa.ValueHash{}, ctx.Err()
			case <-release:
			}
		case 3:
			return 0, quepaxa.ValueHash{}, nil
		case 4:
			prefix[0] ^= 1
		}
		return slot, prefix, nil
	}
	r.fences.wake = make(chan struct{}, 1)
	r.wg.Add(1)
	go r.runLearnerFences()
	type result struct {
		slot quepaxa.Slot
		err  error
	}
	read := func() <-chan result {
		out := make(chan result, 1)
		go func() {
			slot, err := r.learnerReadFence(ctx)
			out <- result{slot, err}
		}()
		return out
	}
	a := read()
	select {
	case <-first:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	source.execute(t, "INSERT INTO items VALUES (1)")
	b, c := read(), read()
	// The first voter call stays blocked until the next two are queued.
	for {
		r.fences.mu.Lock()
		queued := r.fences.pending != nil && r.fences.pending.waiters == 2
		r.fences.mu.Unlock()
		if queued {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	close(release)
	for i, ch := range []<-chan result{a, b, c} {
		got := <-ch
		if got.err != nil || got.slot != []quepaxa.Slot{1, 2, 2}[i] {
			t.Fatalf("reader %d: %+v", i, got)
		}
	}
	if calls.Load() != 2 || r.material.Tip() != 2 {
		t.Fatal("batch did not catch up to second proof")
	}
	source.execute(t, "INSERT INTO items VALUES (2)")
	for _, name := range []string{"behind", "divergent"} {
		if _, err := r.learnerReadFence(ctx); !errors.Is(err, ErrNotReady) {
			t.Fatalf("%s proof accepted: %v", name, err)
		}
		if r.Ready() != (name == "behind") {
			t.Fatalf("unexpected readiness after %s proof", name)
		}
	}
	if r.material.Tip() != 2 || r.Status().LastError == "" || !errors.Is(r.Sync(ctx), ErrNotReady) {
		t.Fatal("mismatched history applied or not quarantined")
	}
	if _, err := r.Query(ctx, QueryRequest{SQL: "SELECT 1"}); !errors.Is(err, ErrNotReady) {
		t.Fatal("local read served after divergent fence", err)
	}
}
