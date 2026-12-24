package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

type checkpointValidationPauseBucket struct {
	objstore.Bucket
	once    sync.Once
	entered chan context.Context
	release chan struct{}
}

func (b *checkpointValidationPauseBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	b.once.Do(func() {
		b.entered <- ctx
		<-b.release
	})
	return b.Bucket.Get(ctx, name)
}

func TestManagedAppendOnlyCandidateShutdownDrainsValidation(t *testing.T) {
	n, core, _, bucket := newManagedAppendOnlySelectorFixture(t)
	n.config.DataDir = t.TempDir()
	n.config.Members = core.CurrentCluster().Members
	sealed, ok, err := core.LatestManagedCheckpointSeal()
	if err != nil || !ok {
		t.Fatalf("actual checkpoint fixture: exists=%t err=%v", ok, err)
	}
	candidate := quepaxa.ManagedCheckpointCandidate{Seal: sealed.CheckpointSeal, DecisionSlot: sealed.DecisionSlot}
	// Force the same certified archive fallback that dereferenced the nil Manager.
	n.core = nil
	if err := n.verifyManagedAppendOnlyCandidate(context.Background(), candidate); err != nil {
		t.Fatalf("valid archive candidate before shutdown: %v", err)
	}
	for _, change := range []struct {
		name string
		edit func(*quepaxa.ManagedCheckpointCandidate)
	}{
		{"root", func(c *quepaxa.ManagedCheckpointCandidate) { c.Seal.RootHash[0]++ }},
		{"prefix", func(c *quepaxa.ManagedCheckpointCandidate) { c.Seal.PrefixHash[0]++ }},
		{"decision-cut", func(c *quepaxa.ManagedCheckpointCandidate) { c.DecisionSlot = c.Seal.Index }},
	} {
		t.Run(change.name, func(t *testing.T) {
			invalid := candidate
			change.edit(&invalid)
			if err := n.verifyManagedAppendOnlyCandidate(context.Background(), invalid); err == nil {
				t.Fatal("invalid candidate accepted")
			}
		})
	}
	canceled, cancelCandidate := context.WithCancel(context.Background())
	cancelCandidate()
	if err := n.verifyManagedAppendOnlyCandidate(canceled, candidate); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled candidate lost cancellation: %v", err)
	}
	n.lifetime, n.cancel = context.WithCancel(context.Background())
	n.managedCandidateMu.Lock()
	n.managedCandidateVerified = nil
	n.managedCandidateOrder = nil
	n.managedCandidateMu.Unlock()
	pause := &checkpointValidationPauseBucket{Bucket: bucket.Bucket, entered: make(chan context.Context, 1), release: make(chan struct{})}
	bucket.Bucket = pause
	var once sync.Once
	release := func() { once.Do(func() { close(pause.release) }) }
	defer release()
	validated := make(chan error, 1)
	go func() {
		defer func() {
			if value := recover(); value != nil {
				validated <- fmt.Errorf("candidate panicked after shutdown: %v", value)
			}
		}()
		validated <- n.verifyManagedAppendOnlyCandidate(context.Background(), candidate)
	}()
	deadline, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var operation context.Context
	select {
	case operation = <-pause.entered:
	case <-deadline.Done():
		t.Fatal("candidate did not reach actual checkpoint read")
	}
	closed := make(chan error, 1)
	go func() { closed <- n.Shutdown() }()
	shutdownReturned := false
	select {
	case <-operation.Done():
	case err := <-closed:
		shutdownReturned = true
		t.Errorf("shutdown returned before the active checkpoint validator drained: %v", err)
	case <-deadline.Done():
		t.Error("shutdown did not cancel active checkpoint validation")
	}
	if !shutdownReturned {
		select {
		case err := <-closed:
			shutdownReturned = true
			t.Errorf("shutdown closed resources before validator release: %v", err)
		default:
		}
		if err := n.verifyManagedAppendOnlyCandidate(context.Background(), candidate); err == nil {
			t.Error("closing node accepted new checkpoint validation")
		}
	}
	release()
	select {
	case err := <-validated:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("closing validation must reject with cancellation, got %v", err)
		}
	case <-deadline.Done():
		t.Fatal("active validation did not finish after release")
	}
	if !shutdownReturned {
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
		case <-deadline.Done():
			t.Fatal("shutdown did not drain checkpoint validation")
		}
	}
}

func TestManagedAppendOnlyCandidateRejectsPreviousRuntime(t *testing.T) {
	n, core, _, _ := newManagedAppendOnlySelectorFixture(t)
	n.config.DataDir = t.TempDir()
	n.config.Members = core.CurrentCluster().Members
	sealed, ok, err := core.LatestManagedCheckpointSeal()
	if err != nil || !ok {
		t.Fatalf("actual checkpoint fixture: exists=%t err=%v", ok, err)
	}
	candidate := quepaxa.ManagedCheckpointCandidate{Seal: sealed.CheckpointSeal, DecisionSlot: sealed.DecisionSlot}
	previous := n.checkpointValidation.Load()
	previous.stop()
	previous.active.Wait()
	current := newCheckpointValidationLifetime()
	defer current.stop()
	n.checkpointValidation.Store(current)
	if err := n.verifyManagedAppendOnlyCandidateWithLifetime(context.Background(), candidate, previous); !errors.Is(err, context.Canceled) {
		t.Fatalf("old Core callback borrowed replacement runtime: %v", err)
	}
	if err := n.verifyManagedAppendOnlyCandidate(context.Background(), candidate); err != nil {
		t.Fatalf("replacement runtime rejected valid candidate: %v", err)
	}
}
