package managedsql

import (
	"context"
	"errors"
	"testing"
	"time"
)

// Open's context becomes the node lifetime. Forward the startup cancellation
// only until Open finishes, then leave the successful runtime owned by cleanup.
func graphPublisherOpenContext(startup context.Context) (context.Context, func() error, context.CancelFunc) {
	runtime, cancel := context.WithCancel(context.WithoutCancel(startup))
	finished := make(chan struct{})
	stop := context.AfterFunc(startup, func() {
		cancel()
		close(finished)
	})
	return runtime, func() error {
		if !stop() {
			<-finished
		}
		if err := startup.Err(); err != nil {
			cancel()
			return err
		}
		return nil
	}, cancel
}

func TestGraphPublisherOpenContextDetachPreservesRuntime(t *testing.T) {
	type key struct{}
	startup, cancelStartup := context.WithCancel(context.WithValue(context.Background(), key{}, "fixture transport"))
	defer cancelStartup()
	runtime, finishOpen, cancelRuntime := graphPublisherOpenContext(startup)
	defer cancelRuntime()
	if err := finishOpen(); err != nil {
		t.Fatal(err)
	}
	cancelStartup()
	if runtime.Err() != nil || runtime.Value(key{}) != "fixture transport" {
		t.Fatal("phase cancellation killed the successful runtime or lost fixture values")
	}
	cancelRuntime()
	if !errors.Is(runtime.Err(), context.Canceled) {
		t.Fatal("runtime owner could not cancel cleanup")
	}
}

func TestGraphPublisherOpenContextCancellationWins(t *testing.T) {
	startup, cancelStartup := context.WithCancel(context.Background())
	defer cancelStartup()
	runtime, finishOpen, cancelRuntime := graphPublisherOpenContext(startup)
	defer cancelRuntime()
	cancelStartup()
	select {
	case <-runtime.Done():
	case <-time.After(time.Second):
		t.Fatal("startup cancellation was not forwarded to the opening runtime")
	}
	if err := finishOpen(); !errors.Is(err, context.Canceled) {
		t.Fatalf("a canceled Open was accepted: %v", err)
	}
}

func TestGraphPublisherOpenContextExpiredStartupIsRejected(t *testing.T) {
	startup, cancelStartup := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelStartup()
	runtime, finishOpen, cancelRuntime := graphPublisherOpenContext(startup)
	defer cancelRuntime()
	if err := finishOpen(); !errors.Is(err, context.DeadlineExceeded) || runtime.Err() == nil {
		t.Fatalf("expired startup accepted: error=%v runtime=%v", err, runtime.Err())
	}
}
