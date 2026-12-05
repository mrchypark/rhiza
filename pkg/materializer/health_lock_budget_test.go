package materializer

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestHealthStartsSQLiteBudgetAfterLockWait(t *testing.T) {
	for _, managed := range []bool{false, true} {
		t.Run(map[bool]string{false: "unmanaged", true: "managed"}[managed], func(t *testing.T) {
			var m *Materializer
			if managed {
				m = managedMaterializer(t)
			} else {
				var err error
				m, err = Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = m.Close() })
			}

			m.mu.Lock()
			started := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				close(started)
				done <- m.Health(context.Background())
			}()
			<-started
			time.Sleep(1100 * time.Millisecond)
			m.mu.Unlock()

			if err := <-done; err != nil {
				t.Fatalf("Health after lock release: %v", err)
			}
		})
	}
}

func TestHealthPreservesCallerCancellationWhileLocked(t *testing.T) {
	for _, managed := range []bool{false, true} {
		t.Run(map[bool]string{false: "unmanaged", true: "managed"}[managed], func(t *testing.T) {
			var m *Materializer
			if managed {
				m = managedMaterializer(t)
			} else {
				var err error
				m, err = Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = m.Close() })
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			m.mu.Lock()
			started := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				close(started)
				done <- m.Health(ctx)
			}()
			<-started
			cancel()
			m.mu.Unlock()

			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("Health error=%v, want context canceled", err)
			}
		})
	}
}

func TestHealthPreservesCallerDeadlineWhileLocked(t *testing.T) {
	for _, managed := range []bool{false, true} {
		t.Run(map[bool]string{false: "unmanaged", true: "managed"}[managed], func(t *testing.T) {
			var m *Materializer
			if managed {
				m = managedMaterializer(t)
			} else {
				var err error
				m, err = Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = m.Close() })
			}

			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			m.mu.Lock()
			started := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				close(started)
				done <- m.Health(ctx)
			}()
			<-started
			time.Sleep(100 * time.Millisecond)
			m.mu.Unlock()

			if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Health error=%v, want context deadline exceeded", err)
			}
		})
	}
}
