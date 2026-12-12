package managedruntime

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mrchypark/rhiza/pkg/operator"
)

func TestValidateRejectsIncompleteIdentity(t *testing.T) {
	req := RuntimeRequest{Ref: operator.V1Alpha2ClusterRef{Name: "orders", Namespace: "orders", UID: "uid"}}
	if err := validate(req); err == nil {
		t.Fatal("missing kube client and pod identity must fail closed")
	}
}

func TestConcurrentCloseRunsCleanupOnce(t *testing.T) {
	_, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	close(done)
	var cleanups atomic.Int32
	runtime := &Runtime{cancel: cancel, done: done, cleanup: func() error {
		cleanups.Add(1)
		return nil
	}}
	var callers sync.WaitGroup
	for i := 0; i < 8; i++ {
		callers.Add(1)
		go func() {
			defer callers.Done()
			if err := runtime.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
	}
	callers.Wait()
	if got := cleanups.Load(); got != 1 {
		t.Fatalf("cleanup called %d times, want 1", got)
	}
}

func TestRequestFromEnvironmentRequiresIdentity(t *testing.T) {
	for _, key := range []string{"RHIZA_CLUSTER_NAME", "RHIZA_CLUSTER_UID", "POD_NAME", "POD_UID", "POD_NAMESPACE"} {
		t.Setenv(key, "")
	}
	if _, err := requestFromEnvironment(); err == nil {
		t.Fatal("missing managed identity must fail closed")
	}
}
