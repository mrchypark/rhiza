package managedruntime

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/operator"
)

func TestValidateRejectsIncompleteIdentity(t *testing.T) {
	req := RuntimeRequest{Ref: operator.V1Alpha2ClusterRef{Name: "orders", Namespace: "orders", UID: "uid"}}
	if err := validate(req); err == nil {
		t.Fatal("missing kube client and pod identity must fail closed")
	}
}

func TestGuardedEmbeddedStartup(t *testing.T) {
	req := RuntimeRequest{
		Kube: &operator.Kubernetes{}, Ref: operator.V1Alpha2ClusterRef{Name: "orders", Namespace: "orders", UID: "uid"},
		PodName: "writer", PodUID: "pod", IdentityPath: "identity", BootstrapPath: "bootstrap", RepairPath: "repair",
	}
	for _, durability := range []types.ObjectStoreDurability{types.ObjectStoreDurabilityBeforeAck, types.ObjectStoreDurabilityAsync} {
		req.Profile = operator.V1Alpha2RuntimeProfile{Service: "app", Storage: types.ExecutionConfig{ObjStoreDurability: durability}}
		if err := validate(req); err != nil {
			t.Fatal(err)
		}
		t.Setenv(operator.GenerationGuardEnv, "")
		if rt, err := Open(t.Context(), req); rt != nil || err == nil || err.Error() != "managed writer guard differs from installed profile" {
			t.Fatalf("missing %s environment passed bootstrap: %v", durability, err)
		}
	}
	// A hostless loop invocation remains a no-op; guarded hosts run through
	// the same loop but reconcile only explicitly authorized replica steps.
	RunReplacementLoop(t.Context(), nil, managedsql.Config{ExperimentalGenerationGuard: true})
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

func TestReplacementAttemptTimeoutAndBackoff(t *testing.T) {
	if replacementAttemptTimeout < 3*time.Minute {
		t.Fatalf("replacementAttemptTimeout=%v, want >= 3m for large S3 handoff verification", replacementAttemptTimeout)
	}
	cases := []struct {
		failures int
		want     time.Duration
	}{
		{0, 2 * time.Second},
		{1, 2 * time.Second},
		{2, 4 * time.Second},
		{3, 8 * time.Second},
		{4, 15 * time.Second},
		{10, 15 * time.Second},
	}
	for _, tc := range cases {
		if got := replacementRetryDelay(tc.failures); got != tc.want {
			t.Fatalf("replacementRetryDelay(%d)=%v, want %v", tc.failures, got, tc.want)
		}
	}
}
