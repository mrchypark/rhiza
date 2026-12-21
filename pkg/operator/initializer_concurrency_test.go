package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func TestConfigureReconcileConcurrencyValidation(t *testing.T) {
	prev := reconcileConcurrency()
	defer v1alpha2ReconcileConcurrency.Store(int64(prev))

	for _, invalid := range []int{-1, 0, v1alpha2MaxReconcileWorkers + 1} {
		if err := ConfigureReconcileConcurrency(invalid); err == nil {
			t.Fatalf("expected error for invalid concurrency %d", invalid)
		}
	}
	if err := ConfigureReconcileConcurrency(64); err != nil {
		t.Fatalf("unexpected error for valid concurrency 64: %v", err)
	}
	if got := reconcileConcurrency(); got != 64 {
		t.Fatalf("got concurrency %d, want 64", got)
	}
}

func TestInitializeV1Alpha2ListWithContextConcurrentAndPaginated(t *testing.T) {
	prevConc := reconcileConcurrency()
	prevTimeout := v1alpha2ClusterReconcileTimeout
	if err := ConfigureReconcileConcurrency(4); err != nil {
		t.Fatal(err)
	}
	v1alpha2ClusterReconcileTimeout = 200 * time.Millisecond
	defer func() {
		v1alpha2ReconcileConcurrency.Store(int64(prevConc))
		v1alpha2ClusterReconcileTimeout = prevTimeout
	}()

	const total = 8
	items := make([]map[string]any, 0, total)
	for i := 0; i < total; i++ {
		uid := fmt.Sprintf("%08d-0000-0000-0000-000000000000", i+1)
		c := namespacedProfileCluster(t, "default", uid, "")
		c["metadata"].(map[string]any)["name"] = fmt.Sprintf("c-%d", i)
		items = append(items, c)
	}

	var sawLimit atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("limit") == strconv.Itoa(v1alpha2ListPageLimit) {
			sawLimit.Store(true)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"apiVersion": V1Alpha2APIVersion,
			"kind":       "RhizaClusterList",
			"metadata":   map[string]any{"resourceVersion": "50"},
			"items":      items,
		})
	}))
	defer server.Close()

	kube := profileTestKube(t, server, "default")
	var active, maxActive, done atomic.Int64
	err := initializeV1Alpha2ListWithContext(context.Background(), kube, func(ctx context.Context, ref V1Alpha2ClusterRef) error {
		cur := active.Add(1)
		for {
			best := maxActive.Load()
			if cur <= best || maxActive.CompareAndSwap(best, cur) {
				break
			}
		}
		defer active.Add(-1)
		if ref.Name == "c-0" {
			// Simulate one stalled cluster; other workers must keep making progress.
			<-ctx.Done()
			done.Add(1)
			return ctx.Err()
		}
		time.Sleep(40 * time.Millisecond)
		done.Add(1)
		return nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !sawLimit.Load() {
		t.Fatalf("expected list request to include limit=%d", v1alpha2ListPageLimit)
	}
	if done.Load() != total {
		t.Fatalf("expected %d reconciled clusters, got %d", total, done.Load())
	}
	if maxActive.Load() < 2 {
		t.Fatalf("expected concurrent reconciliation (maxActive >= 2), got %d", maxActive.Load())
	}
}
