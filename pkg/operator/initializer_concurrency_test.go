package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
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
	for _, valid := range []int{1, 64, v1alpha2MaxReconcileWorkers} {
		if err := ConfigureReconcileConcurrency(valid); err != nil {
			t.Fatalf("unexpected error for valid concurrency %d: %v", valid, err)
		}
		if got := reconcileConcurrency(); got != valid {
			t.Fatalf("got concurrency %d, want %d", got, valid)
		}
	}
}

func TestInitializeV1Alpha2ListWithContextConcurrentAndPaginated(t *testing.T) {
	prevConc := reconcileConcurrency()
	prevTimeout := setClusterReconcileTimeout(250 * time.Millisecond)
	if err := ConfigureReconcileConcurrency(4); err != nil {
		t.Fatal(err)
	}
	defer func() {
		v1alpha2ReconcileConcurrency.Store(int64(prevConc))
		setClusterReconcileTimeout(prevTimeout)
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
	var injectedGone atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("limit") == strconv.Itoa(v1alpha2ListPageLimit) {
			sawLimit.Store(true)
		}
		cont := r.URL.Query().Get("continue")
		if cont == "page2" && injectedGone.CompareAndSwap(false, true) {
			w.WriteHeader(http.StatusGone)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if cont == "" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": V1Alpha2APIVersion,
				"kind":       "RhizaClusterList",
				"metadata":   map[string]any{"resourceVersion": "50", "continue": "page2"},
				"items":      items[:4],
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"apiVersion": V1Alpha2APIVersion,
			"kind":       "RhizaClusterList",
			"metadata":   map[string]any{"resourceVersion": "50"},
			"items":      items[4:],
		})
	}))
	defer server.Close()

	kube := profileTestKube(t, server, "default")
	var active, maxActive, done atomic.Int64
	var c0TimedOut atomic.Bool
	releasePeers := make(chan struct{})
	var releaseOnce sync.Once
	var peerArrived atomic.Int64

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
			// Simulate one stalled cluster; other workers must still proceed concurrently.
			<-ctx.Done()
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				c0TimedOut.Store(true)
			}
			done.Add(1)
			return ctx.Err()
		}
		if peerArrived.Add(1) >= 2 {
			releaseOnce.Do(func() { close(releasePeers) })
		}
		select {
		case <-releasePeers:
		case <-ctx.Done():
			return ctx.Err()
		}
		done.Add(1)
		return nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !sawLimit.Load() {
		t.Fatalf("expected list request to include limit=%d", v1alpha2ListPageLimit)
	}
	if !injectedGone.Load() {
		t.Fatal("expected 410 Gone retry path to be exercised")
	}
	if !c0TimedOut.Load() {
		t.Fatal("expected stalled cluster c-0 to hit context.DeadlineExceeded")
	}
	if done.Load() != total {
		t.Fatalf("expected %d reconciled clusters, got %d", total, done.Load())
	}
	if maxActive.Load() < 2 {
		t.Fatalf("expected concurrent reconciliation (maxActive >= 2), got %d", maxActive.Load())
	}
}
