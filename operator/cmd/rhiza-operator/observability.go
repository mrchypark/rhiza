package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/mrchypark/rhiza/pkg/operator"
)

type operatorHealth struct {
	ready  atomic.Bool
	leader atomic.Bool
}

func (h *operatorHealth) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !h.ready.Load() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		retiredTotal, retiredRemaining, retiredOverdue, retiredCleaned := operator.GuardRetiredMetrics()
		fmt.Fprintf(w,
			"rhiza_operator_ready %d\nrhiza_operator_leader %d\nrhiza_operator_build_info 1\nrhiza_operator_retired_clusters %d\nrhiza_operator_retired_deployments_remaining %d\nrhiza_operator_retired_deployments_overdue %d\nrhiza_operator_retired_deployments_cleaned_total %d\n",
			boolMetric(h.ready.Load()),
			boolMetric(h.leader.Load()),
			retiredTotal,
			retiredRemaining,
			retiredOverdue,
			retiredCleaned,
		)
	})
	return mux
}

func boolMetric(v bool) int {
	if v {
		return 1
	}
	return 0
}

func startOperatorHealth(ctx context.Context, listen string, health *operatorHealth) error {
	if listen == "" {
		return nil
	}
	listener, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: health.handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		health.ready.Store(false)
		health.leader.Store(false)
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("operator health server error: %v", err)
		}
	}()
	return nil
}
