package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/partition"
)

// nativeVoter serves the same fixed paths as the SQL fixture on a separately
// configured Pod. No request can switch the selected partition or source kind.
func nativeVoter(h *managedsql.Host, token, fixtureToken string) (http.Handler, error) {
	if fixtureToken == "" || token == "" || fixtureToken == token {
		return nil, errors.New("separate fixture token required")
	}
	source, err := partition.ManagedKVSource(h, selected)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle("GET /partition", partition.SnapshotHandler(token, source))
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := h.Ready(r.Context()); err != nil {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
		}
	})
	write := func(w http.ResponseWriter, r *http.Request) {
		mutate := func(op, id, p, value, expected string, applied bool) bool {
			key, err := partition.NativeKey(p, "item")
			if err != nil {
				return false
			}
			req := network.KVMutationRequest{RequestID: "partition-native-" + id, Key: key, Value: []byte(value)}
			if op == "cas" {
				req.ExpectedExists, req.Expected = true, []byte(expected)
			}
			resp, err := h.KVMutate(r.Context(), op, req)
			return err == nil && resp.Status == rhiza.MutationCommitted && resp.Applied == applied
		}
		var ok bool
		switch r.URL.Query().Get("step") {
		case "seed":
			ok = mutate("put", "a", "A", "first", "", true) && mutate("put", "b", "B", "other", "", true)
		case "update":
			ok = mutate("cas", "bad", "A", "wrong", "other", false) && mutate("cas", "good", "A", "second", "first", true)
		case "delete":
			ok = mutate("delete", "remove", "A", "", "", true)
		default:
			http.Error(w, "unknown fixture step", http.StatusBadRequest)
			return
		}
		if !ok {
			http.Error(w, "native fixture failed or outcome unknown", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}
	return nativeFixtureHandler(mux, fixtureToken, write, h.GuardProbe), nil
}

// Simulate a lost probe response only in this fixture. The managed runtime
// still authenticates the challenge and performs its real quorum read.
func nativeFixtureHandler(mux *http.ServeMux, token string, write http.HandlerFunc,
	probe func(context.Context, string, string) (network.RecoveryProbe, error)) http.Handler {
	var until atomic.Pointer[time.Time]
	mux.HandleFunc("POST /fixture", func(w http.ResponseWriter, r *http.Request) {
		if token == "" || len(r.Header.Values("Authorization")) != 1 ||
			subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.URL.RawQuery == "step=pause-probe" {
			end := time.Now().Add(45 * time.Second)
			until.Store(&end)
			_, _ = w.Write([]byte("ok"))
			return
		}
		write(w, r)
	})
	return managedruntime.GuardProbeHandler(mux, func(ctx context.Context, auth, nonce string) (network.RecoveryProbe, error) {
		result, err := probe(ctx, auth, nonce)
		if end := until.Load(); err == nil && end != nil && time.Now().Before(*end) {
			return network.RecoveryProbe{}, errors.New("fixture probe unavailable")
		}
		return result, err
	})
}
