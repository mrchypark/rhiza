//go:build rhiza_local_testhooks

package main

import (
	"encoding/json"
	"net/http"
	"os"

	"github.com/mrchypark/rhiza/pkg/managedsql"
)

func registerHARoleObservation(mux *http.ServeMux, host *managedsql.Host) {
	if os.Getenv("RHIZA_TEST_HA_ROLE") != "1" {
		return
	}
	// The caller wraps this mux in the existing constant-time admin bearer check.
	mux.HandleFunc("/debug/ha-role", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		observed, err := host.ObserveHARole(r.Context())
		if err != nil {
			http.Error(w, "HA role observation unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(observed)
	})
}
