// Command managed-embedded-app demonstrates running Rhiza inside an app.
// Its unauthenticated endpoints are for isolated test environments only.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

// Initialize schema before opening the application listener. Concurrent Pod
// starts submit the same definitions through Rhiza's atomic migration ledger.
func application(ctx context.Context, db managedruntime.App) (http.Handler, error) {
	plan := []rhiza.Migration{
		{Version: 1, Name: "create-application-items", Statements: []rhiza.SQLStatement{{SQL: "CREATE TABLE application_items (id INTEGER PRIMARY KEY, value TEXT NOT NULL)"}}},
		{Version: 2, Name: "add-application-note", Statements: []rhiza.SQLStatement{{SQL: "ALTER TABLE application_items ADD COLUMN note TEXT NOT NULL DEFAULT ''"}}},
	}
	if err := db.Migrate(ctx, plan); err != nil {
		return nil, err
	}
	return handler(db), nil
}

func handler(db managedruntime.App) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := db.Ready(r.Context()); err != nil {
			http.Error(w, "database not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /execute", post(db.Execute))
	mux.HandleFunc("POST /query", post(db.Query))
	mux.HandleFunc("POST /kv/put", post(db.KVPut))
	mux.HandleFunc("POST /kv/cas", post(db.KVCAS))
	mux.HandleFunc("POST /kv/delete", post(db.KVDelete))
	mux.HandleFunc("POST /kv/get", post(db.KVGet))
	mux.HandleFunc("POST /graph/execute", post(db.GraphExecute))
	mux.HandleFunc("POST /graph/query", post(db.GraphQuery))
	mux.HandleFunc("POST /graph/reachable", post(db.GraphReachable))
	mux.HandleFunc("POST /graph/changes", post(db.GraphChanges))
	mux.HandleFunc("POST /graph/stream/read", post(db.GraphStreamRead))
	mux.HandleFunc("POST /graph/stream/offset", post(db.GraphStreamOffset))
	mux.HandleFunc("POST /request/status", post(db.RequestStatus))
	return mux
}

func post[Request, Response any](call func(context.Context, Request) (Response, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req Request
		if err := decode(w, r, &req); err != nil || missingID(req) {
			http.Error(w, "invalid request or missing request_id", http.StatusBadRequest)
			return
		}
		result, err := call(r.Context(), req)
		writeResult(w, result, err)
	}
}

func missingID(req any) bool {
	switch r := req.(type) {
	case rhiza.ExecuteRequest:
		return r.RequestID == ""
	case rhiza.KVMutationRequest:
		return r.RequestID == ""
	case rhiza.GraphCommand:
		return r.RequestID == ""
	case rhiza.RequestStatusRequest:
		return r.RequestID == ""
	}
	return false
}

func decode(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	decoder := json.NewDecoder(r.Body)
	decoder.UseNumber()
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("expected a single JSON value")
	}
	return nil
}

func writeResult(w http.ResponseWriter, value any, err error) {
	if err != nil {
		// A failed write may have committed. Callers must keep the original
		// request ID and payload; a 503 is not proof of rollback.
		// Distinguish a live generation check from an outage without exposing
		// the underlying error, archive location or request payload.
		if !errors.Is(err, rhiza.ErrCommitUnknown) &&
			errors.Is(err, rhiza.ErrDurabilityUnavailable) && errors.Is(err, recovery.ErrArchiveSealed) {
			http.Error(w, "archive sealed", http.StatusServiceUnavailable)
			return
		}
		http.Error(w, "operation failed or outcome unknown", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

func run() (resultErr error) {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	db, err := managedruntime.OpenAppFromEnvironment(ctx)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, db.Close()) }()
	applicationHandler, err := application(ctx, db)
	if err != nil {
		return err
	}
	// Only the isolated Pod fixtures need their readiness probe to reach the
	// example listener through the Pod IP. Keep standalone demos on loopback.
	addr := ":8080"
	if os.Getenv("RHIZA_APP_MODE") == "direct" && os.Getenv("RHIZA_PVC_CONFIG") == "" {
		addr = "127.0.0.1:8080"
	}
	server := &http.Server{Addr: addr, Handler: managedruntime.WithGuardHandler(db, applicationHandler), ReadHeaderTimeout: 5 * time.Second}
	errCh := make(chan error, 1)
	go func() { errCh <- server.ListenAndServe() }()
	select {
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
