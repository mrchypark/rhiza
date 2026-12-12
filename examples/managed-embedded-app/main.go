// Command managed-embedded-app demonstrates running Rhiza inside an app.
// Its unauthenticated SQL endpoints are for isolated test environments only.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/managedsql"
)

type database interface {
	Migrate(context.Context, []managedsql.Migration) error
	Ready(context.Context) error
	Execute(context.Context, managedsql.ExecuteRequest) (managedsql.ExecuteResponse, error)
	Query(context.Context, managedsql.QueryRequest) (managedsql.QueryResponse, error)
}

// Initialize schema before opening the application listener. Concurrent Pod
// starts submit the same definitions through Rhiza's atomic migration ledger.
func application(ctx context.Context, db database) (http.Handler, error) {
	plan := []managedsql.Migration{
		{Version: 1, Name: "create-application-items", Statements: []rhiza.SQLStatement{{SQL: "CREATE TABLE application_items (id INTEGER PRIMARY KEY, value TEXT NOT NULL)"}}},
		{Version: 2, Name: "add-application-note", Statements: []rhiza.SQLStatement{{SQL: "ALTER TABLE application_items ADD COLUMN note TEXT NOT NULL DEFAULT ''"}}},
	}
	if err := db.Migrate(ctx, plan); err != nil {
		return nil, err
	}
	return handler(db), nil
}

func handler(db database) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := db.Ready(r.Context()); err != nil {
			http.Error(w, "database not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /execute", func(w http.ResponseWriter, r *http.Request) {
		var request managedsql.ExecuteRequest
		if err := decode(w, r, &request); err != nil || request.RequestID == "" {
			http.Error(w, "a valid request with request_id is required", http.StatusBadRequest)
			return
		}
		result, err := db.Execute(r.Context(), request)
		writeResult(w, result, err)
	})
	mux.HandleFunc("POST /query", func(w http.ResponseWriter, r *http.Request) {
		var request managedsql.QueryRequest
		if err := decode(w, r, &request); err != nil {
			http.Error(w, "invalid query", http.StatusBadRequest)
			return
		}
		result, err := db.Query(r.Context(), request)
		writeResult(w, result, err)
	})
	return mux
}

func decode(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	decoder := json.NewDecoder(r.Body)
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
		http.Error(w, "operation failed or outcome unknown", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

func run() (resultErr error) {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	runtime, err := managedruntime.OpenFromEnvironment(ctx)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, runtime.Close()) }()
	applicationHandler, err := application(ctx, runtime.Host())
	if err != nil {
		return err
	}
	server := &http.Server{Addr: ":8080", Handler: applicationHandler, ReadHeaderTimeout: 5 * time.Second}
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
