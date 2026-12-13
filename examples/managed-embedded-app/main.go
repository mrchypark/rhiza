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
	"os"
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

type directDB struct{ *rhiza.DB }

func (db directDB) Ready(ctx context.Context) error {
	if !db.DB.Ready() {
		return errors.New("initial catch-up incomplete")
	}
	return ctx.Err()
}

func directConfig(path string) (rhiza.Config, error) {
	if path == "" {
		return rhiza.ConfigFromEnv()
	}
	file, err := os.Open(path)
	if err != nil {
		return rhiza.Config{}, err
	}
	defer file.Close()
	var cfg rhiza.Config
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if decoder.Decode(&cfg) != nil || decoder.Decode(new(any)) != io.EOF ||
		cfg.Local || cfg.NodeID == "" || cfg.ClusterID == "" || cfg.DataDir == "" || len(cfg.Members) < 3 {
		return rhiza.Config{}, errors.New("invalid PVC voter configuration")
	}
	return cfg, nil
}

func openDatabase(ctx context.Context) (database, func() error, error) {
	path, configured := os.LookupEnv("RHIZA_PVC_CONFIG")
	switch os.Getenv("RHIZA_APP_MODE") {
	case "", "managed":
		if configured {
			return nil, nil, errors.New("RHIZA_PVC_CONFIG requires direct mode")
		}
		rt, err := managedruntime.OpenFromEnvironment(ctx)
		if err != nil {
			return nil, nil, err
		}
		return rt.Host(), rt.Close, nil
	case "direct":
		if configured && path == "" {
			return nil, nil, errors.New("empty RHIZA_PVC_CONFIG")
		}
	default:
		return nil, nil, errors.New("invalid RHIZA_APP_MODE")
	}
	cfg, err := directConfig(path)
	if err != nil {
		return nil, nil, err
	}
	db, err := rhiza.Open(ctx, cfg)
	if err != nil {
		return nil, nil, err
	}
	// Keep peers reachable while waiting; never retry an uncertain migration.
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for !db.Ready() {
		select {
		case <-ctx.Done():
			return nil, nil, errors.Join(ctx.Err(), db.Close())
		case <-ticker.C:
		}
	}
	return directDB{db}, db.Close, nil
}

func run() (resultErr error) {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	db, closeDB, err := openDatabase(ctx)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, closeDB()) }()
	applicationHandler, err := application(ctx, db)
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
