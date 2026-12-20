// Command partition-learner is an isolated test fixture. Do not expose the
// test mutations or unauthenticated read endpoints on a public network.
package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/partition"
)

const (
	selected = "A"
)

var table = "read_items"

type countedResponse struct {
	http.ResponseWriter
	bytes *atomic.Int64
}

func (w countedResponse) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	w.bytes.Add(int64(n))
	return n, err
}

func voter(ctx context.Context, h *managedsql.Host, token, fixtureToken string) (http.Handler, error) {
	err := h.Migrate(ctx, []managedsql.Migration{{
		Version: 1, Name: "partition-items",
		Statements: []rhiza.SQLStatement{{SQL: "CREATE TABLE read_items (partition_id TEXT NOT NULL COLLATE NOCASE, key TEXT NOT NULL, value BLOB NOT NULL, PRIMARY KEY(partition_id,key))"}},
	}})
	if err != nil {
		return nil, errors.New("partition migration failed")
	}
	source, err := partition.ManagedSource(h, selected, table)
	if err != nil {
		return nil, errors.New("partition source initialization failed")
	}
	mux := http.NewServeMux()
	var calls, transferred atomic.Int64
	snapshots := partition.SnapshotHandler(token, func(ctx context.Context) (partition.Snapshot, error) {
		calls.Add(1)
		snapshot, err := source(ctx)
		if err != nil {
			log.Printf("partition stage=source_query error_type=%T", err)
		}
		return snapshot, err
	})
	mux.HandleFunc("GET /partition", func(w http.ResponseWriter, r *http.Request) {
		snapshots.ServeHTTP(countedResponse{w, &transferred}, r)
	})
	mux.HandleFunc("GET /fixture/counters", func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+fixtureToken)) != 1 {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		fmt.Fprintf(w, "{\"queries\":%d,\"bodyBytes\":%d}", calls.Load(), transferred.Load())
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := h.Ready(r.Context()); err != nil {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
		}
	})
	mux.HandleFunc("POST /fixture", func(w http.ResponseWriter, r *http.Request) {
		if len(r.Header.Values("Authorization")) != 1 ||
			subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+fixtureToken)) != 1 {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		step := r.URL.Query().Get("step")
		req := managedsql.ExecuteRequest{RequestID: "partition-fixture-" + step}
		switch step {
		case "seed":
			req.SQL = "INSERT INTO read_items VALUES ('A','item',CAST('first' AS BLOB)),('B','item',CAST('other' AS BLOB))"
		case "update":
			req.SQL = "UPDATE read_items SET value=CAST('second' AS BLOB) WHERE partition_id='A' AND key='item' RETURNING key"
			req.RequireOne, req.WantRows = true, true
		case "delete":
			req.SQL = "DELETE FROM read_items WHERE partition_id='A' AND key='item' RETURNING key"
			req.RequireOne, req.WantRows = true, true
		default:
			http.Error(w, "unknown fixture step", http.StatusBadRequest)
			return
		}
		resp, err := h.Execute(r.Context(), req)
		if err != nil {
			var rejected *managedsql.SQLNotSubmittedError
			if errors.As(err, &rejected) && rejected.Stage == managedsql.SQLStageValidation {
				http.Error(w, "invalid fixture command", http.StatusInternalServerError)
				return
			}
			log.Printf("partition stage=fixture_execute error_type=%T", err)
			http.Error(w, "fixture failed or outcome unknown", http.StatusServiceUnavailable)
			return
		}
		if resp.Status != rhiza.MutationCommitted || (req.RequireOne && (len(resp.Statements) != 1 ||
			len(resp.Statements[0].Rows) != 1 || len(resp.Statements[0].Rows[0]) != 1 || resp.Statements[0].Rows[0][0] != "item")) {
			http.Error(w, "unexpected fixture result", http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	return managedruntime.GuardProbeHandler(mux, h.GuardProbe), nil
}

func reader(l *partition.Learner) http.Handler {
	mux := http.NewServeMux()
	// The test driver starts the first refresh explicitly via /sync.
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /sync", func(w http.ResponseWriter, r *http.Request) {
		if err := l.Sync(r.Context()); err != nil {
			log.Printf("partition stage=sync error_type=%T", err)
			http.Error(w, "sync failed", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /read", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		mode := q.Get("mode")
		if mode != "local" && mode != "linearizable" {
			http.Error(w, "invalid consistency", http.StatusBadRequest)
			return
		}
		var value []byte
		var found bool
		var err error
		switch q.Get("api") {
		case "kv":
			value, found, err = l.Get(r.Context(), "item", mode)
		case "sql":
			var resp network.QueryResponse
			resp, err = l.Query(r.Context(), network.QueryRequest{SQL: "SELECT value FROM " + table + " WHERE key='item'", Consistency: mode})
			if err == nil && len(resp.Rows) != 0 {
				if len(resp.Rows) == 1 && len(resp.Rows[0]) == 1 {
					value, found = resp.Rows[0][0].([]byte)
				}
				if !found {
					err = errors.New("unexpected partition rows")
				}
			}
		default:
			http.Error(w, "invalid API", http.StatusBadRequest)
			return
		}
		if err != nil {
			log.Printf("partition stage=read error_type=%T", err)
			http.Error(w, "read failed", http.StatusServiceUnavailable)
			return
		}
		if !found {
			value = []byte("missing")
		}
		_, _ = w.Write(value)
	})
	return mux
}

// Guarded workloads reserve RHIZA_* for the operator. Use app-owned names
// for the guarded example; the ordinary example supplies the legacy names.
func appEnv(name string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return os.Getenv("RHIZA_" + name)
}

func openLearner(endpoint, token string) (*partition.Learner, error) {
	svc, sourceUID := os.Getenv("PARTITION_SERVICE_UID"), os.Getenv("PARTITION_SOURCE_UID")
	if svc != "" || sourceUID != "" {
		k, err := operator.NewInCluster("")
		if err != nil {
			return nil, err
		}
		return partition.NewGuardedLearner(selected, table, partition.GuardConfig{
			Kubernetes: k, Endpoint: endpoint, Token: token, ServiceUID: svc, SourceUID: sourceUID,
		})
	}
	source, err := partition.RemoteSource(endpoint, token)
	if err != nil {
		return nil, err
	}
	return partition.NewLearner(selected, table, source)
}

func run() (result error) {
	if os.Getenv("PARTITION_NATIVE") == "true" {
		table = "native_kv"
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	token := appEnv("PARTITION_TOKEN")
	if token == "" || strings.ContainsAny(token, " \r\n\t") {
		return errors.New("missing or invalid partition token")
	}
	var handler http.Handler
	url := appEnv("PARTITION_URL")
	if svc := os.Getenv("RHIZA_PARTITION_SOURCE_SERVICE"); svc != "" {
		// This fixed fixture serves one partition, never arbitrary targets.
		if svc != "voters" || url != "" || os.Getenv("RHIZA_PARTITION") != selected ||
			os.Getenv("RHIZA_PARTITION_TABLE") != table || os.Getenv("RHIZA_PARTITION_KIND") != "sql" {
			return errors.New("unsupported fixture reader spec")
		}
		url = "http://voters:8080/partition"
	}
	if url != "" {
		l, err := openLearner(url, token)
		if err != nil {
			return errors.New("partition learner initialization failed")
		}
		defer func() {
			if err := l.Close(); err != nil {
				result = errors.Join(result, errors.New("partition learner close failed"))
			}
		}()
		handler = reader(l)
	} else {
		fixtureToken := appEnv("FIXTURE_TOKEN")
		if fixtureToken == "" || fixtureToken == token || strings.ContainsAny(fixtureToken, " \r\n\t") {
			return errors.New("separate fixture token required")
		}
		runtime, openErr := managedruntime.OpenFromEnvironment(ctx)
		if openErr != nil {
			return errors.New("managed runtime open failed")
		}
		defer func() {
			if err := runtime.Close(); err != nil {
				result = errors.Join(result, errors.New("managed runtime close failed"))
			}
		}()
		var err error
		if table == "native_kv" {
			handler, err = nativeVoter(runtime.Host(), token, fixtureToken)
		} else {
			handler, err = voter(ctx, runtime.Host(), token, fixtureToken)
		}
		if err != nil {
			return err
		}
	}
	server := &http.Server{Addr: ":8080", Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return server.Shutdown(drain)
	}
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
