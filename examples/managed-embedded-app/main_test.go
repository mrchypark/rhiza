package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/pkg/managedsql"
)

type fakeDB struct {
	ready          error
	write          managedsql.ExecuteRequest
	migrationError error
	migrations     []managedsql.Migration
}

func TestInvalidModeOrPVCNeverFallsBack(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "voter.json")
	t.Setenv("RHIZA_DATA_DIR", filepath.Join(dir, "unexpected"))
	for _, mode := range []string{"wrong", "managed", "direct"} {
		t.Setenv("RHIZA_APP_MODE", mode)
		t.Setenv("RHIZA_PVC_CONFIG", path)
		if _, _, err := openDatabase(t.Context()); err == nil {
			t.Fatalf("accepted missing PVC file in mode %q", mode)
		}
	}
	for _, body := range []string{"null", "{}", "{\"Local\":true}", "{\"unknown\":true}", "{}{}"} {
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := directConfig(path); err == nil {
			t.Fatalf("accepted invalid config %s", body)
		}
	}
}

func TestDirectSchemaAndReopen(t *testing.T) {
	for _, env := range os.Environ() {
		key, _, _ := strings.Cut(env, "=")
		if strings.HasPrefix(key, "RHIZA_") {
			t.Setenv(key, "")
			if err := os.Unsetenv(key); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Setenv("RHIZA_APP_MODE", "direct")
	t.Run("local", func(t *testing.T) {
		t.Setenv("RHIZA_LOCAL", "true")
		if cfg, err := directConfig(""); err != nil || !cfg.Local || cfg.PeerAddr != "" {
			t.Fatalf("local mode must not start a peer: %v", err)
		}
		checkDirectSchemaAndReopen(t)
	})
	t.Run("single-voter", func(t *testing.T) {
		t.Setenv("RHIZA_BIND_ADDR", "127.0.0.1:0")
		t.Setenv("RHIZA_PEER_ADDR", "127.0.0.1:0")
		checkDirectSchemaAndReopen(t)
	})
}

func checkDirectSchemaAndReopen(t *testing.T) {
	t.Helper()
	t.Setenv("RHIZA_DATA_DIR", t.TempDir())
	for i := 0; i < 2; i++ {
		func() {
			db, closeDB, err := openDatabase(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := closeDB(); err != nil {
					t.Error(err)
				}
			}()
			h, err := application(t.Context(), db)
			if err != nil {
				t.Fatal(err)
			}
			request := func(path, body string) string {
				t.Helper()
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
				if w.Code != http.StatusOK {
					t.Fatalf("%s returned %d", path, w.Code)
				}
				return w.Body.String()
			}
			if i == 0 {
				request("/execute", "{\"request_id\":\"w1\",\"sql\":\"INSERT INTO application_items VALUES (1, 'ok', 'note-v2')\"}")
			}
			if !strings.Contains(request("/query", "{\"sql\":\"SELECT note FROM application_items\",\"consistency\":\"linearizable\"}"), "note-v2") {
				t.Fatal("missing v2 row")
			}
		}()
	}
}

func (db *fakeDB) Migrate(_ context.Context, plan []managedsql.Migration) error {
	db.migrations = plan
	return db.migrationError
}

func TestApplicationRequiresSchemaInitialization(t *testing.T) {
	failed := errors.New("migration failed")
	db := &fakeDB{migrationError: failed}
	if h, err := application(context.Background(), db); !errors.Is(err, failed) || h != nil {
		t.Fatalf("application exposed before schema success: handler=%v err=%v", h, err)
	}
	if len(db.migrations) != 2 || db.migrations[0].Version != 1 || db.migrations[1].Version != 2 {
		t.Fatalf("startup plan changed: %+v", db.migrations)
	}
	db.migrationError = nil
	h, err := application(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("initialized app status=%d", w.Code)
	}
	db.ready = errors.New("quorum unavailable")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("runtime readiness lost after startup: status=%d", w.Code)
	}
}

func (db *fakeDB) Ready(context.Context) error { return db.ready }
func (db *fakeDB) Execute(_ context.Context, req managedsql.ExecuteRequest) (managedsql.ExecuteResponse, error) {
	db.write = req
	return managedsql.ExecuteResponse{}, nil
}
func (db *fakeDB) Query(context.Context, managedsql.QueryRequest) (managedsql.QueryResponse, error) {
	return managedsql.QueryResponse{}, nil
}

func TestReadinessAndWriteIdentity(t *testing.T) {
	db := &fakeDB{ready: errors.New("not ready")}
	h := handler(db)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("unready status = %d", w.Code)
	}
	db.ready = nil
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("ready status = %d", w.Code)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/execute", strings.NewReader(`{"request_id":"stable-id","sql":"INSERT INTO t VALUES (1)"}`)))
	if w.Code != http.StatusOK || db.write.RequestID != "stable-id" {
		t.Fatalf("write status = %d, request = %+v", w.Code, db.write)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/execute", strings.NewReader(`{"sql":"INSERT INTO t VALUES (1)"}`)))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("missing ID status = %d", w.Code)
	}
}
