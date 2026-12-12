package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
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
