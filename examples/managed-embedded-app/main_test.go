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
	ready error
	write managedsql.ExecuteRequest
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
