package client

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/managedsql"
)

func TestMigrationSelectorsValidateCompletePlan(t *testing.T) {
	plan := []types.Migration{{Version: 1, Name: "one", Statements: []types.SQLStatement{{SQL: "CREATE TABLE one (n INTEGER)"}}}, {Version: 2, Name: "two", Statements: []types.SQLStatement{{SQL: "CREATE TABLE two (n INTEGER)"}}}}
	selectors, err := MigrationSelectors(plan)
	if err != nil || len(selectors) != 2 {
		t.Fatalf("selectors=%v err=%v", selectors, err)
	}
	for i, migration := range plan {
		id, err := managedsql.MigrationRequestID(migration)
		if err != nil || selectors[i].Version != migration.Version || selectors[i].RequestID != id {
			t.Fatalf("selector=%+v id=%s err=%v", selectors[i], id, err)
		}
	}
	plan[1].Version = 3
	if _, err := MigrationSelectors(plan); err == nil {
		t.Fatal("accepted gap")
	}
	plan[1].Version = 2
	plan[1].Statements[0].Args = []any{1}
	if _, err := MigrationSelectors(plan); err == nil {
		t.Fatal("accepted unsupported migration arguments")
	}
}

func TestMigrationStatusAndRecoveryAreSeparateAndSingleAttempt(t *testing.T) {
	var statusCalls, recoveryCalls atomic.Int32
	id := strings.Repeat("a", 64)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var selector struct {
			Kind      string `json:"kind"`
			RequestID string `json:"request_id"`
		}
		if json.NewDecoder(r.Body).Decode(&selector) != nil || selector.Kind != "sql" || selector.RequestID != id {
			t.Errorf("selector=%+v", selector)
		}
		switch r.URL.Path {
		case "/v1/sql/status":
			statusCalls.Add(1)
			io.WriteString(w, `{"state":"unknown_or_expired","tip":50}`)
		case "/v1/sql/recover":
			recoveryCalls.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
		}
	}))
	defer s.Close()
	c, _ := NewManagedBearer([]string{s.URL}, "secret", nil, time.Second)
	defer c.Close()
	selector := MigrationSelector{Version: 1, RequestID: id}
	status, err := c.MigrationStatus(context.Background(), selector)
	if err != nil || status.State != "unknown_or_expired" || status.Receipt != nil || status.Tip != 50 {
		t.Fatalf("status=%+v err=%v", status, err)
	}
	if _, err := c.ReconcileMigration(context.Background(), selector); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("recovery error=%v", err)
	}
	if statusCalls.Load() != 1 || recoveryCalls.Load() != 1 {
		t.Fatalf("status=%d recovery=%d", statusCalls.Load(), recoveryCalls.Load())
	}
	if _, err := c.MigrationStatus(context.Background(), MigrationSelector{Version: 1, RequestID: strings.Repeat("A", 64)}); err == nil {
		t.Fatal("noncanonical selector accepted")
	}
}

func TestMigrationStatusRejectsMalformedObservation(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, `{"state":"committed","tip":4}`) }))
	defer s.Close()
	c, _ := NewManagedBearer([]string{s.URL}, "secret", nil, time.Second)
	defer c.Close()
	if _, err := c.MigrationStatus(context.Background(), MigrationSelector{Version: 1, RequestID: strings.Repeat("b", 64)}); err == nil {
		t.Fatal("accepted committed status without receipt")
	}
}
