package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestGuardProbeUsesLinearizableRead(t *testing.T) {
	var cfg managedsql.Config
	cfg.Runtime.AdminToken = "private-test"
	cfg.Runtime.ClusterID = "test"
	cfg.Runtime.NodeID = "voter"
	healthy := true
	calls := 0
	handler := managedruntime.GuardProbeHandler(http.NotFoundHandler(), cfg, func(ctx context.Context, q managedsql.QueryRequest) (managedsql.QueryResponse, error) {
		calls++
		if q.Consistency != "linearizable" || q.SQL != "SELECT 1" {
			t.Fatalf("invalid probe read: %+v", q)
		}
		if !healthy {
			return managedsql.QueryResponse{}, errors.New("lost quorum")
		}
		return managedsql.QueryResponse{ConsensusTip: 8, AppliedSlot: 7}, nil
	})
	nonce := strings.Repeat("a", 64)
	req := httptest.NewRequest(http.MethodGet, "/recovery/probe?nonce="+nonce, nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden || calls != 0 {
		t.Fatal("unauthenticated probe reached runtime")
	}
	req.Header.Set("Authorization", "Bearer "+cfg.Runtime.AdminToken)
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	var probe network.RecoveryProbe
	if json.Unmarshal(w.Body.Bytes(), &probe) != nil || !network.VerifyRecoveryProbe(probe, nonce, cfg.Runtime.AdminToken) || !probe.Status.Quorum || probe.Status.CertifiedTip != 8 || probe.Status.AppliedTip != 7 {
		t.Fatal("probe not bound to read result")
	}
	healthy = false
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusServiceUnavailable || calls != 2 {
		t.Fatal("failed read reported quorum")
	}
}
