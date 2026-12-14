//go:build cgo

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func TestGuardedSealErrorRequiresBothCauses(t *testing.T) {
	plain, guarded := &ffiEntry{}, &ffiEntry{guarded: &managedruntime.Runtime{}}
	both := errors.Join(rhiza.ErrDurabilityUnavailable, recovery.ErrArchiveSealed, errors.New("private"))
	for _, op := range []string{"query", "execute"} {
		if got := guarded.operationError(op, both); got.Code != "archive_sealed" || got.Message != "archive sealed" {
			t.Fatal("missing sanitized seal error")
		}
		if plain.operationError(op, both).Code == "archive_sealed" ||
			guarded.operationError(op, rhiza.ErrDurabilityUnavailable).Code == "archive_sealed" ||
			guarded.operationError(op, recovery.ErrArchiveSealed).Code == "archive_sealed" ||
			guarded.operationError(op, errors.Join(both, rhiza.ErrCommitUnknown)).Code != "commit_unknown" {
			t.Fatal("misclassified guarded failure")
		}
	}
}

func TestGuardedOpenRequiresManagedEnvironment(t *testing.T) {
	t.Setenv("RHIZA_APP_MODE", "direct")
	for _, v := range []string{"", operator.GuardOnlyVersion} {
		t.Setenv(operator.GenerationGuardEnv, v)
		for _, input := range []string{"{\"guarded_from_env\":true}", "{\"guarded_from_env\":true,\"runtime_profile\":\"override\"}"} {
			if responseErrorCode(t, goOpenManaged([]byte(input))) != "invalid_request" {
				t.Fatal("accepted direct or custom guarded configuration")
			}
		}
	}
}

func TestGuardForwardSignedProbe(t *testing.T) {
	var cfg managedsql.Config
	cfg.Runtime.AdminToken = "test-token"
	cfg.Runtime.NodeID = "verified"
	calls := 0
	h := managedruntime.GuardProbeHandler(http.NotFoundHandler(), cfg, func(ctx context.Context, q managedsql.QueryRequest) (managedsql.QueryResponse, error) {
		calls++
		if q.Consistency != "linearizable" || q.SQL != "SELECT 1" {
			t.Fatal("not live")
		}
		return managedsql.QueryResponse{AppliedSlot: 9}, ctx.Err()
	})
	nonce := strings.Repeat("1", 64)
	target := "/recovery/probe?nonce=" + nonce
	auth := "Bearer test-token"
	send := func(ctx context.Context, path string, headers ...string) map[string]any {
		raw, _ := json.Marshal(map[string]any{"method": "GET", "target": path, "authorization": headers})
		v, err := forwardProbe(ctx, h, raw)
		if err != nil {
			t.Fatal(err)
		}
		return v.(map[string]any)
	}
	ctx := t.Context()
	if send(ctx, target, auth, auth)["status"] != 403 || send(ctx, target, "bad")["status"] != 403 || send(ctx, "/readyz", auth)["status"] != 403 || calls != 0 {
		t.Fatal("invalid request accepted")
	}
	res := send(ctx, target, auth)
	var proof network.RecoveryProbe
	if res["status"] != 200 || json.Unmarshal([]byte(res["body"].(string)), &proof) != nil || !network.VerifyRecoveryProbe(proof, nonce, cfg.Runtime.AdminToken) || proof.Status.NodeID != "verified" || proof.Status.AppliedTip != 9 || calls != 1 {
		t.Fatal("invalid signed probe")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if send(canceled, target, auth)["status"] != 503 {
		t.Fatal("signed canceled probe")
	}
}
