//go:build cgo

package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func TestGuardedSealErrorRequiresBothCauses(t *testing.T) {
	plain, guarded := &ffiEntry{}, &ffiEntry{guarded: true}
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

func TestGuardForwardProbe(t *testing.T) {
	calls := 0
	h := func(ctx context.Context, authorization, nonce string) (network.RecoveryProbe, error) {
		calls++
		if authorization != "Bearer test-token" {
			return network.RecoveryProbe{}, managedsql.ErrGuardProbeForbidden
		}
		return network.RecoveryProbe{Nonce: nonce, MAC: "opaque-host-mac"}, ctx.Err()
	}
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
	ambiguous := []byte(`{"method":"GET","target":"` + target + `","authorization":[],"authorization":["Bearer test-token"]}`)
	if _, err := forwardProbe(ctx, h, ambiguous); err == nil || calls != 0 {
		t.Fatal("accepted duplicate authorization field")
	}
	if send(ctx, target, auth, auth)["status"] != 403 || send(ctx, "/readyz", auth)["status"] != 403 ||
		send(ctx, "https://untrusted.invalid"+target, auth)["status"] != 403 || calls != 0 {
		t.Fatal("invalid request accepted")
	}
	if send(ctx, target, "bad")["status"] != 403 || calls != 1 {
		t.Fatal("host authentication rejection lost")
	}
	res := send(ctx, target, auth)
	var proof network.RecoveryProbe
	if res["status"] != 200 || strings.Contains(res["body"].(string), auth) ||
		json.Unmarshal([]byte(res["body"].(string)), &proof) != nil || proof.Nonce != nonce || proof.MAC != "opaque-host-mac" || calls != 2 {
		t.Fatal("invalid signed probe")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if send(canceled, target, auth)["status"] != 503 {
		t.Fatal("signed canceled probe")
	}
}
