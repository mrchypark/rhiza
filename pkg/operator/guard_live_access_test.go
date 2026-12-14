package operator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

type liveAccessTestChecks struct {
	testBeforeAckGuards
	allowed bool
	checked int
}

func (g *liveAccessTestChecks) verifyActivationAccess(context.Context) error { return nil }
func (g *liveAccessTestChecks) verifyTargetHostLiveAccess(context.Context) error {
	g.checked++
	if !g.allowed {
		return errors.New("target secret access revoked")
	}
	return nil
}

func TestGuardTargetRevokedAfterInitBlocksSeal(t *testing.T) {
	ctx := t.Context()
	store, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
	a, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	service := incidentService(ref.UID, object{guardManual: ref.UID})
	k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) { _ = json.NewEncoder(w).Encode(service) })
	checks := &liveAccessTestChecks{testBeforeAckGuards: func(context.Context, V1Alpha2GuardScope) error { return nil }, allowed: true}
	// Model an initially successful init-time check, then withdraw access.
	if err := checks.verifyTargetHostLiveAccess(ctx); err != nil {
		t.Fatal(err)
	}
	checks.allowed = false
	g := &guardIntent{version: GuardOnlyVersion, kube: k, path: incidentPath, sourceSpec: a.status.object["spec"], sourceAuthority: a.Authority(), guardChecks: checks}
	if err := g.bind(service, ref, nil); err != nil {
		t.Fatal(err)
	}
	req := V1Alpha2BeforeAckRequest{Source: ref, SourcePrefix: prefix, RequestID: g.requestID(ref), Target: stagedBeforeAckTarget(t, a.status), Guards: g}
	if _, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, bucket, req); err == nil || checks.checked != 2 {
		t.Fatalf("revoked access not rechecked: calls=%d err=%v", checks.checked, err)
	}
	archive, err := recovery.NewAppendOnlyManager(bucket, prefix, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if err := archive.CheckUnsealed(ctx); err != nil {
		t.Fatalf("source sealed: %v", err)
	}
}

func TestGuardProductionLiveAccessFailsClosed(t *testing.T) {
	if err := (&guardWriters{}).verifyTargetHostLiveAccess(t.Context()); err == nil {
		t.Fatal("missing fresh target identity accepted")
	}
}
