package managedsql

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
)

func TestGuardProbeUsesLinearizableRead(t *testing.T) {
	cfg := Config{ExperimentalGenerationGuard: true}
	cfg.Runtime.AdminToken = "test"
	nonce := strings.Repeat("a", 64)
	calls := 0
	query := func(ctx context.Context, q QueryRequest) (QueryResponse, error) {
		calls++
		if _, ok := ctx.Deadline(); !ok || q.Consistency != "linearizable" || q.SQL != "SELECT 1" {
			t.Fatal("invalid probe read")
		}
		return QueryResponse{ConsensusTip: 8, AppliedSlot: 7}, nil
	}
	for _, tc := range []struct{ auth, nonce string }{
		{"", nonce}, {"Bearer wrong", nonce}, {"Bearer test", nonce[:62]}, {"Bearer test", strings.Repeat("x", 64)},
	} {
		if _, err := guardProbe(t.Context(), cfg, query, tc.auth, tc.nonce); !errors.Is(err, ErrGuardProbeForbidden) {
			t.Fatal("invalid probe accepted")
		}
	}
	if _, err := guardProbe(t.Context(), Config{Runtime: cfg.Runtime}, query, "Bearer test", nonce); !errors.Is(err, ErrGuardProbeForbidden) || calls != 0 {
		t.Fatal("unauthorized or unguarded probe reached runtime")
	}
	probe, err := guardProbe(t.Context(), cfg, query, "Bearer test", nonce)
	if err != nil || calls != 1 || !network.VerifyRecoveryProbe(probe, nonce, cfg.Runtime.AdminToken) ||
		!probe.Status.Quorum || probe.Status.CertifiedTip != 8 || probe.Status.AppliedTip != 7 {
		t.Fatal("probe not bound to guarded read result", err)
	}
}

func TestGuardHostRejectsStrippedConfig(t *testing.T) {
	cfg := Config{Store: &operator.V1Alpha2StatusStore{}, PodUID: "pod"}
	cfg.Plan.ApplicationProtocol = sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
	cfg.Plan.EvidenceFormat = cfg.Plan.ApplicationProtocol
	cfg.Plan.AssignmentID = "guard-v1-" + strings.Repeat("a", 64)
	check := func(want error) {
		t.Helper()
		if h, err := Open(t.Context(), cfg); h != nil || !errors.Is(err, want) {
			t.Fatalf("wanted %v before storage open, got %v", want, err)
		}
	}
	check(errGuardBinding)
	cfg.ExperimentalGenerationGuard = true
	cfg.Ref.Name = "rhiza-dr-target"
	check(errGuardBinding)
	cfg.RecoveryAnchorHash[0] = 1
	cfg.RepairOrigin = []byte("repair")
	check(errGuardMembership)
}

func TestGuardHostRejectsMembershipControl(t *testing.T) {
	h := &Host{cfg: Config{ExperimentalGenerationGuard: true}}
	ctx := t.Context()
	_, plan := h.PlanVoterReplacement(ctx, operator.V1Alpha2RepairPodRequest{}, nil)
	_, handoff := h.CaptureRepairHandoff(ctx, "repair")
	_, scale := h.ReconcileExternalReplicas(ctx)
	for op, err := range map[string]error{
		"plan": plan, "handoff": handoff, "scale": scale,
		"leave":   h.LeaveVoter(ctx, LeaveVoterRequest{}),
		"replace": h.ReplaceVoter(ctx, operator.V1Alpha2RepairPlan{}),
		"add":     h.AddRepairVoter(ctx, "repair", "wal"),
		"remove":  h.RemoveRepairVoter(ctx, "repair"),
	} {
		if !errors.Is(err, errGuardMembership) {
			t.Errorf("%s reached membership control: %v", op, err)
		}
	}
}
