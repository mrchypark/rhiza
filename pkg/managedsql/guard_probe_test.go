package managedsql

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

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
		dl, ok := ctx.Deadline()
		if !ok || q.Consistency != "linearizable" || q.SQL != "SELECT 1" {
			t.Fatal("invalid probe read")
		}
		if remaining := time.Until(dl); remaining <= 2*time.Second || remaining > 5*time.Second+200*time.Millisecond {
			t.Fatalf("unexpected default guard probe deadline remaining=%s (want ~5s)", remaining)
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

func TestGuardProbeBindsCurrentMembership(t *testing.T) {
	cfg := Config{ExperimentalGenerationGuard: true}
	cfg.Runtime.AdminToken = "test"
	cfg.Runtime.ClusterID = "cluster"
	cfg.Runtime.NodeID = "node-a"
	cfg.Runtime.ObjStoreDurability = "before-ack"
	nonce := strings.Repeat("b", 64)
	query := func(context.Context, QueryRequest) (QueryResponse, error) {
		return QueryResponse{ConsensusTip: 5, AppliedSlot: 5}, nil
	}
	members := []network.VoterRecoveryMember{{NodeID: "node-a", PeerURL: "quic://127.0.0.10:9090"}, {NodeID: "node-b", PeerURL: "quic://127.0.0.11:9090"}, {NodeID: "node-c", PeerURL: "quic://127.0.0.12:9090"}}
	var flushedTip uint64
	probe, err := guardProbeWithMembership(t.Context(), cfg, query, func(context.Context) (uint64, []network.VoterRecoveryMember, error) {
		return 7, members, nil
	}, func(_ context.Context, tip uint64) error {
		flushedTip = tip
		return nil
	}, nil, "Bearer test", nonce)
	if err != nil || flushedTip != 5 || !network.VerifyRecoveryProbe(probe, nonce, cfg.Runtime.AdminToken) || probe.Status.ConfigID != 7 || !reflect.DeepEqual(probe.Status.Members, members) {
		t.Fatalf("membership or flush not bound into signed probe: tip=%d %+v err=%v", flushedTip, probe.Status, err)
	}
	if _, err := guardProbeWithMembership(t.Context(), cfg, query, func(context.Context) (uint64, []network.VoterRecoveryMember, error) {
		return 0, nil, nil
	}, nil, nil, "Bearer test", nonce); err == nil {
		t.Fatal("missing guard membership was accepted")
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
	for op, err := range map[string]error{
		"plan":    plan,
		"replace": h.ReplaceVoter(ctx, operator.V1Alpha2RepairPlan{}),
	} {
		if !errors.Is(err, errGuardMembership) {
			t.Errorf("%s reached membership control: %v", op, err)
		}
	}
	if err := h.LeaveVoter(ctx, LeaveVoterRequest{}); err == nil {
		t.Error("empty leave succeeded")
	}
	if _, err := h.CaptureRepairHandoff(ctx, "repair"); err == nil {
		t.Fatal("unapproved guard repair handoff succeeded")
	}
	if err := h.AddRepairVoter(ctx, "repair", "wal"); err == nil {
		t.Fatal("unapproved guard repair add succeeded")
	}
	if err := h.RemoveRepairVoter(ctx, "repair"); err == nil {
		t.Fatal("unapproved guard repair remove succeeded")
	}
	if _, err := h.ReconcileExternalReplicas(ctx); err == nil {
		t.Fatal("unbacked guard scale reconciliation succeeded")
	}
}
