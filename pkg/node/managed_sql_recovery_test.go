package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

type lagRecoveryChecker struct {
	managedTestChecker
	req       network.ExecuteRequest
	calls     int
	denyAfter bool
}

func TestManagedSQLFreshAdmissionRequiresLearnedPeerHistory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n, _, tr, _ := terminalRetryFixture(t, nil)
	m, err := materializer.Open(filepath.Join(t.TempDir(), "sql.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	checker := &managedTestChecker{}
	n.material = m
	n.managedStartup = &ManagedStartupConfig{Checker: checker}
	n.opened.Store(true)
	n.server = network.NewServer(n.core, m, "cluster", false, nil)
	t.Cleanup(n.server.Close)
	// Preserve a genuine quorum commit while withholding its decision from a.
	tr.disable("a")
	value, err := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: "peer-only", SQL: "CREATE TABLE peer_only (id INTEGER)"}})
	if err != nil {
		t.Fatal(err)
	}
	slot, _, err := tr.cores["b"].Propose(ctx, value)
	if err != nil {
		t.Fatal(err)
	}
	if n.core.Tip() != 0 || m.Tip() != 0 {
		t.Fatal("target did not retain controlled certified lag")
	}
	req := network.ExecuteRequest{RequestID: "peer-only", SQL: "CREATE TABLE peer_only (id INTEGER)"}
	// With no pending-recovery authority, a committed peer receipt cannot be
	// demanded before normal certified catch-up reaches this local materializer.
	absent, err := n.ResolveManagedSQL(ctx, req)
	if err == nil || absent.Receipt != nil || absent.State != network.ResolveExecuteUnknownOrExpired {
		t.Fatalf("unlearned receipt bypassed recovery authority: %+v %v", absent, err)
	}
	target, _, err := n.core.ReadIndex(ctx)
	if err != nil || target != slot {
		t.Fatalf("quorum did not expose peer tip: %d %v", target, err)
	}
	if err := n.AdmitManaged(ctx); err == nil || n.managedAdmitted.Load() || checker.admissionCalls.Load() != 0 {
		t.Fatalf("unlearned peer history admitted application: %v", err)
	}
	// Deliver the actual certified decision, not fabricated evidence or SQL.
	values, _, err := tr.cores["b"].DecisionsFrom(1, 256)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range values {
		decision, ok := tr.cores["b"].CertifiedValue(v.Slot)
		if !ok {
			t.Fatal("actual certified decision unavailable")
		}
		if err := n.core.AcceptCertifiedValue(decision); err != nil {
			t.Fatal(err)
		}
	}
	if err := n.AdmitManaged(ctx); err != nil {
		t.Fatal(err)
	}
	if n.core.Tip() != slot || m.Tip() != uint64(slot) || !n.managedAdmitted.Load() {
		t.Fatal("certified learning failed or resubmitted SQL")
	}
	retained, err := n.ResolveManagedSQL(ctx, req)
	if err != nil || retained.Receipt == nil || retained.Receipt.Status != types.MutationCommitted || retained.Receipt.Slot != uint64(slot) || n.core.Tip() != slot || m.Tip() != uint64(slot) {
		t.Fatalf("normal certified catch-up did not expose exact retained original: %+v %v", retained, err)
	}
}

func (c *lagRecoveryChecker) ValidateManagedSQLRecovery(_ context.Context, _ ManagedStartupIdentity, req network.ExecuteRequest) error {
	c.calls++
	if req.RequestID != c.req.RequestID || req.SQL != c.req.SQL || c.denyAfter && c.calls > 1 {
		return errors.New("exact live pending recovery denied")
	}
	return nil
}

func TestManagedSQLRecoveryControlledApplyLag(t *testing.T) {
	for _, denyAfter := range []bool{false, true} {
		t.Run(map[bool]string{false: "retained", true: "revoked-after-replay"}[denyAfter], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			// Three genuine registered Core/WAL peers. Deliberately do not start
			// an apply goroutine: only ResolveManagedSQL may drain this lag.
			n, _, tr, _ := terminalRetryFixture(t, nil)
			m, err := materializer.Open(filepath.Join(t.TempDir(), "sql.db"), 1)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.Close() })
			n.material = m
			req := network.ExecuteRequest{RequestID: "lag-original", SQL: "CREATE TABLE applied_once (id INTEGER)"}
			checker := &lagRecoveryChecker{req: req, denyAfter: denyAfter}
			n.managedStartup = &ManagedStartupConfig{Checker: checker}
			n.opened.Store(true)
			n.server = network.NewServer(n.core, m, "cluster", false, nil)
			t.Cleanup(n.server.Close)
			value, err := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: req.RequestID, SQL: req.SQL}})
			if err != nil {
				t.Fatal(err)
			}
			slot, _, err := tr.cores["b"].Propose(ctx, value)
			if err != nil {
				t.Fatal(err)
			}
			before, err := n.server.ResolveExecute(ctx, req)
			if err != nil || before.State != network.ResolveExecuteUnknownOrExpired || before.Receipt != nil || m.Tip() != 0 {
				t.Fatalf("controlled receipt absence: %+v %v tip=%d", before, err, m.Tip())
			}
			peerTip := tr.cores["b"].Tip()
			result, err := n.ResolveManagedSQL(ctx, req)
			if denyAfter {
				if err == nil || result.Receipt != nil {
					t.Fatalf("revocation authorized result: %+v %v", result, err)
				}
			} else if err != nil || result.State != network.ResolveExecuteRetained || result.Receipt == nil || result.Receipt.Slot != uint64(slot) || result.Receipt.Status != types.MutationCommitted {
				t.Fatalf("certified replay did not recover exact receipt: %+v %v", result, err)
			}
			if checker.calls != 2 || m.Tip() != uint64(slot) || n.core.Tip() != slot || tr.cores["b"].Tip() != peerTip {
				t.Fatalf("recovery proposed extra SQL or missed checks: calls=%d applied=%d target=%d peer=%d", checker.calls, m.Tip(), n.core.Tip(), tr.cores["b"].Tip())
			}
			// Even after a denied authorization, the applied original is retained
			// exactly once; resolving locally must not apply a second command.
			after, err := n.server.ResolveExecute(ctx, req)
			if err != nil || after.Receipt == nil || after.Receipt.Slot != uint64(slot) || after.Receipt.Status != types.MutationCommitted || m.Tip() != uint64(slot) {
				t.Fatalf("original execution count/receipt changed: %+v %v", after, err)
			}
		})
	}
}

func TestManagedSQLRestoredCompactionBeyondRecoveryBase(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Build a 3-node cluster, install a fenced generation base at slot 5 (simulating
	// a restored generation), then advance compaction to slot 10 within the same
	// generation anchor lineage (simulating a replacement pod booting from a newer
	// compacted checkpoint as reported in issue #628).
	anchor := sha256.Sum256([]byte("restored-generation-anchor-628"))
	initialBase := quepaxa.FencedGenerationBase{
		ConfigID:   1,
		Index:      5,
		RootHash:   sha256.Sum256([]byte("initial-root-5")),
		PrefixHash: sha256.Sum256([]byte("initial-prefix-5")),
		AnchorHash: anchor,
	}
	compactedBase := quepaxa.FencedGenerationBase{
		ConfigID:   1,
		Index:      10,
		RootHash:   sha256.Sum256([]byte("compacted-root-10")),
		PrefixHash: sha256.Sum256([]byte("compacted-prefix-10")),
		AnchorHash: anchor,
	}

	n, _, _, _ := terminalRetryFixture(t, nil)
	if err := n.core.InstallFencedGenerationBase(ctx, compactedBase); err != nil {
		t.Fatalf("install compacted generation base: %v", err)
	}
	m, err := materializer.Open(filepath.Join(t.TempDir(), "sql.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	// Advance materializer tip to match the compacted floor (slot 10).
	for slot := uint64(1); slot <= 10; slot++ {
		sqlText := "CREATE TABLE IF NOT EXISTS compacted_628 (id INTEGER)"
		batch, err := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: "compacted-" + time.Duration(slot).String(), SQL: sqlText}})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, slot, batch); err != nil {
			t.Fatalf("advance materializer tip to %d: %v", slot, err)
		}
	}
	n.material = m
	n.opened.Store(true)
	n.server = network.NewServer(n.core, m, "cluster", false, nil)
	t.Cleanup(n.server.Close)
	n.managedStartup = &ManagedStartupConfig{
		Checker:            &managedTestChecker{},
		RecoveryAnchorHash: anchor,
		recoveryBase:       initialBase,
	}

	// 1. Monotonic compaction beyond recoveryBase.Index with matching
	// GenerationAnchorHash must pass admission inspection.
	if _, _, _, err := n.inspectManagedApplicationAtCut(ctx, false, true, nil); err != nil {
		t.Fatalf("restored runtime compacted beyond recoveryBase should pass admission: %v", err)
	}

	// 2. Regression below recoveryBase.Index must still fail closed.
	n.managedStartup.recoveryBase.Index = 12
	if _, _, _, err := n.inspectManagedApplicationAtCut(ctx, false, true, nil); err == nil {
		t.Fatal("compaction floor below recoveryBase.Index must fail closed")
	}

	// 3. Mismatched GenerationAnchorHash must still fail closed.
	n.managedStartup.recoveryBase = initialBase
	n.managedStartup.RecoveryAnchorHash = sha256.Sum256([]byte("wrong-anchor"))
	if _, _, _, err := n.inspectManagedApplicationAtCut(ctx, false, true, nil); err == nil {
		t.Fatal("mismatched RecoveryAnchorHash must fail closed")
	}
}
