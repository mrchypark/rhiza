package operator

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func TestBeforeAckLiveDeltaDrainBoundary(t *testing.T) {
	ctx := t.Context()
	var archive *recovery.Manager
	var core *quepaxa.Core
	store, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck, func(m *recovery.Manager, c *quepaxa.Core) { archive, core = m, c })
	before, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	req := V1Alpha2BeforeAckRequest{Source: ref, SourcePrefix: prefix, RequestID: "live", Target: stagedBeforeAckTarget(t, before.status)}
	req.Guards = testBeforeAckGuards(func(context.Context, V1Alpha2GuardScope) error { return nil })
	block := errors.New("client requests still active")
	req.liveDrain = func(context.Context) error { return block }
	if _, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, bucket, req); !errors.Is(err, block) {
		t.Fatalf("failed drain: %v", err)
	}
	unchanged, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil || unchanged.status.resourceVersion != before.status.resourceVersion || hasV1Alpha2Transition(unchanged.Transition()) {
		t.Fatalf("failed drain reserved source: %v", err)
	}
	if err := archive.Load(ctx); err != nil || archive.Sealed() {
		t.Fatalf("source unavailable after failed drain: %v", err)
	}
	start := core.Tip()
	publish := func(id, sql string) error {
		raw, err := types.EncodeSQLBatchItem(types.SQLCommand{RequestID: id, SQL: sql})
		if err != nil {
			return err
		}
		if _, _, err := core.Propose(ctx, types.AssembleSQLBatch([][]byte{raw})); err != nil {
			return err
		}
		return archive.SyncThrough(ctx, core, core.Tip())
	}
	checks := 0
	req.Guards = testBeforeAckGuards(func(context.Context, V1Alpha2GuardScope) error {
		checks++
		if checks == 2 {
			return publish("live-create", "CREATE TABLE transfer (id INTEGER)")
		}
		return nil
	})
	drains := 0
	req.liveDrain = func(context.Context) error {
		drains++
		if checks != 2 || core.Tip() != start+1 {
			t.Fatalf("drain preceded live rehearsal: checks=%d tip=%d", checks, core.Tip())
		}
		// An already admitted request finishes before the seal CAS.
		return publish("last-source", "INSERT INTO transfer VALUES (27)")
	}
	got, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, bucket, req)
	if err != nil || got.Cut.Tip != uint64(start+2) || drains != 1 {
		t.Fatalf("cut=%+v drains=%d: %v", got, drains, err)
	}
	again, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, bucket, req)
	if err != nil || again != got || drains != 1 {
		t.Fatalf("resume=%+v drains=%d: %v", again, drains, err)
	}
	if err := VerifyV1Alpha2BeforeAckTarget(ctx, store, bucket, req, got); err != nil {
		t.Fatal(err)
	}
	boot := req.Target.Bootstrap
	policy, window, err := types.ManagedApplicationPolicy(boot.EvidenceFormat)
	if err != nil {
		t.Fatal(err)
	}
	target := quepaxa.Cluster{ConfigID: 1, Members: beforeAckMembers(boot)}
	view, err := recovery.OpenReadOnlyViewForApplicationProtocol(ctx, bucket, got.TargetPrefix, 1, target, policy, window, boot.EvidenceFormat, boot.Reconfiguration)
	if err != nil {
		t.Fatal(err)
	}
	local, err := recovery.PrepareReadOnlyRestoreForPolicy(ctx, view, filepath.Join(t.TempDir(), "final"), policy, window)
	if err != nil {
		t.Fatal(err)
	}
	db, err := materializer.OpenManagedSQLKVWithAppendOnlyOriginals(local.SQLitePath, 1, window)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.QueryResult(ctx, "SELECT id FROM transfer", nil)
	if err != nil || len(rows.Rows) != 1 || rows.Rows[0][0] != int64(27) {
		t.Fatalf("final non-idempotent insert: %+v %v", rows, err)
	}
	for _, id := range []string{"live-create", "last-source"} {
		receipt, found, err := db.MutationReceipt(ctx, types.MutationSQL, id)
		if err != nil || !found || receipt.Status != types.MutationCommitted {
			t.Fatalf("missing receipt %s: %+v %v", id, receipt, err)
		}
	}
}
