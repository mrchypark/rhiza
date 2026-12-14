package recovery

import (
	"bytes"
	"context"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

func TestManagedGraphGenerationPhysicalBootstrap(t *testing.T) {
	const policy = sqlpolicy.ManagedGraphRequestMaterializationPolicy
	f := newGraphPreparedFixtureForMembership(t, false)
	ctx := t.Context()
	registration := NewMembershipRecord("mixed", f.bootstrap.Members, "before-ack")
	if err := f.bucket.Upload(ctx, "mixed/voters/membership.json", bytes.NewReader(mustJSON(registration)), objstore.WithIfNotExists()); err != nil {
		t.Fatal(err)
	}
	// Source contains a real paired QCKP and a certified Graph execution
	// exceeding the legacy archive budget. Also preserve SQL and KV receipts.
	sql, err := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: "ddl", SQL: "CREATE TABLE restored (id INTEGER PRIMARY KEY)"}})
	if err != nil {
		t.Fatal(err)
	}
	f.propose(t, sql)
	kv, err := types.EncodeManagedKVCommand(types.KVCommand{RequestID: "kv", Operation: "put", Key: "color", Value: []byte("green")})
	if err != nil {
		t.Fatal(err)
	}
	f.propose(t, kv)
	if err := f.archive.SyncThrough(ctx, f.core, f.core.Tip()); err != nil {
		t.Fatal(err)
	}
	target := quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{{ID: "fresh", PublicKey: testPublicKey("fresh")}}}
	o := ForkOptions{SourcePrefix: "mixed", TargetPrefix: "fresh", SourceBootstrap: f.bootstrap,
		TargetMembers: target.Members, TargetMembership: NewMembershipRecord("fresh", target.Members, "before-ack"),
		OperationID: "graph-recovery", ApplicationProtocol: preparedGraphApplicationProtocol}
	if err := f.archive.SealForRecovery(ctx, o.OperationID); err != nil {
		t.Fatal(err)
	}
	result, err := Fork(ctx, f.bucket, o)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := Fork(ctx, f.bucket, o); err != nil || got != result {
		t.Fatalf("retry: %+v %v", got, err)
	}
	if err := VerifyManagedForkTarget(ctx, f.bucket, o, result); err != nil {
		t.Fatal(err)
	}
	anchor, hash, err := ReadGenerationAnchor(ctx, f.bucket, o.TargetPrefix)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyGenerationAnchorForPolicy(ctx, f.bucket, o.TargetPrefix, o.TargetMembership, hash, sqlpolicy.ManagedRequestMaterializationPolicy); err == nil {
		t.Fatal("SQL-only policy accepted Graph anchor")
	}
	readonly := &haReadOnlyRecordingBucket{Bucket: f.bucket}
	open := func() *ReadOnlyView {
		t.Helper()
		view, err := OpenReadOnlyViewForApplicationProtocol(ctx, readonly, o.TargetPrefix, 1, target, policy, f.window, o.ApplicationProtocol, false)
		if err != nil {
			t.Fatal(err)
		}
		return view
	}
	view := open()
	if view.graphLocator != nil || view.Base() != f.core.Tip() || view.Tip() != view.Base() || len(view.Decisions()) != 0 || view.root == nil || len(view.root.Files) != 2 {
		t.Fatal("new target must bind the paired anchor without a synthesized checkpoint decision")
	}
	restored, err := PrepareReadOnlyRestoreForPolicy(ctx, view, filepath.Join(t.TempDir(), "restored"), policy, f.window)
	if err != nil {
		t.Fatal(err)
	}
	m, err := materializer.OpenManagedSQLKVGraphWithAppendOnlyOriginals(restored.SQLitePath, 1, f.window)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	wantHistory, err := f.state.ManagedGraphHistory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := m.ManagedGraphHistory(ctx); err != nil || got != wantHistory {
		t.Fatalf("paired history: %v", err)
	}
	if rows, err := m.GraphQuery(ctx, "MATCH (n:Item) RETURN n.id", nil); err != nil || len(rows.Rows) != 2 {
		t.Fatalf("restored Graph rows: %v", err)
	}
	if events, _, err := m.GraphReadStream(ctx, "events", 0, 10, 0); err != nil || len(events) != 2 {
		t.Fatalf("restored Graph events: %v", err)
	}
	for id, kind := range map[string]types.MutationKind{"base": types.MutationGraph, "suffix": types.MutationGraph, "ddl": types.MutationSQL, "kv": types.MutationKV} {
		want, found, err := f.state.RetainedRequestOriginal(ctx, kind, id)
		if err != nil || !found || want.Receipt.Status != types.MutationCommitted {
			t.Fatalf("missing producer receipt %q: %v", id, err)
		}
		got, found, err := m.RetainedRequestOriginal(ctx, kind, id)
		if err != nil || !found || !reflect.DeepEqual(want, got) {
			t.Fatalf("changed original or receipt %q: %v", id, err)
		}
	}
	// The target certifies a later checkpoint under its own identity. CURRENT
	// must not move an older captured HEAD past the generation anchor.
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	core, err := quepaxa.New(quepaxa.Config{NodeID: "fresh", Cluster: target, WAL: wal, ValidateValue: types.ValidateManagedGraphExecutionPolicy})
	if err != nil {
		t.Fatal(err)
	}
	if err := core.InstallFencedGenerationBase(ctx, quepaxa.FencedGenerationBase{ConfigID: 1, Index: view.Tip(), PrefixHash: view.PrefixHash(), RootHash: mustGenerationHash(anchor.Checkpoint.RootHash), AnchorHash: hash}); err != nil {
		t.Fatal(err)
	}
	cp, err := checkpoint.NewAppendOnlyManagerForPolicy(f.bucket, o.TargetPrefix, "", policy, 1)
	if err != nil {
		t.Fatal(err)
	}
	core.SetCheckpointValidator(func(ctx context.Context, s quepaxa.CheckpointSeal) error {
		return cp.Verify(ctx, uint64(s.Index), s.RootHash, s.StateHash)
	})
	archive, err := NewAppendOnlyManagerWithValueValidator(f.bucket, o.TargetPrefix, 1, types.ValidateManagedGraphExecutionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if err := archive.Load(ctx); err != nil {
		t.Fatal(err)
	}
	next := &mixedRecoveryFixture{ctx: ctx, core: core, state: m, archive: archive, cp: cp}
	next.propose(t, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{7}))
	if err := archive.SyncThrough(ctx, core, core.Tip()); err != nil {
		t.Fatal(err)
	}
	if v := open(); v.Tip() != core.Tip() || v.Base() != view.Base() {
		t.Fatal("anchor plus suffix lost")
	}
	publishGraphForkCheckpoint(t, next, hash)
	if v := open(); v.graphLocator == nil || v.Base() <= view.Base() || v.Tip() != core.Tip() {
		t.Fatal("certified target locator not selected")
	}
	fixed, err := OpenReadOnlyViewAtHeadForApplicationProtocol(ctx, readonly, o.TargetPrefix, 1, target, view.CapturedHead(), policy, f.window, o.ApplicationProtocol, false)
	if err != nil || fixed.Tip() != view.Tip() || fixed.Base() != view.Base() {
		t.Fatalf("target CURRENT moved fixed anchor: %v", err)
	}
	if readonly.mutations != 0 {
		t.Fatal("read-only verification mutated archive")
	}
}

func publishGraphForkCheckpoint(t *testing.T, f *mixedRecoveryFixture, anchor [32]byte) {
	t.Helper()
	files, cut, release, err := f.state.CheckpointFilesAt(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	var sources []checkpoint.Source
	for _, file := range files {
		sources = append(sources, checkpoint.Source{Role: string(file.Role), Path: file.Path})
	}
	root, err := f.cp.CreateManagedGraphCandidate(f.ctx, sources, cut)
	if err != nil {
		t.Fatal(err)
	}
	index := quepaxa.Slot(cut)
	prefix, ok := f.core.PrefixHash(index)
	if !ok {
		t.Fatal("target prefix unavailable")
	}
	next, following, err := f.core.CheckpointLeaderOrders(index)
	if err != nil {
		t.Fatal(err)
	}
	seal := quepaxa.CheckpointSeal{ConfigID: 1, Index: index, PrefixHash: prefix, RootHash: root.RootHash, StateHash: root.Hash, GenerationAnchorHash: anchor, NextLeaderOrder: next, FollowingLeaderOrder: following}
	if err := f.core.PrepareCheckpoint(f.ctx, seal); err != nil {
		t.Fatal(err)
	}
	value, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}
	f.propose(t, value)
	if err := f.archive.SyncThrough(f.ctx, f.core, f.core.Tip()); err != nil {
		t.Fatal(err)
	}
	d, ok := f.core.CertifiedValue(f.core.Tip())
	if !ok {
		t.Fatal("target QCKP unavailable")
	}
	if err := f.cp.PromoteManagedGraphLocator(f.ctx, checkpoint.ManagedGraphLocator{Policy: int(sqlpolicy.ManagedGraphRequestMaterializationPolicy), Index: cut, RootHash: root.RootHash, SealDecisionSlot: uint64(d.Slot), SealDecisionHash: d.Hash}); err != nil {
		t.Fatal(err)
	}
}
