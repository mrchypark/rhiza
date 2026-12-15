package recovery

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

// buildSourceWithSQL creates a source archive with a SQL user table, a graph
// mutation, and a certified checkpoint. Returns bucket, source prefix, and
// source bootstrap cluster.
func buildSourceWithSQL(t *testing.T) (objstore.Bucket, string, quepaxa.Cluster) {
	t.Helper()
	ctx := context.Background()
	bucket := objstore.NewInMemBucket()
	srcPrefix := "source"
	sourceMembers := []quepaxa.Member{{ID: "old", PublicKey: testPublicKey("old")}}
	w, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	core, err := quepaxa.New(quepaxa.Config{NodeID: "old", Cluster: quepaxa.Cluster{ConfigID: 1, Members: sourceMembers}, WAL: w})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := core.Propose(ctx, policySQL(t, "CREATE TABLE epoch_proof (epoch INTEGER, token TEXT)")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := core.Propose(ctx, policySQL(t, "INSERT INTO epoch_proof VALUES (7, 'proof-token')")); err != nil {
		t.Fatal(err)
	}
	graphVal, err := types.EncodeGraphCommand(types.GraphCommand{
		RequestID: "dedupe",
		Events:    []types.GraphStreamEvent{{Stream: "anchor", Kind: "created", Payload: "state"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := core.Propose(ctx, graphVal); err != nil {
		t.Fatal(err)
	}
	state, err := materializer.Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	for i := quepaxa.Slot(1); i <= core.Tip(); i++ {
		decision, ok := core.CertifiedValue(i)
		if !ok {
			t.Fatalf("missing decision at slot %d", i)
		}
		if err := state.ApplyBatch(ctx, []quepaxa.DecidedValue{decision}); err != nil {
			t.Fatal(err)
		}
	}
	cp := checkpoint.NewManager(bucket, srcPrefix, "", 1)
	claim, err := cp.AcquirePublisherClaim(ctx, srcPrefix, 0, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	files, index, cleanup, err := state.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	sources := make([]checkpoint.Source, 0, len(files))
	for _, f := range files {
		sources = append(sources, checkpoint.Source{Role: string(f.Role), Path: f.Path})
	}
	root, err := cp.CreateFiles(ctx, claim, sources, index)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = cp.BindPublisherClaim(ctx, claim, index, root.RootHash, time.Minute); err != nil {
		t.Fatal(err)
	}
	prefix, _ := core.PrefixHash(core.Tip())
	next, following, _ := core.CheckpointLeaderOrders(core.Tip())
	seal := quepaxa.CheckpointSeal{
		ConfigID: 1, Index: core.Tip(), RootHash: root.RootHash, StateHash: root.Hash,
		PrefixHash: prefix, NextLeaderOrder: next, FollowingLeaderOrder: following,
	}
	core.SetCheckpointValidator(func(context.Context, quepaxa.CheckpointSeal) error { return nil })
	if err := core.PrepareCheckpoint(ctx, seal); err != nil {
		t.Fatal(err)
	}
	encoded, _ := quepaxa.EncodeCheckpointSeal(seal)
	if _, _, err := core.Propose(ctx, encoded); err != nil {
		t.Fatal(err)
	}
	archive := NewManager(bucket, srcPrefix, 1)
	defer archive.Close()
	if err := archive.SyncThrough(ctx, core, core.Tip()); err != nil {
		t.Fatal(err)
	}
	sealed, ok, err := core.LatestCheckpointSeal()
	if err != nil || !ok {
		t.Fatal(err)
	}
	base, ok := core.CertifiedValue(sealed.DecisionSlot)
	if !ok {
		t.Fatal("missing seal")
	}
	if err := archive.TrimThrough(ctx, sealed, base); err != nil {
		t.Fatal(err)
	}
	if err := cp.ReleasePublisherClaim(ctx, claim); err != nil {
		t.Fatal(err)
	}
	return bucket, srcPrefix, quepaxa.Cluster{ConfigID: 1, Members: sourceMembers}
}

func forkToTarget(t *testing.T, bucket objstore.Bucket, srcPrefix, targetPrefix, opID string, sourceBootstrap quepaxa.Cluster) (ForkResult, MembershipRecord, [32]byte) {
	t.Helper()
	ctx := context.Background()
	if err := Seal(ctx, bucket, srcPrefix, opID); err != nil {
		t.Fatal(err)
	}
	targetMembers := []quepaxa.Member{{ID: "new", PublicKey: testPublicKey("new")}}
	targetMembership := NewMembershipRecord(targetPrefix, targetMembers, "async")
	result, err := Fork(ctx, bucket, ForkOptions{
		SourcePrefix: srcPrefix, TargetPrefix: targetPrefix,
		SourceBootstrap: sourceBootstrap, TargetMembers: targetMembers,
		TargetMembership: targetMembership, OperationID: opID,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, anchorHash, err := ReadGenerationAnchor(ctx, bucket, targetPrefix)
	if err != nil {
		t.Fatal(err)
	}
	return result, targetMembership, anchorHash
}

func TestRecoverApplicationEvidenceQueryProof(t *testing.T) {
	ctx := context.Background()
	bucket, srcPrefix, sourceBootstrap := buildSourceWithSQL(t)
	targetPrefix := "evidence-target"
	opID := "evidence-op"
	result, targetMembership, anchorHash := forkToTarget(t, bucket, srcPrefix, targetPrefix, opID, sourceBootstrap)

	evidence, err := RecoverApplicationEvidence(ctx, bucket, targetPrefix, EvidenceOptions{
		ExpectedAnchorHash:   anchorHash,
		ExpectedMembership:   targetMembership,
		ExpectedForkResult:   result,
		ExpectedSourcePrefix: srcPrefix,
		ExpectedOperationID:  opID,
	}, func(ctx context.Context, rm *RecoveredMaterializer) error {
		rows, err := rm.Query(ctx, "SELECT epoch, token FROM epoch_proof WHERE epoch = 7")
		if err != nil {
			return err
		}
		defer rows.Close()
		if !rows.Next() {
			return fmt.Errorf("expected one row from epoch_proof")
		}
		var epoch int
		var token string
		if err := rows.Scan(&epoch, &token); err != nil {
			return err
		}
		if epoch != 7 || token != "proof-token" {
			return fmt.Errorf("epoch_proof mismatch: epoch=%d token=%s", epoch, token)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if evidence.Tip == 0 {
		t.Fatal("evidence tip should be non-zero")
	}
	if evidence.AnchorHash != anchorHash {
		t.Fatal("evidence anchor hash mismatch")
	}
}

func TestRecoverApplicationEvidenceRejectsMismatches(t *testing.T) {
	ctx := t.Context()
	bucket, source, bootstrap := buildSourceWithSQL(t)
	const target, op = "target", "fork"
	result, membership, hash := forkToTarget(t, bucket, source, target, op, bootstrap)
	valid := EvidenceOptions{
		ExpectedAnchorHash: hash, ExpectedMembership: membership, ExpectedForkResult: result,
		ExpectedSourcePrefix: source, ExpectedOperationID: op,
	}
	const registration = "verify generation anchor: generation anchor does not match target registration"
	const forkMismatch = "generation anchor does not match expected fork result"
	wrong := quepaxa.Member{ID: "wrong", PublicKey: testPublicKey("wrong")}
	for _, tc := range []struct {
		name   string
		change func(*EvidenceOptions)
		want   string
	}{
		{"hash", func(o *EvidenceOptions) { o.ExpectedAnchorHash[0] ^= 1 }, registration},
		{"membership", func(o *EvidenceOptions) {
			o.ExpectedMembership = NewMembershipRecord(target, []quepaxa.Member{wrong}, "async")
		}, registration},
		{"tip", func(o *EvidenceOptions) { o.ExpectedForkResult.Tip++ }, forkMismatch},
		{"prefix hash", func(o *EvidenceOptions) { o.ExpectedForkResult.PrefixHash = result.ManifestHash }, forkMismatch},
		{"manifest hash", func(o *EvidenceOptions) { o.ExpectedForkResult.ManifestHash = result.PrefixHash }, forkMismatch},
		{"source", func(o *EvidenceOptions) { o.ExpectedSourcePrefix = "other" }, "generation anchor source prefix does not match"},
		{"operation", func(o *EvidenceOptions) { o.ExpectedOperationID = "other" }, "generation anchor operation ID does not match"},
		{"empty source", func(o *EvidenceOptions) { o.ExpectedSourcePrefix = "" }, "expected source prefix is required"},
		{"empty operation", func(o *EvidenceOptions) { o.ExpectedOperationID = "" }, "expected operation ID is required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := valid
			tc.change(&opts)
			_, err := RecoverApplicationEvidence(ctx, bucket, target, opts, func(context.Context, *RecoveredMaterializer) error {
				t.Fatal("callback invoked with invalid evidence")
				return nil
			})
			if err == nil || err.Error() != tc.want {
				t.Fatalf("got %v, want %s", err, tc.want)
			}
		})
	}
	if _, err := RecoverApplicationEvidence(ctx, bucket, target, valid, nil); err == nil || err.Error() != "recovery callback is required" {
		t.Fatalf("nil callback: %v", err)
	}
	if err := bucket.Delete(ctx, GenerationAnchorKey(target)); err != nil {
		t.Fatal(err)
	}
	_, err := RecoverApplicationEvidence(ctx, bucket, target, valid, func(context.Context, *RecoveredMaterializer) error {
		t.Fatal("callback invoked without an anchor")
		return nil
	})
	if err == nil || err.Error() != registration {
		t.Fatalf("missing anchor: %v", err)
	}
}

func TestRecoverApplicationEvidenceCanceledContext(t *testing.T) {
	ctx := context.Background()
	bucket, srcPrefix, sourceBootstrap := buildSourceWithSQL(t)
	targetPrefix := "canceled"
	opID := "cancel-op"
	result, targetMembership, anchorHash := forkToTarget(t, bucket, srcPrefix, targetPrefix, opID, sourceBootstrap)

	done := make(chan struct{})
	canceledCtx, cancel := context.WithCancel(ctx)
	var cbErr error
	go func() {
		defer close(done)
		_, cbErr = RecoverApplicationEvidence(canceledCtx, bucket, targetPrefix, EvidenceOptions{
			ExpectedAnchorHash:   anchorHash,
			ExpectedMembership:   targetMembership,
			ExpectedForkResult:   result,
			ExpectedSourcePrefix: srcPrefix,
			ExpectedOperationID:  opID,
		}, func(ctx context.Context, rm *RecoveredMaterializer) error {
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	<-done
	if cbErr == nil {
		t.Fatal("expected error from canceled context")
	}
}

func TestRecoverApplicationEvidenceReadOnlyMutation(t *testing.T) {
	ctx := context.Background()
	bucket, srcPrefix, sourceBootstrap := buildSourceWithSQL(t)
	targetPrefix := "readonly"
	opID := "readonly-op"
	result, targetMembership, anchorHash := forkToTarget(t, bucket, srcPrefix, targetPrefix, opID, sourceBootstrap)

	_, err := RecoverApplicationEvidence(ctx, bucket, targetPrefix, EvidenceOptions{
		ExpectedAnchorHash:   anchorHash,
		ExpectedMembership:   targetMembership,
		ExpectedForkResult:   result,
		ExpectedSourcePrefix: srcPrefix,
		ExpectedOperationID:  opID,
	}, func(ctx context.Context, rm *RecoveredMaterializer) error {
		// The Query API returns lazy Rows; SQLite defers write errors to row
		// iteration on read-only connections. Drain rows and check Err/Close.
		xRows, qErr := rm.Query(ctx, "INSERT INTO epoch_proof VALUES (99, 'mutation')")
		if qErr != nil {
			// Immediate rejection — acceptable.
		} else {
			for xRows.Next() {
			}
			if xRows.Err() == nil {
				xRows.Close()
				return fmt.Errorf("INSERT through read-only Query succeeded without deferred error")
			}
			xRows.Close()
		}
		// Verify the table is unchanged.
		rows, qErr := rm.Query(ctx, "SELECT count(*) FROM epoch_proof")
		if qErr != nil {
			return qErr
		}
		defer rows.Close()
		if !rows.Next() {
			return fmt.Errorf("expected count row")
		}
		var count int
		if err := rows.Scan(&count); err != nil {
			return err
		}
		if count != 1 {
			return fmt.Errorf("expected 1 row after rejected INSERT, got %d", count)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
