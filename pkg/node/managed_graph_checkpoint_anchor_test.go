package node

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

func TestManagedGraphCheckpointReusesAnchoredRecoveryBaseRoot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	bucket := objstore.NewInMemBucket()
	dir := t.TempDir()
	mat, err := materializer.OpenManagedSQLKVGraphWithOriginals(filepath.Join(dir, "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer mat.Close()

	cp, err := checkpoint.NewAppendOnlyManagerForPolicy(bucket, "anchor-reuse", t.TempDir(), sqlpolicy.ManagedGraphRequestMaterializationPolicy, 1)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, "anchor-reuse", 1, types.ValidateManagedGraphExecutionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()

	value, err := types.EncodeManagedGraphExecution(types.GraphCommand{
		RequestID: "seed-anchor",
		Cypher:    "CREATE (:AnchorReuse {n: 1})",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := mat.Apply(ctx, 1, value); err != nil {
		t.Fatal(err)
	}
	files, cut, release, err := mat.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if cut != 1 {
		t.Fatalf("expected cut=1, got %d", cut)
	}
	sources := make([]checkpoint.Source, len(files))
	for i, f := range files {
		sources[i] = checkpoint.Source{Role: string(f.Role), Path: f.Path}
	}
	anchorRoot, err := cp.CreateManagedGraphCandidate(ctx, sources, cut)
	if err != nil {
		t.Fatal(err)
	}

	peers := graphReviewCores(t, false)
	core := peers["n1"]
	for _, peer := range peers {
		peer.SetCheckpointValidator(func(ctx context.Context, seal quepaxa.CheckpointSeal) error {
			return cp.Verify(ctx, uint64(seal.Index), seal.RootHash, seal.StateHash)
		})
	}
	anchorHash := sha256.Sum256([]byte("test-graph-anchor"))
	prefixHash := sha256.Sum256([]byte("test-graph-prefix"))
	fenced := quepaxa.FencedGenerationBase{
		ConfigID:   1,
		Index:      quepaxa.Slot(cut),
		PrefixHash: prefixHash,
		RootHash:   anchorRoot.RootHash,
		AnchorHash: anchorHash,
	}
	for _, peer := range peers {
		if err := peer.InstallFencedGenerationBase(ctx, fenced); err != nil {
			t.Fatal(err)
		}
	}

	n := &Node{
		core:        core,
		material:    mat,
		checkpoints: cp,
		archive:     archive,
		managedStartup: &ManagedStartupConfig{
			ExperimentalGenerationGuard: true,
			RecoveryAnchorHash:          anchorHash,
			recoveryBase:                fenced,
		},
	}

	// Mutate a harmless SQLite header field so CreateManagedGraphCandidate
	// would produce a different RootHash if invoked at the anchor slot.
	db, err := sql.Open("sqlite3", files[0].Path)
	if err != nil {
		t.Fatal(err)
	}
	_, execErr := db.ExecContext(ctx, "PRAGMA user_version=1")
	closeErr := db.Close()
	if execErr != nil || closeErr != nil {
		t.Fatal(execErr, closeErr)
	}

	reused, err := n.managedGraphCheckpointRoot(ctx, sources, cut)
	if err != nil {
		t.Fatalf("managedGraphCheckpointRoot: %v", err)
	}
	if reused.Index != cut || reused.RootHash != anchorRoot.RootHash {
		t.Fatalf("got root (%d, %x), want anchor root (%d, %x)", reused.Index, reused.RootHash, cut, anchorRoot.RootHash)
	}
	if reused.Hash != anchorRoot.Hash {
		t.Fatalf("got state hash %x, want anchor state hash %x", reused.Hash, anchorRoot.Hash)
	}

	// Verify a strictly newer cut still publishes a fresh candidate root.
	fresh, err := n.managedGraphCheckpointRoot(ctx, sources, cut+1)
	if err != nil {
		t.Fatalf("managedGraphCheckpointRoot(cut+1): %v", err)
	}
	if fresh.Index != cut+1 || fresh.RootHash == anchorRoot.RootHash {
		t.Fatalf("expected fresh candidate at cut=%d, got (%d, %x)", cut+1, fresh.Index, fresh.RootHash)
	}
}
