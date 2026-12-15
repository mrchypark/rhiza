package node

import (
	"context"
	"errors"
	"path"
	"testing"
	"time"

	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func TestGuardedAsyncEmptyPublisher(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f := newManagedAdmissionPrefix(t, "guard-async-empty", sqlpolicy.ManagedRequestMaterializationPolicy, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, types.ValidateManagedKVExecutionPolicy, 0, true)
	n := f.node
	if err := n.checkManagedGeneration(ctx, 0); !errors.Is(err, recovery.ErrArchiveHeadMissing) {
		t.Fatalf("missing HEAD accepted: %v", err)
	}
	n.managedGraphInitialRootDone = make(chan struct{})
	f.transport.releaseAll()
	if err := n.publishManagedAppendOnlyCheckpoint(ctx); err != nil {
		t.Fatalf("empty publisher: %v recorded=%d certified=%d applied=%d", err, n.core.RecorderTip(), n.core.Tip(), n.material.Tip())
	}
	if n.managedApplicationStartDone.Load() || n.archive.Tip() == 0 {
		t.Fatal("expected a published prefix without application authority")
	}
	if _, err := n.QueryManagedSQL(ctx, network.QueryRequest{SQL: "SELECT 1", Consistency: "linearizable"}); err != nil {
		t.Fatalf("probe before migration: %v", err)
	}
	bucket, err := objectstore.NewBucket(objectstore.Config{Provider: objectstore.ProviderFilesystem, FilesystemDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	n.bucket = bucket
	want, prefix, err := n.managedSQLScope(n.managedStartup.Identity)
	if err != nil {
		t.Fatal(err)
	}
	if err := matchVoterRegistration(ctx, bucket, path.Join(prefix, "voters/managed-sql-initialization.json"), want, nil); err != nil {
		t.Fatal(err)
	}
	ack, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{RequestID: "first", SQL: "CREATE TABLE items(id INTEGER PRIMARY KEY)"})
	if err != nil || ack.Slot <= 1 || ack.Status != types.MutationCommitted || !n.managedApplicationStartDone.Load() {
		t.Fatalf("first application write: slot=%d head=%d err=%v", ack.Slot, n.archive.Tip(), err)
	}
}

func TestGuardedAsyncFirstBarrierRefusesUnapprovedHistory(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		name := "not-admitted"
		if mixed {
			name = "ordinary-before-barrier"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			f := newManagedAdmissionPrefix(t, "guard-async-refusal", sqlpolicy.ManagedRequestMaterializationPolicy, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, types.ValidateManagedKVExecutionPolicy, 0, true)
			n := f.node
			if mixed {
				ack, err := n.server.Execute(ctx, network.ExecuteRequest{RequestID: "no-start", SQL: "CREATE TABLE items(id INTEGER PRIMARY KEY)"})
				if !errors.Is(err, network.ErrDurabilityUnavailable) || ack.Slot != 0 || n.material.Tip() != 1 {
					t.Fatalf("ordinary proposal got slot=%d applied=%d err=%v", ack.Slot, n.material.Tip(), err)
				}
			} else {
				n.managedInitiallyAdmitted.Store(false)
			}
			before := n.material.Tip()
			if err := n.advanceManagedGraphCheckpointCut(ctx); !errors.Is(err, network.ErrDurabilityUnavailable) {
				t.Fatalf("unexpected control result: %v", err)
			}
			if n.material.Tip() != before+1 || n.archive.Tip() != 0 || n.managedApplicationStartDone.Load() {
				t.Fatal("expected applied control without publication or start")
			}
			if err := n.checkManagedGeneration(ctx, 0); !errors.Is(err, recovery.ErrArchiveHeadMissing) {
				t.Fatalf("unexpected HEAD: %v", err)
			}
		})
	}
}
