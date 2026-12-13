package quepaxa

import (
	"bytes"
	"context"
	"testing"

	"github.com/mrchypark/rhiza/pkg/qlog"
)

// A retained proposal is not an EntryDecide. EnsureDurableThrough must still
// persist a hint's certificate after either form of WAL replacement.
func TestDiskCheckpointSuffixHintSurvivesReopen(t *testing.T) {
	source, seal, decision := testCheckpointRecoveryBase(t)
	slot, _, err := source.Propose(t.Context(), []byte("hint after checkpoint"))
	if err != nil {
		t.Fatal(err)
	}
	hint, ok := source.CertifiedValue(slot)
	if !ok {
		t.Fatal("missing source decision")
	}
	for _, mode := range []string{"restore", "compact"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			wal, err := qlog.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer wal.Close()
			target := newCore("n1", source.config, wal, nil)
			target.SetCheckpointValidator(func(context.Context, CheckpointSeal) error { return nil })
			if mode == "compact" {
				prefix, _, err := source.DecisionsFrom(1, int(seal.Index))
				if err != nil {
					t.Fatal(err)
				}
				if err := target.AcceptCertifiedValues(prefix); err != nil {
					t.Fatal(err)
				}
				if err := target.PrepareCheckpoint(t.Context(), seal); err != nil {
					t.Fatal(err)
				}
			}
			if err := target.AcceptCertifiedValue(decision); err != nil {
				t.Fatal(err)
			}
			if err := target.AcceptCertifiedHints([]DecidedValue{hint}); err != nil {
				t.Fatal(err)
			}
			if target.logged[slot] {
				t.Fatal("hint unexpectedly logged before WAL replacement")
			}
			if mode == "compact" {
				err = target.CompactThrough(seal.Index, seal.RootHash)
			} else {
				err = target.RestoreCheckpointBase(t.Context(), seal, decision)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := target.EnsureDurableThrough(t.Context(), slot); err != nil {
				t.Fatal(err)
			}
			if err := wal.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := qlog.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			recovered := newCore("n1", source.config, reopened, nil)
			if err := recovered.recover(); err != nil {
				t.Fatal(err)
			}
			got, ok := recovered.CertifiedValue(slot)
			if !ok || !bytes.Equal(got.Value, hint.Value) || !bytes.Equal(got.Certificate, hint.Certificate) {
				t.Fatalf("lost certified suffix after EnsureDurableThrough(%d): tip=%d found=%t", slot, recovered.Tip(), ok)
			}
		})
	}
}
