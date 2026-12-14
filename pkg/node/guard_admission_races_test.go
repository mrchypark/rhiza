package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

// The fixture prepared a fresh namespace and registered three real voters.
// Reinstall the binding with the corresponding guarded bootstrap identity
// before proposing any commands. No background archive publisher runs here.
func guardedAdmissionFixture(t *testing.T, ctx context.Context) *Node {
	t.Helper()
	n, _, _ := newKVWrapperFixture(t)
	n.stopInternalApplication().active.Wait()
	n.managedStartup.Identity.Fresh = true
	n.managedStartup.BootstrapMember = true
	n.managedStartup.ExperimentalGenerationGuard = true
	if err := n.installInternalApplicationBinding(ctx); err != nil {
		t.Fatal(err)
	}
	n.installManagedGenerationGuard(n.server)
	return n
}

func TestGuardAdmissionFirstHeadRace(t *testing.T) {
	for _, seal := range []bool{false, true} {
		name := "published"
		if seal {
			name = "sealed"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			n := guardedAdmissionFixture(t, ctx)
			slot, _, err := n.core.Propose(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{1}))
			if err != nil || slot != 1 {
				t.Fatal(slot, err)
			}
			if err := n.replayLocalDecisionsThrough(ctx, slot); err != nil {
				t.Fatal(err)
			}
			rounds := 0
			err = waitGuardedMigration(ctx, func(ctx context.Context) error {
				rounds++
				err := n.admitManagedSQLWrite(ctx)
				if rounds == 1 {
					if _, ok := err.(*migrationAdmissionPending); !ok || !errors.Is(err, recovery.ErrArchiveHeadMissing) || !errors.Is(err, network.ErrDurabilityUnavailable) {
						t.Fatalf("missing HEAD did not defer admission: %v", err)
					}
					if n.managedApplicationStartDone.Load() || n.archive.Tip() != 0 || n.core.Tip() != slot {
						t.Fatal("missing HEAD authorized start, publication or proposal")
					}
					if publishErr := kvWrapperDurable(ctx, n, slot); publishErr != nil {
						t.Fatal(publishErr)
					}
					if seal {
						if sealErr := n.archive.SealForRecovery(ctx, "guard-test"); sealErr != nil {
							t.Fatal(sealErr)
						}
					}
				}
				return err
			})
			if rounds != 2 || n.core.Tip() != slot || n.managedApplicationStartDone.Load() == seal {
				t.Fatalf("rounds=%d started=%t tip=%d: %v", rounds, n.managedApplicationStartDone.Load(), n.core.Tip(), err)
			}
			if seal {
				if !errors.Is(err, recovery.ErrArchiveSealed) {
					t.Fatalf("sealed HEAD accepted: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestGuardAdmissionRecorderGapAfterFixedReplay(t *testing.T) {
	if !localtesthooks.Enabled {
		t.Skip("requires rhiza_local_testhooks")
	}
	type key struct{}
	ctx, cancel := context.WithTimeout(context.WithValue(t.Context(), key{}, true), 10*time.Second)
	defer cancel()
	n := guardedAdmissionFixture(t, ctx)
	value, err := types.EncodeManagedKVCommand(types.KVCommand{RequestID: "late", Operation: "put", Key: "late", Value: []byte("held")})
	if err != nil {
		t.Fatal(err)
	}
	samples := 0
	restore := localtesthooks.SetManagedRuntimeStateContext(func(observed context.Context) {
		if observed.Value(key{}) != true {
			return
		}
		samples++
		switch samples {
		case 2:
			// Advance the certified prefix after ReadIndex, before the
			// post-read sample. Admission must replay this fixed cut.
			slot, _, err := n.core.Propose(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{2}))
			if err != nil || slot != 1 || n.material.Tip() != 0 {
				t.Fatal(slot, err)
			}
		case 4:
			// After the resample and fixed replay, record a new value on
			// just this voter. This is not a certificate or an applied row.
			if n.material.Tip() != 1 {
				t.Fatal("expected fixed replay")
			}
			_, err := n.core.Record(ctx, quepaxa.RecordRequest{Slot: 2, Step: 5, ConfigID: 1, Proposal: quepaxa.Proposal{ProposerID: "n2", Hash: sha256.Sum256(value), Value: value}})
			if err != nil {
				t.Fatal(err)
			}
		}
	})
	defer restore()
	err = n.admitManagedSQLWrite(ctx)
	progress := n.core.RuntimeProgressSnapshot()
	if _, ok := err.(*migrationAdmissionPending); !ok || samples != 4 || progress.CertifiedTip != 1 || progress.RecorderTip != 2 || n.material.Tip() != 1 || n.managedApplicationStartDone.Load() {
		t.Fatalf("recorder gap: samples=%d progress=%+v applied=%d err=%v", samples, progress, n.material.Tip(), err)
	}
}
