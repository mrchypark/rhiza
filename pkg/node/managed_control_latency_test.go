package node

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestManagedControlReplayStopsAtOwnedCut(t *testing.T) {
	f := newManagedGraphAdmissionRaceFixture(t)
	n := f.node
	f.transport.releaseHeld()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Certify a later slot before proposal return, without racing a timer
	// against the shared worker or substituting a fabricated certificate.
	n.server.SetDurabilityBarrier(func(_ context.Context, slot quepaxa.Slot) error {
		value := types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{42})
		next, _, err := f.transport.graphReviewTransport["n2"].Propose(ctx, value)
		if err != nil || next != slot+1 || n.core.Tip() != next {
			return fmt.Errorf("later certificate: slot=%d tip=%d err=%v", next, n.core.Tip(), err)
		}
		return nil
	})
	proof, err := n.waitManagedControlAt(ctx, n.internalApplication.Load(), 9)
	if err != nil || proof != 9 || n.core.Tip() != 10 || n.material.Tip() != 9 {
		t.Fatalf("proof=%d certified=%d applied=%d err=%v", proof, n.core.Tip(), n.material.Tip(), err)
	}

	// ReadIndex covers 10. Another certificate arriving before replay must
	// not extend that cut, but admission without proof must still catch up.
	value := types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{43})
	if slot, _, err := n.core.Propose(ctx, value); err != nil || slot != 11 {
		t.Fatalf("suffix slot=%d err=%v", slot, err)
	}
	if err := n.replayManagedAdmission(ctx, 10, proof); err != nil || n.material.Tip() != 10 {
		t.Fatalf("owned replay applied=%d err=%v", n.material.Tip(), err)
	}
	if err := n.replayManagedAdmission(ctx, 10, 0); err != nil || n.material.Tip() != 11 {
		t.Fatalf("unowned replay applied=%d err=%v", n.material.Tip(), err)
	}
}

func TestManagedControlAlreadyAppliedStillChecksDiskRecovery(t *testing.T) {
	n := newManagedGraphAdmissionRaceFixture(t).node
	failure := errors.New("disk recovery failed")
	n.replayMu.Lock()
	n.diskRecoveryErr = failure
	n.replayMu.Unlock()
	if err := n.replayManagedAdmission(context.Background(), 8, 8); !errors.Is(err, failure) {
		t.Fatalf("already-applied replay lost recovery failure: %v", err)
	}
}
