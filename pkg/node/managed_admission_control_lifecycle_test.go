//go:build rhiza_local_testhooks

package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"log"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestManagedAdmissionJoinsOlderOwnerBeforeRecoveringCapturedRecorder(t *testing.T) {
	f := newManagedGraphAdmissionRaceFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	durable := make(chan struct{})
	released := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(released) }) }
	t.Cleanup(release)
	f.node.server.SetDurabilityBarrier(func(ctx context.Context, slot quepaxa.Slot) error {
		if slot != 9 {
			return nil
		}
		close(durable)
		select {
		case <-released:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	owner := make(chan error, 1)
	go func() { owner <- f.node.advanceManagedGraphCheckpointCut(ctx) }()
	f.awaitPendingControl(t)
	f.transport.releaseHeld()
	select {
	case <-durable:
	case <-ctx.Done():
		t.Fatal("slot-9 owner did not reach post-certificate durability", ctx.Err())
	}
	original := freshAdmissionControlValue(177)
	recordFreshAdmissionControl(t, ctx, f, 10, original, true)
	progress := f.node.core.RuntimeProgressSnapshot()
	if progress.CertifiedTip != 9 || progress.RecorderTip != 10 {
		t.Fatalf("missing actual newer recorder gap: %+v", progress)
	}
	joined := make(chan struct{})
	var joinedOnce sync.Once
	restore := localtesthooks.Set(func(event string) {
		if event == "node:managed-control:waiter-entered" {
			joinedOnce.Do(func() { close(joined) })
		}
	})
	t.Cleanup(restore)
	result := make(chan error, 1)
	go func() { result <- f.node.admitInternalApplication(ctx) }()
	select {
	case <-joined:
	case err := <-result:
		t.Fatalf("admission returned before joining older owner: %v", err)
	case <-ctx.Done():
		t.Fatal("admission did not join older owner", ctx.Err())
	}
	release()
	select {
	case err := <-owner:
		if err != nil {
			t.Fatal("older owner failed", err)
		}
	case <-ctx.Done():
		t.Fatal("older owner did not finish", ctx.Err())
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("older completed owner invalidated newer captured recorder recovery: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("captured recorder recovery did not finish", ctx.Err())
	}
	decision, ok := f.node.core.CertifiedValue(10)
	if !ok || !bytes.Equal(decision.Value, original) || len(decision.Certificate) == 0 {
		t.Fatal("new recorder original was overwritten or not certified at slot 10")
	}
	if err := f.node.core.ValidateCertifiedValue(ctx, decision); err != nil {
		t.Fatal("original-slot proof invalid", err)
	}
	if f.node.material.Tip() < 11 {
		t.Fatal("admission lacked a fresh applied own-nonce barrier past captured original")
	}
	decisions, _, err := f.node.core.DecisionsFrom(10, 10)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, d := range decisions {
		if bytes.Equal(d.Value, original) {
			count++
			if d.Slot != 10 {
				t.Fatal("captured original was resubmitted at a different slot")
			}
		}
	}
	if count != 1 {
		t.Fatalf("original occurs at %d slots", count)
	}
}

func TestManagedAdmissionOlderOwnerInvalidProofRemainsTerminal(t *testing.T) {
	for _, failure := range []string{"short_target", "certificate_mismatch", "binding", "lifetime"} {
		t.Run(failure, func(t *testing.T) {
			f := newManagedGraphAdmissionRaceFixture(t)
			f.transport.releaseHeld()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			value := freshAdmissionControlValue(65)
			slot, _, err := f.node.core.Propose(ctx, value)
			if err != nil {
				t.Fatal(err)
			}
			if err := f.node.replayLocalDecisions(ctx); err != nil {
				t.Fatal(err)
			}
			before, tip, err := f.node.core.DecisionsFrom(1, 32)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan struct{})
			close(done)
			binding := f.node.internalApplication.Load()
			op := &managedGraphControlOperation{value: value, hash: sha256.Sum256(value), binding: binding, slot: slot, done: done}
			target := slot
			switch failure {
			case "short_target":
				target++
			case "certificate_mismatch":
				op.value = freshAdmissionControlValue(90)
				op.hash = sha256.Sum256(op.value)
			case "binding":
				f.node.internalApplication.Store(nil)
				defer f.node.internalApplication.Store(binding)
			case "lifetime":
				binding.cancel()
			}
			var proposals atomic.Int32
			restore := localtesthooks.SetProposalEntry(func([]byte) { proposals.Add(1) })
			defer restore()
			var output managedGraphAdmissionLogBuffer
			old := log.Writer()
			log.SetOutput(&output)
			defer log.SetOutput(old)
			proof, err := f.node.waitManagedAppendOnlyBarrierProof(ctx, target, op, done)
			if err == nil || proof != 0 || proposals.Load() != 0 {
				t.Fatalf("invalid owner generated proof/retry: proof=%d err=%v proposals=%d", proof, err, proposals.Load())
			}
			if (failure == "short_target" || failure == "certificate_mismatch") && (!strings.Contains(output.String(), "MANAGED_CONTROL_WAIT_DETAIL leaf=waiter_slot reason="+failure) || !strings.Contains(output.String(), "MANAGED_CONTROL_WAIT_FAILURE leaf=waiter_slot")) {
				t.Fatalf("ambiguous waiter diagnostic: %s", output.String())
			}
			after, afterTip, err := f.node.core.DecisionsFrom(1, 32)
			if err != nil || afterTip != tip || !reflect.DeepEqual(before, after) || f.node.material.Tip() != uint64(tip) {
				t.Fatal("invalid proof changed certified/applied history", err)
			}
		})
	}
}

func TestManagedAdmissionFixedReplayCapturesProofBeforeLaterRecorder(t *testing.T) {
	f := newManagedGraphAdmissionRaceFixture(t)
	f.transport.releaseHeld()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var samples int
	var lateSlot quepaxa.Slot
	late := freshAdmissionControlValue(121)
	restore := localtesthooks.Set(func(event string) {
		if event != "node:managed-runtime-state:after-certified-tip" {
			return
		}
		samples++
		if samples == 2 {
			// ReadIndex/replay completed at 8. A real peer certifies 9
			// before the post-runtime observation, without applying locally.
			slot, _, err := f.transport.graphReviewTransport["n2"].Propose(ctx, freshAdmissionControlValue(97))
			if err != nil || slot != 9 {
				t.Fatalf("late certificate slot=%d err=%v", slot, err)
			}
		}
		if samples == 4 {
			if f.node.material.Tip() != uint64(f.node.core.Tip()) {
				t.Fatal("late ISR preceded captured replay completion")
			}
			lateSlot = f.node.core.Tip() + 1
			recordFreshAdmissionControl(t, ctx, f, lateSlot, late, false)
		}
	})
	t.Cleanup(restore)
	err := f.node.admitInternalApplication(ctx)
	if lateSlot == 0 {
		t.Fatalf("required final recorder boundary not observed: samples=%d err=%v", samples, err)
	}
	progress := f.node.core.RuntimeProgressSnapshot()
	if progress.RecorderTip != lateSlot || progress.CertifiedTip != lateSlot-1 || f.node.material.Tip() != uint64(lateSlot-1) || progress.RecorderHash != sha256.Sum256(late) {
		t.Fatalf("late original or captured prefix changed: %+v", progress)
	}
	if _, ok := f.node.core.CertifiedValue(lateSlot); ok {
		t.Fatal("unresolved late ISR became a certificate")
	}
	if err != nil {
		t.Fatalf("new recorder invalidated completed fixed replay boundary: %v", err)
	}
	if lateSlot <= 10 {
		t.Fatal("successful admission lacks a new own-nonce certificate covering fixed replay")
	}
}
