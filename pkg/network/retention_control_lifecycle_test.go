//go:build rhiza_local_testhooks

package network

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestRetentionObservationPreservesActualStageError(t *testing.T) {
	for _, stage := range []string{"core-error", "apply-error", "durability-error"} {
		t.Run(stage, func(t *testing.T) {
			server, material, _ := newLocalLifecycleServer(t)
			ctx := context.Background()
			var want error
			switch stage {
			case "core-error":
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				ctx, want = canceled, context.Canceled
			case "apply-error":
				if err := material.Close(); err != nil {
					t.Fatal(err)
				}
			case "durability-error":
				want = errors.New("retention durability test failure")
				server.SetDurabilityBarrier(func(context.Context, quepaxa.Slot) error { return want })
			}
			var events []localtesthooks.RetentionObservation
			defer localtesthooks.SetRetentionObservation(func(event localtesthooks.RetentionObservation) {
				events = append(events, event)
			})()
			slot, err, _, _ := server.runProposalAttempt(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{}), true)
			if err == nil || (want != nil && !errors.Is(err, want)) {
				t.Fatalf("actual error=%v want=%v", err, want)
			}
			if len(events) != 1 || events[0].Stage != stage || events[0].Slot != uint64(slot) || events[0].Err != err {
				t.Fatalf("observation=%+v actual slot=%d error=%v", events, slot, err)
			}
			events = nil
			_, _, _, _ = server.runProposalAttempt(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{1}), false)
			if len(events) != 0 {
				t.Fatalf("ordinary proposal emitted retention observation: %+v", events)
			}
		})
	}
}

func TestRetentionControlWaitsForAcceptedProposalAfterCancellation(t *testing.T) {
	server, _, _ := newLocalLifecycleServer(t)
	// Exercise the HA work-context path with an actual admitted proposal.
	server.localMode = false
	entered, release := make(chan struct{}), make(chan struct{})
	restore := localtesthooks.Set(func(name string) {
		if name == "network:retention-control:accepted" {
			close(entered)
			<-release
		}
	})
	defer restore()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = server.ProposeRetentionControl(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{}))
	}()
	<-entered
	cancel()
	select {
	case <-done:
		t.Fatal("returned while the accepted proposal was still running")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("proposal did not finish after release")
	}
}
