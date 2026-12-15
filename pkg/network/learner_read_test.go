package network

import (
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestReplicaSnapshotRequiresMatchingFence(t *testing.T) {
	s := &Server{ready: func() bool { return true }}
	s.SetReplicaStatus(func() ReplicaStatus { return ReplicaStatus{} })
	const linear = "linearizable"
	if _, err := s.startRead(t.Context(), linear); !errors.Is(err, quepaxa.ErrQuorumUnavailable) {
		t.Fatal("unfenced replica accepted", err)
	}
	calls := 0
	s.SetLearnerReadFence(func(context.Context) (quepaxa.Slot, error) {
		calls++
		return 4, nil
	})
	for _, mode := range []string{"", "local"} {
		if _, err := s.startRead(t.Context(), mode); err != nil || calls != 0 {
			t.Fatal("local read contacted voter", err)
		}
	}
	ctx, err := s.startRead(t.Context(), linear)
	if err != nil || calls != 1 {
		t.Fatal(err)
	}
	if got, err := finishRead(ctx, s, linear, 4, "ok", nil); err != nil || got != "ok" || calls != 1 {
		t.Fatal("matching snapshot refused", err)
	}
	for _, slot := range []uint64{3, 5} {
		if got, err := finishRead(ctx, s, linear, slot, "private", nil); !errors.Is(err, ErrNotReady) || got != "" {
			t.Fatalf("slot %d escaped: %q %v", slot, got, err)
		}
	}
	if calls != 2 {
		t.Fatal("newer snapshot did not require a fresh proof")
	}
}
