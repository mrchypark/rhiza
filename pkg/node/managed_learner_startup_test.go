package node

import (
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// These construction negatives grant no adoption or successful admission.
func TestManagedLearnerPromotionRequiresVerifiedStartup(t *testing.T) {
	for _, n := range []*Node{nil, New(nil), New(&types.ExecutionConfig{Learner: &quepaxa.Member{ID: "unverified"}})} {
		if err := n.WaitForManagedLearnerPromotion(context.Background()); !errors.Is(err, network.ErrNotReady) {
			t.Fatalf("unverified learner did not fail immediately: %v", err)
		}
	}
	ordinary := New(&types.ExecutionConfig{})
	if err := ordinary.WaitForManagedLearnerPromotion(context.Background()); err != nil {
		t.Fatalf("promotion wait changed ordinary startup: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := ordinary.WaitForManagedLearnerPromotion(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation was not preserved: %v", err)
	}
}
