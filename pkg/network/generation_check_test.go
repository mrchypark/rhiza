package network

import (
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestGenerationGuardChecksPublishedSnapshotBeforeReturning(t *testing.T) {
	ctx := context.Background()
	s := &Server{}
	var through quepaxa.Slot
	s.SetDurabilityBarrier(func(_ context.Context, slot quepaxa.Slot) error {
		through = slot
		return nil
	})
	if got, err := finishRead(ctx, s, "linearizable", 3, "unguarded", nil); err != nil || got != "unguarded" || through != 0 {
		t.Fatalf("ordinary read gained a durability barrier: %q %v %d", got, err, through)
	}
	sealed := errors.New("generation sealed")
	s.SetGenerationCheck(func(_ context.Context, covered quepaxa.Slot) error {
		if through != 3 || covered != 3 {
			t.Fatalf("checked generation before confirming snapshot: %d", through)
		}
		return sealed
	})
	if got, err := finishRead(ctx, s, "local", 3, "local", nil); err != nil || got != "local" || through != 0 {
		t.Fatalf("local read was gated: %q %v %d", got, err, through)
	}
	if got, err := finishRead(ctx, s, "linearizable", 3, "private", nil); !errors.Is(err, sealed) || got != "" {
		t.Fatalf("sealed read returned data: %q %v", got, err)
	}
	through = 0
	if err := s.waitReceiptDurable(ctx, types.MutationReceipt{Slot: 3}, "retry"); !errors.Is(err, sealed) || !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("cached receipt bypassed generation check: %v", err)
	}
	s.SetDurabilityBarrier(func(context.Context, quepaxa.Slot) error { return errors.New("not published") })
	s.SetGenerationCheck(func(context.Context, quepaxa.Slot) error { return nil })
	if got, err := finishRead(ctx, s, "linearizable", 4, "unpublished", nil); !errors.Is(err, ErrDurabilityUnavailable) || got != "" {
		t.Fatalf("active generation exposed unpublished data: %q %v", got, err)
	}
}
