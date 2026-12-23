package network

import (
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestRequestDurabilityContextAndValidation(t *testing.T) {
	if got := RequestDurabilityFromContext(context.Background()); got != "" {
		t.Fatalf("default durability = %q, want empty", got)
	}
	if got := RequestDurabilityFromContext(WithAsyncWrite(context.Background())); got != types.ObjectStoreDurabilityAsync {
		t.Fatalf("WithAsyncWrite = %q, want async", got)
	}
	if got := RequestDurabilityFromContext(WithBeforeAckWrite(context.Background())); got != types.ObjectStoreDurabilityBeforeAck {
		t.Fatalf("WithBeforeAckWrite = %q, want before-ack", got)
	}

	var saw []types.ObjectStoreDurability
	s := &Server{}
	s.SetDurabilityBarrier(func(ctx context.Context, _ quepaxa.Slot) error {
		saw = append(saw, RequestDurabilityFromContext(ctx))
		return nil
	})

	if err := s.waitDurable(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	if err := s.waitDurable(WithAsyncWrite(context.Background()), 2); err != nil {
		t.Fatal(err)
	}
	if err := s.waitDurable(WithBeforeAckWrite(context.Background()), 3); err != nil {
		t.Fatal(err)
	}
	if len(saw) != 3 || saw[0] != "" || saw[1] != types.ObjectStoreDurabilityAsync || saw[2] != types.ObjectStoreDurabilityBeforeAck {
		t.Fatalf("observed durabilities = %v", saw)
	}

	badCtx := WithRequestDurability(context.Background(), "invalid-mode")
	if err := s.waitDurable(badCtx, 4); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("invalid durability err = %v, want ErrInvalidRequest", err)
	}
	if len(saw) != 3 {
		t.Fatalf("invalid durability must not invoke barrier, got %v", saw)
	}
}
