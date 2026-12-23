package network

import (
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza/internal/safeapply"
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

	// Nil barrier rejects explicit before-ack override instead of silently succeeding.
	noBarrier := &Server{}
	if err := noBarrier.waitDurable(WithBeforeAckWrite(context.Background()), 1); !errors.Is(err, ErrDurabilityUnavailable) {
		t.Fatalf("nil barrier before-ack err = %v, want ErrDurabilityUnavailable", err)
	}
	if err := noBarrier.waitDurable(WithAsyncWrite(context.Background()), 1); err != nil {
		t.Fatalf("nil barrier async err = %v, want nil", err)
	}

	// Mixed-mode batch aggregation rules.
	if got := aggregateBatchDurability([]*batchItem{{durability: types.ObjectStoreDurabilityAsync}, {durability: types.ObjectStoreDurabilityAsync}}); got != types.ObjectStoreDurabilityAsync {
		t.Fatalf("all async = %q, want async", got)
	}
	if got := aggregateBatchDurability([]*batchItem{{durability: types.ObjectStoreDurabilityAsync}, {durability: ""}}); got != "" {
		t.Fatalf("async + default = %q, want default", got)
	}
	if got := aggregateBatchDurability([]*batchItem{{durability: types.ObjectStoreDurabilityAsync}, {durability: types.ObjectStoreDurabilityBeforeAck}}); got != types.ObjectStoreDurabilityBeforeAck {
		t.Fatalf("async + before-ack = %q, want before-ack", got)
	}
	if got := aggregateBatchDurability([]*batchItem{{durability: ""}, {durability: types.ObjectStoreDurabilityBeforeAck}}); got != types.ObjectStoreDurabilityBeforeAck {
		t.Fatalf("default + before-ack = %q, want before-ack", got)
	}

	// In-flight dedup joiner upgrade rules.
	if durabilityJoinNeedsWait(types.ObjectStoreDurabilityAsync, types.ObjectStoreDurabilityAsync) {
		t.Fatal("async joiner on async inflight must not wait")
	}
	if !durabilityJoinNeedsWait(types.ObjectStoreDurabilityAsync, types.ObjectStoreDurabilityBeforeAck) {
		t.Fatal("before-ack joiner on async inflight must wait")
	}
	if !durabilityJoinNeedsWait(types.ObjectStoreDurabilityAsync, "") {
		t.Fatal("default joiner on async inflight must wait")
	}
	if durabilityJoinNeedsWait(types.ObjectStoreDurabilityBeforeAck, types.ObjectStoreDurabilityBeforeAck) {
		t.Fatal("before-ack joiner on before-ack inflight need not re-wait")
	}
	if !durabilityJoinNeedsWait("", types.ObjectStoreDurabilityBeforeAck) {
		t.Fatal("before-ack joiner on default inflight must wait")
	}

	// proposalWorkContext preserves call.durability.
	propSrv := &Server{proposalRoot: safeapply.NewRoot()}
	propCtx, cancel := propSrv.proposalWorkContext(&proposalCall{durability: types.ObjectStoreDurabilityBeforeAck})
	defer cancel()
	if got := RequestDurabilityFromContext(propCtx); got != types.ObjectStoreDurabilityBeforeAck {
		t.Fatalf("proposalWorkContext durability = %q, want before-ack", got)
	}
}
