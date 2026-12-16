package network

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestBeforeAckKVWaveLinger(t *testing.T) {
	for _, n := range []int{15, 16, 17} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				values := make(chan []byte, n+1)
				b := newKVBatcher(func(_ context.Context, v []byte) (quepaxa.Slot, error) {
					values <- v
					return 1, nil
				}, nil)
				defer b.Close()
				b.enablePublicationHint()
				b.participants.Add(int64(n))
				if wait, _ := b.collectionDemand(time.Now(), false); wait {
					t.Fatal("KV lookups added first-wave latency")
				}
				// Simulate a worker completing between enqueue and collection.
				b.budgetMu.Lock()
				b.lastCompletion = time.Now().Add(time.Nanosecond)
				b.budgetMu.Unlock()
				done := make(chan error, n)
				start := time.Now()
				for i := range n {
					go func() {
						_, err := b.submit(t.Context(), types.KVCommand{RequestID: strconv.Itoa(i), Key: "k", Operation: "put", ObservedAtUnixMS: 1})
						b.participants.Add(-1)
						done <- err
					}()
					synctest.Wait()
					if i+1 < n && len(values) != 0 {
						t.Fatal("incomplete wave dispatched")
					}
				}
				if (len(values) == 1) != (n >= 16) || !time.Now().Equal(start) {
					t.Fatal("wrong immediate dispatch threshold")
				}
				for range n {
					if err := <-done; err != nil {
						t.Fatal(err)
					}
				}
				if cmds, ok, err := types.DecodeKVBatch(<-values); err != nil || !ok || len(cmds) != n {
					t.Fatalf("batch size=%d, err=%v", len(cmds), err)
				}
			})
		})
	}
}

func TestBeforeAckKVParticipantsRelease(t *testing.T) {
	core := mustCore(t, "n1", []quepaxa.Member{{ID: "n1"}}, nil, nil)
	m, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	s := NewServer(core, m, "cluster", true, nil)
	defer s.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls atomic.Int32
	s.SetDurabilityBarrier(func(ctx context.Context, _ quepaxa.Slot) error {
		if got := s.kvBatcher.participants.Load(); got != 1 {
			t.Errorf("participants = %d, want 1", got)
		}
		if calls.Add(1) == 2 {
			cancel()
			return ctx.Err()
		}
		return nil
	})
	s.EnableBeforeAckBatchOverlap()
	req := KVMutationRequest{RequestID: "retry", Key: "k", Value: []byte("value")}
	if _, err := s.KVPut(ctx, req); err != nil {
		t.Fatal(err)
	}
	if _, err := s.KVPut(ctx, req); err == nil || ctx.Err() == nil {
		t.Fatalf("receipt retry did not observe cancellation: %v", err)
	}
	req.Value = []byte("different")
	if _, err := s.KVPut(t.Context(), req); !errors.Is(err, ErrRequestConflict) {
		t.Fatal(err)
	}
	if got := s.kvBatcher.participants.Load(); got != 0 || calls.Load() != 2 {
		t.Fatalf("participants=%d barrier calls=%d", got, calls.Load())
	}
}
