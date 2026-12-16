package network

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestBeforeAckSQLWaveLinger(t *testing.T) {
	for _, participants := range []int{4, 5, 16, 17} {
		t.Run(strconv.Itoa(participants), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				values := make(chan []byte, participants)
				b := newSQLBatcher(func(_ context.Context, value []byte) (quepaxa.Slot, error) {
					values <- value
					return 1, nil
				}, nil)
				defer b.Close()
				b.enablePublicationHint()
				b.participants.Add(int64(participants))
				done := make(chan error, participants)
				start := time.Now()
				for i := range participants {
					go func() {
						_, err := b.submit(t.Context(), types.SQLCommand{RequestID: "wave-" + strconv.Itoa(i), SQL: "SELECT 1"})
						b.participants.Add(-1)
						done <- err
					}()
					synctest.Wait()
					if i+1 < participants && len(values) != 0 {
						t.Fatalf("dispatched at %d while a receipt lookup was outstanding", i+1)
					}
				}
				if len(values) != 1 || !time.Now().Equal(start) {
					t.Fatal("complete wave did not dispatch immediately")
				}
				cmds, ok, err := types.DecodeSQLBatch(<-values)
				if !ok || err != nil || len(cmds) != participants {
					t.Fatalf("got %d commands, want %d: %v", len(cmds), participants, err)
				}
				for range participants {
					if err := <-done; err != nil {
						t.Fatal(err)
					}
				}
			})
		})
	}
}

func TestBeforeAckSQLWaveGuards(t *testing.T) {
	b := &mutationBatcher[types.SQLCommand]{publication: &publicationHint{}, inflight: make(chan struct{}, 1)}
	items := make([]*batchItem, 4)
	for i := range items {
		items[i] = &batchItem{ctx: t.Context()}
	}
	b.participants.Store(3)
	if b.completeBeforeAckWave(items[:3]) {
		t.Error("three callers skipped linger")
	}
	b.participants.Store(4)
	if !b.completeBeforeAckWave(items) {
		t.Fatal("four active callers did not qualify")
	}
	b.inflight <- struct{}{}
	if b.completeBeforeAckWave(items) {
		t.Error("skipped linger during an in-flight batch")
	}
	<-b.inflight
	b.localMode = true
	if b.completeBeforeAckWave(items) {
		t.Error("local batch skipped linger")
	}
	b.localMode = false
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	items[1].ctx = ctx
	if b.completeBeforeAckWave(items) {
		t.Error("canceled caller counted toward complete wave")
	}
	items[1].ctx = t.Context()
	b.publication = nil
	if b.completeBeforeAckWave(items) {
		t.Error("async batch skipped linger")
	}
}
