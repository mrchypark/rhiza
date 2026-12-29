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

func TestBeforeAckSQLBurstWithOutstandingReceipts(t *testing.T) {
	for _, arrivals := range []int{2, 16} {
		t.Run(strconv.Itoa(arrivals), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				values := make(chan []byte, arrivals)
				b := newSQLBatcher(func(_ context.Context, value []byte) (quepaxa.Slot, error) {
					values <- value
					return 1, nil
				}, nil)
				defer b.Close()
				b.enablePublicationHint()
				b.participants.Add(16)
				done := make(chan error, arrivals)
				submit := func(i int) {
					go func() {
						_, err := b.submit(t.Context(), types.SQLCommand{RequestID: strconv.Itoa(i), SQL: "INSERT INTO t VALUES (1)"})
						b.participants.Add(-1)
						done <- err
					}()
					synctest.Wait()
				}
				submit(0)
				time.Sleep(10 * time.Nanosecond)
				submit(1)
				start := time.Now()
				time.Sleep(100 * time.Microsecond)
				if len(values) != 0 {
					t.Fatal("short arrival interval split a pending receipt wave")
				}
				for i := 2; i < arrivals; i++ {
					submit(i)
				}
				// In the two-arrival case the other callers never enqueue.
				cmds, ok, err := types.DecodeSQLBatch(<-values)
				if !ok || err != nil || len(cmds) != arrivals || len(values) != 0 {
					t.Fatalf("got %d commands, want %d: %v", len(cmds), arrivals, err)
				}
				if elapsed := time.Since(start); elapsed > maxAdaptiveLinger {
					t.Fatalf("waited %v after burst", elapsed)
				}
				for range arrivals {
					if err := <-done; err != nil {
						t.Fatal(err)
					}
				}
			})
		})
	}
}

func TestBeforeAckSQLWaveLinger(t *testing.T) {
	for _, participants := range []int{16, 17} {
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
