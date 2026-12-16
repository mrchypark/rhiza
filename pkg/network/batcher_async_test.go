package network

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestFixedAsyncBatchOverlap(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		name := "default"
		if enabled {
			name = "fixed-async"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				batches := make(chan []byte, 9)
				b := newSQLBatcher(func(ctx context.Context, data []byte) (quepaxa.Slot, error) {
					batches <- data
					select {
					case <-release:
						return 1, nil
					case <-ctx.Done():
						return 0, ctx.Err()
					}
				}, nil)
				defer b.Close()
				if enabled {
					s := &Server{sqlBatcher: b}
					s.EnableFixedAsyncBatchOverlap()
				}
				done := make(chan error, 9)
				submit := func(id string) {
					go func() {
						_, err := b.submit(t.Context(), types.SQLCommand{RequestID: id, SQL: "SELECT 1"})
						done <- err
					}()
					synctest.Wait()
				}
				submit("first")
				<-batches
				for _, id := range []string{"a", "b", "c"} {
					submit(id)
				}
				time.Sleep(2 * maxAdaptiveLinger)
				synctest.Wait()
				if len(batches) != 0 {
					t.Fatal("small follow-up overlapped")
				}
				submit("d")
				time.Sleep(2 * maxAdaptiveLinger)
				synctest.Wait()
				if enabled {
					if len(batches) != 1 || len(b.inflight) != 2 {
						t.Fatal("expected one charged follow-up")
					}
					commands, ok, err := types.DecodeSQLBatch(<-batches)
					if err != nil || !ok || len(commands) != 4 {
						t.Fatalf("follow-up count=%d batch=%t err=%v", len(commands), ok, err)
					}
				}
				for _, id := range []string{"e", "f", "g", "h"} {
					submit(id)
				}
				time.Sleep(2 * maxAdaptiveLinger)
				synctest.Wait()
				if len(batches) != 0 || len(done) != 0 {
					t.Fatal("extra overlap or early acknowledgement")
				}
				close(release)
				for range 9 {
					if err := <-done; err != nil {
						t.Fatal(err)
					}
				}
			})
		})
	}
}

func TestFixedAsyncBatchOverlapSelection(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*Server)
		want bool
	}{
		{"direct", func(*Server) {}, true},
		{"local", func(s *Server) { s.localMode = true }, false},
		{"managed", func(s *Server) { s.managedProfile = &ManagedPeerProfile{} }, false},
		{"guarded", func(s *Server) { s.generationCheck = func(context.Context, quepaxa.Slot) error { return nil } }, false},
		{"barrier", func(s *Server) { s.SetDurabilityBarrier(func(context.Context, quepaxa.Slot) error { return nil }) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Server{
				sqlBatcher:   &mutationBatcher[types.SQLCommand]{},
				kvBatcher:    &mutationBatcher[types.KVCommand]{},
				graphBatcher: &mutationBatcher[types.GraphCommand]{},
			}
			tc.set(s)
			s.EnableFixedAsyncBatchOverlap()
			if s.sqlBatcher.asyncOverlap != tc.want || s.kvBatcher.asyncOverlap != tc.want || s.graphBatcher.asyncOverlap != tc.want {
				t.Fatalf("incorrect overlap selection, want %t", tc.want)
			}
		})
	}
}
