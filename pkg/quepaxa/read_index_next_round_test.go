package quepaxa

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestReadIndexNextRoundBound(t *testing.T) {
	for _, mode := range []string{"timeout", "finish", "full", "cancel", "early-finish", "early-full"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var r readIndexRounds
				start := time.Now()
				for range 2 {
					if batch, _ := r.enter(t.Context()); batch != nil || r.seal() != nil || r.wake != nil || !time.Now().Equal(start) {
						t.Fatal("earlier owner unexpectedly waited or joined")
					}
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if batch, _ := r.enter(ctx); batch != nil {
					t.Fatal("joined sealed round")
				}
				join := func() *readIndexBatch {
					b, _ := r.enter(t.Context())
					if b == nil {
						t.Fatal("missed open round")
					}
					return b
				}
				b := join()
				if mode == "early-finish" {
					r.finish()
				}
				if mode == "early-full" && (join() != b || join() != b) {
					t.Fatal("different batches")
				}
				sealed := make(chan *readIndexBatch, 1)
				go func() { sealed <- r.seal() }()
				synctest.Wait()
				if mode != "early-finish" && mode != "early-full" && len(sealed) != 0 {
					t.Fatal("sealed without trigger")
				}
				switch mode {
				case "finish":
					r.finish()
				case "full":
					if join() != b {
						t.Fatal("third caller did not join")
					}
					synctest.Wait()
					if len(sealed) != 0 {
						t.Fatal("three callers triggered early seal")
					}
					if join() != b {
						t.Fatal("fourth caller did not join")
					}
				case "cancel":
					cancel()
				}
				if got := <-sealed; got != b {
					t.Fatal("sealed a different batch")
				}
				want := time.Duration(0)
				if mode == "timeout" {
					want = 75 * time.Microsecond
				}
				if elapsed := time.Since(start); elapsed != want {
					t.Fatalf("seal after %v, want %v", elapsed, want)
				}
				if r.open || r.pending != nil || r.wake != nil || r.ownerDone != nil {
					t.Fatal("sealed round still reachable")
				}
				close(b.done)
				for r.active > 0 {
					r.finish()
				}
				if late, _ := r.enter(t.Context()); late != nil || r.seal() != nil || time.Since(start) != want {
					t.Fatal("late round reused old result or wait")
				}
				r.finish()
			})
		})
	}
}
