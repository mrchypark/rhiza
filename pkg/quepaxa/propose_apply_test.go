package quepaxa

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/mrchypark/rhiza/pkg/qlog"
)

func TestProposeForApplyJoinsLearnerAndPreparation(t *testing.T) {
	for _, mode := range []string{"wal-first", "learn-first", "both-fail", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				wal, err := qlog.Open(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				defer wal.Close()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				learn, prep := make(chan struct{}), make(chan struct{})
				learning, preparing := false, false
				transport := &mockTransport{sendDecision: func(ctx context.Context, d Decision) error {
					learning = true
					<-learn
					if mode == "both-fail" {
						return errors.New("learner unavailable")
					}
					return ctx.Err()
				}}
				core := newCore("n1", &Cluster{Members: []Member{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}}}, wal, transport)
				walErr := errors.New("prepare failed")
				result := make(chan error, 1)
				go func() {
					slot, err := core.ProposeForApply(ctx, []byte("write"), func(ctx context.Context, slot Slot) error {
						preparing = true
						<-prep
						if mode == "both-fail" {
							return walErr
						}
						return core.EnsureDurableThrough(ctx, slot)
					})
					if slot != 1 {
						t.Errorf("slot=%d, want 1", slot)
					}
					result <- err
				}()
				synctest.Wait()
				if !learning || !preparing {
					t.Errorf("learning=%v preparing=%v, want both active", learning, preparing)
				}
				first, second := learn, prep
				if mode == "wal-first" {
					first, second = prep, learn
				}
				if mode == "cancel" {
					cancel()
				}
				close(first)
				synctest.Wait()
				if len(result) != 0 {
					t.Error("proposal returned before both phases finished")
				}
				close(second)
				err = <-result
				switch mode {
				case "both-fail":
					if !errors.Is(err, ErrQuorumUnavailable) || !errors.Is(err, walErr) {
						t.Fatalf("lost phase failure: %v", err)
					}
				case "cancel":
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("lost cancellation: %v", err)
					}
				default:
					if err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
					core.commits = newGroupCommit(func() error { return errors.New("duplicate sync") })
					if err := core.EnsureDurableThrough(ctx, 1); err != nil {
						t.Fatal(err)
					}
				}
			})
		})
	}
}
