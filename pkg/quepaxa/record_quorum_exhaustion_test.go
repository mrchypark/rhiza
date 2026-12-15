package quepaxa

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrchypark/rhiza/pkg/qlog"
)

type exhaustionTransport struct {
	Transport
	record func(context.Context, NodeID, RecordRequest) (Summary, error)
}

func (tr exhaustionTransport) SendRecord(ctx context.Context, id NodeID, req RecordRequest) (Summary, error) {
	return tr.record(ctx, id, req)
}

func TestRecordQuorumExhaustion(t *testing.T) {
	cause := errors.New("record failed")
	for _, scenario := range []string{"errors", "mismatch", "success", "cancel"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			blocked, stopped := make(chan struct{}), make(chan struct{})
			tr := exhaustionTransport{record: func(call context.Context, id NodeID, req RecordRequest) (Summary, error) {
				if id == "c" {
					close(blocked)
					if scenario == "cancel" {
						cancel()
					}
					<-call.Done()
					close(stopped)
					return Summary{}, call.Err()
				}
				<-blocked
				switch scenario {
				case "errors":
					return Summary{}, cause
				case "mismatch":
					return Summary{RecorderID: id}, nil
				case "cancel":
					<-call.Done()
					return Summary{}, call.Err()
				}
				return Summary{RecorderID: id, ReconfigurationID: req.ReconfigurationID}, nil
			}}
			core := &Core{config: &Cluster{Members: []Member{{ID: "a"}, {ID: "b"}, {ID: "c"}}}, transport: tr}
			req := RecordRequest{Slot: 1, Step: 4, ReconfigurationID: ValueHash{1}}
			got, err := core.recordQuorum(ctx, map[NodeID]RecordRequest{"a": req, "b": req, "c": req})
			select {
			case <-stopped:
			case <-time.After(5 * time.Second):
				t.Fatal("outstanding recorder not canceled")
			}
			switch scenario {
			case "success":
				if err != nil || len(got) != 2 {
					t.Fatalf("expected quorum, got %v, %v", got, err)
				}
			case "cancel":
				if err != context.Canceled || got != nil {
					t.Fatalf("expected caller cancellation, got %v, %v", got, err)
				}
			default:
				if got != nil || !errors.Is(err, ErrQuorumUnavailable) || ctx.Err() != nil {
					t.Fatalf("expected exhaustion before deadline, got %v, %v", got, err)
				}
				if scenario == "errors" && !errors.Is(err, cause) {
					t.Fatalf("lost recorder cause: %v", err)
				}
				if scenario == "mismatch" && !strings.Contains(err.Error(), "mismatched reconfiguration ID") {
					t.Fatalf("lost mismatch cause: %v", err)
				}
			}
		})
	}
}

func TestRecordQuorumFailureBeforeTwoSuccesses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		tr := exhaustionTransport{record: func(ctx context.Context, id NodeID, req RecordRequest) (Summary, error) {
			if id == "a" {
				return Summary{}, errors.New("first recorder failed")
			}
			<-release
			return Summary{RecorderID: id}, nil
		}}
		core := &Core{config: &Cluster{Members: []Member{{ID: "a"}, {ID: "b"}, {ID: "c"}}}, transport: tr}
		done := make(chan struct{})
		go func() {
			defer close(done)
			got, err := core.recordQuorum(t.Context(), map[NodeID]RecordRequest{"a": {}, "b": {}, "c": {}})
			if err != nil || len(got) != 2 {
				t.Errorf("expected both surviving votes, got %v, %v", got, err)
			}
		}()
		synctest.Wait() // Only the failed response can have been consumed.
		close(release)
		<-done
	})
}

func TestRecordQuorumExhaustionWaitsForLocalReceipt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wal, err := qlog.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		defer wal.Close()
		syncing, release := make(chan struct{}), make(chan struct{})
		cause := errors.New("remote failure")
		tr := exhaustionTransport{record: func(context.Context, NodeID, RecordRequest) (Summary, error) {
			<-syncing
			return Summary{}, cause
		}}
		core := newCore("a", &Cluster{Members: []Member{{ID: "a"}, {ID: "b"}, {ID: "c"}}}, wal, tr)
		core.commits.sync = func() error {
			close(syncing)
			<-release
			return wal.Sync()
		}
		req := RecordRequest{Slot: 1, Step: 4, Proposal: newProposal(highestPriority, "a", []byte("vote"))}
		done := make(chan error, 1)
		go func() {
			_, err := core.recordQuorum(t.Context(), map[NodeID]RecordRequest{"a": req, "b": req, "c": req})
			done <- err
		}()
		<-syncing
		synctest.Wait()
		select {
		case err := <-done:
			close(release)
			synctest.Wait()
			t.Fatalf("returned before local receipt sync: %v", err)
		default:
		}
		close(release)
		if err := <-done; !errors.Is(err, ErrQuorumUnavailable) || !errors.Is(err, cause) {
			t.Fatalf("expected remote failure after local receipt sync, got %v", err)
		}
	})
}
