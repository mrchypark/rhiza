package quepaxa

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

type hedgeTransport struct {
	Transport
	read func(context.Context, NodeID) (Slot, error)
}

func (h hedgeTransport) ReadTip(ctx context.Context, id NodeID) (Slot, error) {
	return h.read(ctx, id)
}

func TestReadIndexPreferredPeerFreshAndRecoverable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cores, transport := newTestCluster(t)
		c := cores["n1"]
		round := func(ctx context.Context, good NodeID, tip Slot, silent bool, calls int, delay time.Duration) {
			t.Helper()
			seen := make(chan NodeID, 3)
			c.transport = hedgeTransport{transport, func(ctx context.Context, id NodeID) (Slot, error) {
				seen <- id
				if id == good {
					return tip, nil
				}
				if silent {
					<-ctx.Done()
					return 0, ctx.Err()
				}
				return 0, ErrQuorumUnavailable
			}}
			start := time.Now()
			got, source, err := c.ReadIndex(ctx)
			synctest.Wait()
			if elapsed := time.Since(start); elapsed != delay || len(seen) != calls {
				t.Fatalf("calls=%d elapsed=%s, want %d %s", len(seen), elapsed, calls, delay)
			}
			if calls == 2 && <-seen == <-seen {
				t.Fatal("duplicate voter")
			}
			if good == "" {
				if !errors.Is(err, ErrQuorumUnavailable) {
					t.Fatalf("minority error=%v", err)
				}
				return
			}
			if err != nil || got != tip || source != good {
				t.Fatalf("tip=%d source=%s err=%v, want %d from %s", got, source, err, tip, good)
			}
		}
		ctx := context.Background()
		round(ctx, "n2", 1, false, 2, 0)
		for i := range 100 {
			round(ctx, "n2", Slot(i+2), false, 1, 0)
		}
		round(ctx, "n3", 102, false, 2, 0)
		round(ctx, "n3", 103, false, 1, 0)
		round(ctx, "n2", 104, true, 2, readPeerHedge)
		round(ctx, "n2", 105, false, 1, 0)
		short, cancel := context.WithTimeout(ctx, readPeerHedge)
		defer cancel()
		round(short, "n3", 106, true, 2, 0)
		round(ctx, "", 0, false, 2, 0)
	})
}

func TestReadIndexPreferredPeerWaitsForLateSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cores, transport := newTestCluster(t)
		c := cores["n1"]
		c.readPeer.Store(&readPeerHint{configID: 1, id: "n2"})
		c.transport = hedgeTransport{transport, func(ctx context.Context, id NodeID) (Slot, error) {
			if id == "n3" {
				return 0, ErrQuorumUnavailable
			}
			time.Sleep(3 * readPeerHedge)
			return 9, ctx.Err()
		}}
		tip, id, err := c.ReadIndex(context.Background())
		if err != nil || tip != 9 || id != "n2" {
			t.Fatalf("late quorum: %d %s %v", tip, id, err)
		}
	})
}

func TestReadIndexPreferredPeerLocalSourceAndRoster(t *testing.T) {
	cores, transport := newTestCluster(t)
	c := cores["n1"]
	c.transport = hedgeTransport{transport, func(_ context.Context, id NodeID) (Slot, error) {
		if id == "n3" {
			return 0, ErrQuorumUnavailable
		}
		return 0, nil
	}}
	// Local is first in this roster, so it wins the tie on an empty log.
	tip, id, err := c.ReadIndex(t.Context())
	if err != nil || tip != 0 || id != "n1" {
		t.Fatalf("empty quorum: %d %s %v", tip, id, err)
	}
	ctx := context.Background()
	if got := c.readStandby(ctx, 1, c.config.Members); got != "n3" {
		t.Fatalf("standby=%q, want n3", got)
	}
	if c.readStandby(ctx, 2, c.config.Members) != "" ||
		c.readStandby(ctx, 1, []Member{{ID: "n2"}, {ID: "n3"}, {ID: "n4"}}) != "" ||
		c.readStandby(ctx, 1, []Member{{ID: "n1"}, {ID: "n3"}, {ID: "n4"}}) != "" {
		t.Fatal("used preference outside its configuration or roster")
	}
}
