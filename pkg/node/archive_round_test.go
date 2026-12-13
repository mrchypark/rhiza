package node

import (
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func TestArchiveRoundStaggersWithinSyncInterval(t *testing.T) {
	members := []quepaxa.Member{{ID: "c"}, {ID: "a"}, {ID: "b"}}
	for _, tc := range []struct{ interval, spacing time.Duration }{
		{100 * time.Millisecond, 12500 * time.Microsecond},
		{time.Minute, 16 * time.Millisecond},
	} {
		interval := tc.interval
		now := time.Unix(1700000000, 0)
		first, zero := archiveRound(now, interval, "a", members)
		if first <= 0 || zero != 0 {
			t.Fatalf("first voter: next=%v wait=%v", first, zero)
		}
		cut := now.Add(first)
		for _, started := range []time.Time{cut, cut.Add(time.Millisecond), cut.Add(2 * time.Millisecond)} {
			a, _ := archiveRound(cut, interval, "a", members)
			b, middle := archiveRound(started, interval, "b", members)
			c, last := archiveRound(started, interval, "c", members)
			if !cut.Add(a).Equal(started.Add(b)) || c != b || middle != tc.spacing || last != 2*middle || a+last > interval {
				t.Fatalf("misaligned or late round: a=%v b=%v+%v c=%v+%v", a, b, middle, c, last)
			}
		}
		for _, list := range [][]quepaxa.Member{nil, {{ID: "a"}}, {{ID: "b"}, {ID: "c"}}} {
			if next, wait := archiveRound(now, interval, "a", list); next != interval || wait != 0 {
				t.Fatalf("unexpected schedule without multi-voter rank: %v+%v", next, wait)
			}
		}
	}
}

func TestArchiveRoundPeerCoversCutThenStops(t *testing.T) {
	ctx := t.Context()
	n, _, _, bucket := newManagedPublisherInterleavingFixture(t, ctx)
	peer, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, "publisher-interleaving", 1, types.ValidateManagedGraphExecutionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	propose := func(id, sql string) quepaxa.Slot {
		t.Helper()
		value, err := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: id, Statements: []types.SQLStatement{{SQL: sql}}}})
		if err != nil {
			t.Fatal(err)
		}
		slot, _, err := n.core.Propose(ctx, value)
		if err != nil {
			t.Fatal(err)
		}
		if err := n.material.Apply(ctx, uint64(slot), value); err != nil {
			t.Fatal(err)
		}
		return slot
	}
	cut := propose("first", "CREATE TABLE cuts (id INTEGER PRIMARY KEY)")
	if err := peer.SyncThrough(ctx, n.core, cut); err != nil {
		t.Fatal(err)
	}
	next := propose("second", "INSERT INTO cuts VALUES (2)")
	if err := n.syncArchiveRound(ctx, cut); err != nil {
		t.Fatal(err)
	}
	if n.archive.Tip() != cut {
		t.Fatalf("covered cut triggered a redundant suffix: tip=%v want=%v", n.archive.Tip(), cut)
	}
	// With no further peer publication, this voter must handle the entire
	// pending suffix, including a decision made after the second cut.
	last := propose("third", "INSERT INTO cuts VALUES (3)")
	if err := n.syncArchiveRound(ctx, next); err != nil {
		t.Fatal(err)
	}
	if err := peer.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if peer.Tip() != last {
		t.Fatalf("survivor published through %v, want %v", peer.Tip(), last)
	}
}

func TestArchiveRoundRetiredVoterCannotPublish(t *testing.T) {
	ctx := t.Context()
	n, peers, _, _ := newManagedPublisherInterleavingFixture(t, ctx)
	proposer := n.core
	n.core = peers["n3"]
	n.config.NodeID = "n3"
	if !n.core.IsVoter() {
		t.Fatal("expected an initial voter")
	}
	target := quepaxa.Cluster{ConfigID: 2, Members: proposer.CurrentCluster().Members[:2]}
	if _, err := proposer.BeginReconfiguration(ctx, target); err != nil {
		t.Fatal(err)
	}
	if err := proposer.FinishReconfiguration(ctx); err != nil {
		t.Fatal(err)
	}
	page, _, err := proposer.DecisionsFrom(1, 128)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.core.AcceptCertifiedValues(page); err != nil {
		t.Fatal(err)
	}
	if n.core.IsVoter() || n.core.Tip() == 0 {
		t.Fatal("retired voter did not learn the terminal slot")
	}
	if err := n.syncArchiveRound(ctx, n.core.Tip()); err != nil {
		t.Fatal(err)
	}
	if n.archive.Tip() != 0 {
		t.Fatalf("retired voter published through %v", n.archive.Tip())
	}
}
