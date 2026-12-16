package node

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

type roundProbeBucket struct {
	objstore.Bucket
	onHead      func()
	heads, puts atomic.Int32
}

func (b *roundProbeBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	if name == "publisher-interleaving/archive/head.bin" && b.heads.Add(1) == 1 {
		b.onHead()
	}
	return b.Bucket.Attributes(ctx, name)
}

func (b *roundProbeBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	b.puts.Add(1)
	return b.Bucket.Upload(ctx, name, r, opts...)
}

func TestArchiveRoundDecisionDuringRefresh(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode types.ObjectStoreDurability
		seed bool
	}{
		{"before-ack-empty", types.ObjectStoreDurabilityBeforeAck, false},
		{"before-ack-covered", types.ObjectStoreDurabilityBeforeAck, true},
		{"async-zero-cut", types.ObjectStoreDurabilityAsync, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			n, _, _, bucket := newManagedPublisherInterleavingFixture(t, ctx)
			n.config.ObjStoreDurability = tc.mode
			propose := func(id, sql string) {
				t.Helper()
				value, err := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: id, Statements: []types.SQLStatement{{SQL: sql}}}})
				if err != nil {
					t.Fatal(err)
				}
				if _, _, err := n.core.Propose(ctx, value); err != nil {
					t.Fatal(err)
				}
			}
			if tc.seed {
				propose("seed", "CREATE TABLE seed (id INTEGER PRIMARY KEY)")
				if err := n.archive.SyncThrough(ctx, n.core, n.core.Tip()); err != nil {
					t.Fatal(err)
				}
			}
			cut := n.core.Tip()
			probe := &roundProbeBucket{Bucket: bucket, onHead: func() {
				propose("late", "CREATE TABLE late (id INTEGER PRIMARY KEY)")
			}}
			archive, err := recovery.NewAppendOnlyManagerWithValueValidator(probe, "publisher-interleaving", 1, types.ValidateManagedGraphExecutionPolicy)
			if err != nil {
				t.Fatal(err)
			}
			defer archive.Close()
			n.archive = archive
			if err := n.syncArchiveRound(ctx, 0); err != nil {
				t.Fatal(err)
			}
			if probe.heads.Load() == 0 || n.core.Tip() <= cut {
				t.Fatal("round did not refresh or observe a later decision")
			}
			if tc.mode == types.ObjectStoreDurabilityBeforeAck {
				if archive.Tip() != cut || probe.puts.Load() != 0 {
					t.Fatalf("covered cut %d chased new tip %d with %d PUTs", cut, archive.Tip(), probe.puts.Load())
				}
				// Without a foreground publisher the next round must take over.
				if err := n.syncArchiveRound(ctx, 0); err != nil {
					t.Fatal(err)
				}
			}
			if archive.Tip() != n.core.Tip() || probe.puts.Load() != 2 {
				t.Fatalf("tip=%d want=%d puts=%d want=2", archive.Tip(), n.core.Tip(), probe.puts.Load())
			}
			heads := probe.heads.Load()
			if err := n.syncArchiveRound(ctx, 0); err != nil {
				t.Fatal(err)
			}
			if delta := probe.heads.Load() - heads; delta != 1 || probe.puts.Load() != 2 {
				t.Fatalf("idle round: HEAD delta=%d total PUTs=%d, want 1/2", delta, probe.puts.Load())
			}
		})
	}
}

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
