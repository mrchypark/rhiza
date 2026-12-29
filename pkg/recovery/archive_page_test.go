package recovery

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestDecisionPage(t *testing.T) {
	last := ^quepaxa.Slot(0)
	refs := []Extent{{End: 4}, {End: 8}, {End: 10}, {End: last}}
	for _, tc := range []struct {
		from                quepaxa.Slot
		limit, start, count int
	}{{4, 1, 0, 1}, {4, 2, 0, 2}, {5, 4, 1, 1}, {6, 6, 1, 3}, {last, 256, 3, 1}} {
		page := decisionPage(refs, tc.from, tc.limit)
		if len(page) != tc.count || &page[0] != &refs[tc.start] {
			t.Fatalf("wrong page for %+v", tc)
		}
	}
	if len(decisionPage(refs[:3], 11, 1)) != 0 {
		t.Fatal("page past tip")
	}
}

func BenchmarkArchiveReplayPage(b *testing.B) {
	refs := make([]Extent, 32768)
	for i := range refs {
		refs[i].End = quepaxa.Slot(i + 1)
	}
	const from = 32000
	const limit = 256
	b.Run("full-copy", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			page := slices.Clone(refs)
			for page[0].End < from {
				page = page[1:]
			}
			if page[limit-1].End != from+limit-1 {
				b.Fatal("wrong page")
			}
		}
	})
	b.Run("bounded-copy", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			page := slices.Clone(decisionPage(refs, from, limit))
			if page[limit-1].End != from+limit-1 {
				b.Fatal("wrong page")
			}
		}
	})
}

func TestArchiveConcurrentReplayGET(t *testing.T) {
	ctx, base, core, _, writer := newArchiveSyncAdmissionManagers(t)
	if _, _, err := core.Propose(ctx, []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := writer.SyncThrough(ctx, core, core.Tip()); err != nil {
		t.Fatal(err)
	}
	for _, cancelFirst := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			block := &blockingGetBucket{Bucket: base, started: make(chan struct{}), release: make(chan struct{})}
			bucket := &countingBucket{Bucket: block}
			reader := NewManager(bucket, "cluster", 1)
			defer reader.Close()
			if err := reader.Load(t.Context()); err != nil {
				t.Fatal(err)
			}
			before := bucket.blockGets.Load()
			block.block.Store(true)
			read := func(ctx context.Context) error {
				values, _, err := reader.DecisionsFrom(ctx, 1, 1)
				if err == nil && (len(values) != 1 || values[0].Slot != 1) {
					return errors.New("wrong page")
				}
				return err
			}
			first, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- read(first) }()
			<-block.started
			const n = 12
			results := make(chan error, n)
			for range n {
				go func() { results <- read(t.Context()) }()
			}
			synctest.Wait()
			waiter, stop := context.WithCancel(t.Context())
			stop()
			if err := read(waiter); !errors.Is(err, context.Canceled) {
				t.Errorf("cancelled waiter: %v", err)
			}
			want := uint64(1)
			if cancelFirst {
				cancel()
				want++
			} else {
				close(block.release)
			}
			if err := <-done; (cancelFirst && !errors.Is(err, context.Canceled)) || (!cancelFirst && err != nil) {
				t.Errorf("first: %v", err)
			}
			for range n {
				if err := <-results; err != nil {
					t.Error(err)
				}
			}
			if got := bucket.blockGets.Load() - before; got != want {
				t.Errorf("block GETs = %d, want %d", got, want)
			}
		})
	}
}
