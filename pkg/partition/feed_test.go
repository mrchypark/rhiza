package partition

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrchypark/rhiza/pkg/network"
)

func feedSnapshot(partition string, slot uint64, rows ...[]any) Snapshot {
	return Snapshot{
		SourceID:  "src-1",
		Partition: partition,
		Table:     "grants",
		Slot:      slot,
		Columns:   []string{"id", "partition_id", "role"},
		Rows:      rows,
	}
}

func TestFeedSingleflightAndDiskCache(t *testing.T) {
	dir := t.TempDir()
	cache, err := NewDiskCache(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	store := NewFeedStore(FeedConfig{Cache: cache})
	scope := Scope{SourceID: "src-1", Table: "grants", Partition: "tenant-a"}

	var arrived atomic.Int32
	var calls atomic.Int32
	gate := make(chan struct{})
	srv := httptest.NewServer(FeedHandler(func(r *http.Request) (ResolvedSource, error) {
		arrived.Add(1)
		return ResolvedSource{
			Scope: scope,
			Key:   "token-a",
			Source: func(ctx context.Context) (Snapshot, error) {
				calls.Add(1)
				<-gate
				return feedSnapshot("tenant-a", 10, []any{"u1", "tenant-a", "admin"}), nil
			},
		}, nil
	}, store))
	defer srv.Close()

	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			remote, err := RemoteFeedSource(srv.URL+"/partition", "token-a", 0)
			if err != nil {
				errs <- err
				return
			}
			got, err := remote(t.Context())
			if err != nil {
				errs <- err
				return
			}
			if got.Slot != 10 || len(got.Rows) != 1 || got.Rows[0][2] != "admin" {
				errs <- fmt.Errorf("unexpected snapshot: %+v", got)
			}
		}()
	}

	deadline := time.Now().Add(5 * time.Second)
	for (arrived.Load() < workers || calls.Load() == 0) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	// Give the final goroutine time to enter singleflight.Do after resolve returns.
	time.Sleep(25 * time.Millisecond)
	close(gate)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("expected singleflight to collapse 8 concurrent calls to 1, got %d", calls.Load())
	}

	// Simulate restart: new DiskCache + new FeedStore pointing to same dir,
	// seeded with known slot via NotifyHint, must serve from disk without querying source.
	restartedCache, err := NewDiskCache(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := restartedCache.Put(func() *cachedSnapshot {
		c, _ := buildCachedSnapshot(feedSnapshot("tenant-a", 10, []any{"u1", "tenant-a", "admin"}))
		return c
	}()); err != nil {
		t.Fatal(err)
	}
	restartedStore := NewFeedStore(FeedConfig{Cache: restartedCache, TrustHints: true})
	restartedStore.NotifyHint(scope, 10)
	var postRestartCalls atomic.Int32
	srv2 := httptest.NewServer(FeedHandler(func(r *http.Request) (ResolvedSource, error) {
		return ResolvedSource{
			Scope: scope,
			Key:   "token-a",
			Source: func(context.Context) (Snapshot, error) {
				postRestartCalls.Add(1)
				return Snapshot{}, errors.New("should have hit disk cache")
			},
		}, nil
	}, restartedStore))
	defer srv2.Close()

	remote2, err := RemoteFeedSource(srv2.URL+"/partition", "token-a", 0)
	if err != nil {
		t.Fatal(err)
	}
	got2, err := remote2(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got2.Slot != 10 || postRestartCalls.Load() != 0 {
		t.Fatalf("expected disk cache hit with 0 source calls, got slot=%d calls=%d", got2.Slot, postRestartCalls.Load())
	}
}

func TestFlightGroupCallerCancellationIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var fg flightGroup[int]
		started := make(chan struct{})
		release := make(chan struct{})

		ctx1, cancel1 := context.WithCancel(t.Context())
		err1Ch := make(chan error, 1)
		go func() {
			_, err, _ := fg.Do(ctx1, "k", func() (int, error) {
				close(started)
				<-release
				return 42, nil
			})
			err1Ch <- err
		}()
		<-started

		val2Ch := make(chan int, 1)
		err2Ch := make(chan error, 1)
		go func() {
			v, err, _ := fg.Do(t.Context(), "k", func() (int, error) {
				return 99, nil
			})
			val2Ch <- v
			err2Ch <- err
		}()
		synctest.Wait()
		cancel1()
		if err := <-err1Ch; !errors.Is(err, context.Canceled) {
			t.Fatalf("expected caller 1 context.Canceled, got %v", err)
		}
		close(release)
		if err := <-err2Ch; err != nil {
			t.Fatalf("caller 2 should not be poisoned by caller 1 cancel: %v", err)
		}
		if v := <-val2Ch; v != 42 {
			t.Fatalf("expected shared result 42, got %d", v)
		}
	})
}

func TestDiskCacheEvictionAndRestartAccounting(t *testing.T) {
	dir := t.TempDir()
	// Uncompressed small records (<1KiB) so !s2Coded path is exercised.
	s1 := feedSnapshot("p1", 1, []any{"u1", "p1", "reader-role-1"})
	s2 := feedSnapshot("p2", 2, []any{"u2", "p2", "writer-role-2"})
	s3 := feedSnapshot("p3", 3, []any{"u3", "p3", "owner-role-3"})
	c1, err := buildCachedSnapshot(s1)
	if err != nil {
		t.Fatal(err)
	}
	c2, err := buildCachedSnapshot(s2)
	if err != nil {
		t.Fatal(err)
	}
	c3, err := buildCachedSnapshot(s3)
	if err != nil {
		t.Fatal(err)
	}
	recSize := int64(len(encodeDiskCacheRecord(c1)))
	cache, err := NewDiskCache(dir, recSize*2+10)
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.Put(c1); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	if err := cache.Put(c2); err != nil {
		t.Fatal(err)
	}
	// Re-open cache from disk; overwrite c1 (already on disk, not inMem) and add c3.
	reopened, err := NewDiskCache(dir, recSize*2+10)
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.Put(c1); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	if err := reopened.Put(c3); err != nil {
		t.Fatal(err)
	}
	if _, ok := reopened.Get(Scope{SourceID: "src-1", Table: "grants", Partition: "p2"}, 2); ok {
		t.Fatal("expected oldest entry p2 to be evicted")
	}
	if _, ok := reopened.Get(Scope{SourceID: "src-1", Table: "grants", Partition: "p1"}, 1); !ok {
		t.Fatal("expected refreshed entry p1 to remain")
	}
	if _, ok := reopened.Get(Scope{SourceID: "src-1", Table: "grants", Partition: "p3"}, 3); !ok {
		t.Fatal("expected newest entry p3 to remain")
	}
}

func TestFeedLongPollChangeFeedAndCompaction(t *testing.T) {
	store := NewFeedStore(FeedConfig{MaxBufferedOps: 3, MaxWait: 2 * time.Second, TrustHints: true})
	scopeA := Scope{SourceID: "src-1", Table: "grants", Partition: "A"}
	scopeB := Scope{SourceID: "src-1", Table: "grants", Partition: "B"}

	var mu sync.Mutex
	curA := feedSnapshot("A", 10, []any{"u1", "A", "viewer"})
	curB := feedSnapshot("B", 10, []any{"u9", "B", "owner"})

	var contentTypes []string
	var ctMu sync.Mutex
	baseHandler := FeedHandler(func(r *http.Request) (ResolvedSource, error) {
		part := r.URL.Query().Get("partition")
		tok := r.Header.Get("Authorization")
		if part == "A" && tok == "Bearer tok-a" {
			return ResolvedSource{
				Scope: scopeA,
				Key:   "tok-a",
				Source: func(context.Context) (Snapshot, error) {
					mu.Lock()
					defer mu.Unlock()
					return curA, nil
				},
			}, nil
		}
		if part == "B" && tok == "Bearer tok-b" {
			return ResolvedSource{
				Scope: scopeB,
				Key:   "tok-b",
				Source: func(context.Context) (Snapshot, error) {
					mu.Lock()
					defer mu.Unlock()
					return curB, nil
				},
			}, nil
		}
		return ResolvedSource{}, &HTTPError{Code: http.StatusForbidden, Err: errors.New("partition access denied")}
	}, store)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := httptest.NewRecorder()
		baseHandler.ServeHTTP(rec, r)
		ctMu.Lock()
		contentTypes = append(contentTypes, fmt.Sprintf("%d:%s", rec.Code, rec.Header().Get("Content-Type")))
		ctMu.Unlock()
		for k, vs := range rec.Header() {
			for _, v := range vs {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
	}))
	defer srv.Close()

	// Cross-partition access must be rejected by resolver (app-level ACL).
	denied, err := RemoteFeedSource(srv.URL+"/partition?partition=B", "tok-a", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := denied(t.Context()); err == nil {
		t.Fatal("expected 403 for unauthorized partition")
	}

	// Initial since=0 fetch returns full snapshot immediately.
	remoteA, err := RemoteFeedSource(srv.URL+"/partition?partition=A", "tok-a", 1500*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	learner, err := NewLearner("A", "grants", remoteA)
	if err != nil {
		t.Fatal(err)
	}
	if err := learner.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Long-poll when unchanged returns 304/same snapshot after short wait.
	shortRemote, err := RemoteFeedSource(srv.URL+"/partition?partition=A", "tok-a", 30*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := shortRemote(t.Context()); err != nil {
		t.Fatal(err)
	}
	gotUnchanged, err := shortRemote(t.Context())
	if err != nil || gotUnchanged.Slot != 10 {
		t.Fatalf("expected 304 unchanged at slot 10, got %+v err=%v", gotUnchanged, err)
	}

	// Long-poll wakes up immediately on RecordChanges (2 ops < MaxBufferedOps=3) -> RHF1 feed!
	go func() {
		time.Sleep(40 * time.Millisecond)
		mu.Lock()
		curA = feedSnapshot("A", 11, []any{"u1", "A", "editor"}, []any{"u2", "A", "viewer"})
		mu.Unlock()
		store.RecordChanges(scopeA, 11, []ChangeOp{
			{Kind: OpUpsert, Row: []any{"u1", "A", "editor"}},
			{Kind: OpUpsert, Row: []any{"u2", "A", "viewer"}},
		})
	}()
	if err := learner.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	res, err := learner.Query(t.Context(), network.QueryRequest{SQL: "SELECT id, role FROM grants ORDER BY id", Consistency: "local"})
	if err != nil {
		t.Fatal(err)
	}
	wantRows := [][]any{{"u1", "editor"}, {"u2", "viewer"}}
	if !reflect.DeepEqual(res.Rows, wantRows) {
		t.Fatalf("expected incremental feed rows %v, got %v", wantRows, res.Rows)
	}

	// Next 2 ops (2+2 >= MaxBufferedOps=3) trigger compaction -> full snapshot fallback.
	mu.Lock()
	curA = feedSnapshot("A", 12, []any{"u2", "A", "admin"})
	mu.Unlock()
	store.RecordChanges(scopeA, 12, []ChangeOp{
		{Kind: OpDelete, Row: []any{"u1", "A", "editor"}},
		{Kind: OpUpsert, Row: []any{"u2", "A", "admin"}},
	})
	if err := learner.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	res2, err := learner.Query(t.Context(), network.QueryRequest{SQL: "SELECT id, role FROM grants ORDER BY id", Consistency: "local"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(res2.Rows, [][]any{{"u2", "admin"}}) {
		t.Fatalf("expected compacted snapshot rows [[u2 admin]], got %v", res2.Rows)
	}

	ctMu.Lock()
	sawFeed := false
	for _, ct := range contentTypes {
		if ct == "200:"+feedType {
			sawFeed = true
		}
	}
	ctMu.Unlock()
	if !sawFeed {
		t.Fatalf("expected RHF1 feed response over wire, got %v", contentTypes)
	}
}

func TestFeedStoreDeltaFallbackAndNoStale304(t *testing.T) {
	store := NewFeedStore(FeedConfig{})
	scope := Scope{SourceID: "src-1", Table: "grants", Partition: "A"}

	var slot atomic.Uint64
	slot.Store(1)
	var contentTypes []string
	var mu sync.Mutex

	h := FeedHandler(func(r *http.Request) (ResolvedSource, error) {
		return ResolvedSource{
			Scope: scope,
			Key:   "tok",
			Source: func(context.Context) (Snapshot, error) {
				s := slot.Load()
				var rows [][]any
				for i := 0; i < 60; i++ {
					val := "shared"
					if i == 0 {
						val = fmt.Sprintf("v%d", s)
					}
					rows = append(rows, []any{fmt.Sprintf("k%02d", i), "A", val})
				}
				return feedSnapshot("A", s, rows...), nil
			},
		}, nil
	}, store)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		mu.Lock()
		contentTypes = append(contentTypes, fmt.Sprintf("%d:%s", rec.Code, rec.Header().Get("Content-Type")))
		mu.Unlock()
		for k, vs := range rec.Header() {
			for _, v := range vs {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
	}))
	defer srv.Close()

	remote, err := RemoteFeedSource(srv.URL+"/partition", "tok", 0)
	if err != nil {
		t.Fatal(err)
	}
	s1, err := remote(t.Context())
	if err != nil || s1.Slot != 1 {
		t.Fatalf("unexpected s1: %+v err=%v", s1, err)
	}
	// Advance source slot WITHOUT calling NotifyHint -> must NOT return stale 304,
	// and must return deltaType using previous cached baseline!
	slot.Store(2)
	s2, err := remote(t.Context())
	if err != nil || s2.Slot != 2 || s2.Rows[0][2] != "v2" {
		t.Fatalf("expected delta-updated s2 without NotifyHint, got %+v err=%v", s2, err)
	}
	mu.Lock()
	gotCT := append([]string(nil), contentTypes...)
	mu.Unlock()
	if len(gotCT) != 2 || gotCT[1] != "200:"+deltaType {
		t.Fatalf("expected second response to be delta, got %v", gotCT)
	}
}

func TestApplyFeedTypedPKCollisionPrevention(t *testing.T) {
	scope := Scope{SourceID: "src-1", Table: "grants", Partition: "A"}
	base := Snapshot{
		SourceID:  "src-1",
		Partition: "A",
		Table:     "grants",
		Slot:      1,
		Columns:   []string{"id", "partition_id", "role"},
		Rows: [][]any{
			{int64(1), "A", "int-role"},
			{"1", "A", "str-role"},
		},
	}
	raw, err := encodeFeed(scope, base.Columns, []int{0}, 1, 2, []feedBatch{{
		slot: 2,
		ops: []ChangeOp{
			{Kind: OpUpsert, Row: []any{"1", "A", "str-updated"}},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	next, err := applyFeed(base, raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(next.Rows) != 2 {
		t.Fatalf("expected 2 distinct typed PK rows, got %v", next.Rows)
	}
	if next.Rows[0][0] != int64(1) || next.Rows[0][2] != "int-role" || next.Rows[1][0] != "1" || next.Rows[1][2] != "str-updated" {
		t.Fatalf("typed PK collision occurred: %v", next.Rows)
	}
}

func TestFeedReviewRegressions(t *testing.T) {
	t.Run("TrustHintsFalseDoesNotSkipUnnotifiedSlot", func(t *testing.T) {
		store := NewFeedStore(FeedConfig{MaxBufferedOps: 10}) // TrustHints defaults to false
		scope := Scope{SourceID: "src-1", Table: "grants", Partition: "A"}
		var cur atomic.Pointer[Snapshot]
		s10 := feedSnapshot("A", 10, []any{"u1", "A", "r10"})
		cur.Store(&s10)

		srv := httptest.NewServer(FeedHandler(func(r *http.Request) (ResolvedSource, error) {
			return ResolvedSource{
				Scope: scope,
				Key:   "tok",
				Source: func(context.Context) (Snapshot, error) {
					return *cur.Load(), nil
				},
			}, nil
		}, store))
		defer srv.Close()

		remote, err := RemoteFeedSource(srv.URL+"/partition", "tok", 0)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := remote(t.Context()); err != nil || got.Slot != 10 {
			t.Fatalf("unexpected initial: %+v err=%v", got, err)
		}
		// Unnotified write at slot 11 + notified write at slot 12: must include u2 from slot 11!
		s12 := feedSnapshot("A", 12, []any{"u1", "A", "r10"}, []any{"u2", "A", "r11"}, []any{"u3", "A", "r12"})
		cur.Store(&s12)
		store.RecordChanges(scope, 12, []ChangeOp{{Kind: OpUpsert, Row: []any{"u3", "A", "r12"}}})
		got, err := remote(t.Context())
		if err != nil || got.Slot != 12 || len(got.Rows) != 3 {
			t.Fatalf("expected full state with unnotified slot 11 row, got %+v err=%v", got, err)
		}
	})

	t.Run("OutOfOrderNotificationAndBlobDeepCopy", func(t *testing.T) {
		store := NewFeedStore(FeedConfig{MaxBufferedOps: 10, TrustHints: true})
		scope := Scope{SourceID: "src-1", Table: "grants", Partition: "A"}
		var cur atomic.Pointer[Snapshot]
		s10 := feedSnapshot("A", 10, []any{"u1", "A", []byte("orig")})
		cur.Store(&s10)
		if _, _, err := store.loadSnapshot(t.Context(), scope, func(context.Context) (Snapshot, error) {
			return *cur.Load(), nil
		}); err != nil {
			t.Fatal(err)
		}

		buf := []byte("aaaa")
		store.RecordChanges(scope, 11, []ChangeOp{{Kind: OpUpsert, Row: []any{"u1", "A", buf}}})
		buf[0] = 'Z' // mutate caller buffer after RecordChanges
		raw, _, _, ok := store.tryFeed(scope, 10)
		if !ok {
			t.Fatal("expected feed to be available")
		}
		applied, err := applyFeed(s10, raw)
		if err != nil || string(applied.Rows[0][2].([]byte)) != "aaaa" {
			t.Fatalf("expected deep-copied blob 'aaaa', got %q err=%v", applied.Rows[0][2], err)
		}

		// Out-of-order notification (slot 12 then slot 11) must invalidate buffered feed.
		store.RecordChanges(scope, 12, []ChangeOp{{Kind: OpUpsert, Row: []any{"u2", "A", []byte("v12")}}})
		store.RecordChanges(scope, 11, []ChangeOp{{Kind: OpUpsert, Row: []any{"u3", "A", []byte("v11")}}})
		if _, _, _, ok := store.tryFeed(scope, 10); ok {
			t.Fatal("expected out-of-order notification to invalidate buffered feed")
		}
	})

	t.Run("SameSlotExpiryNotTreatedAs304", func(t *testing.T) {
		store := NewFeedStore(FeedConfig{})
		scope := Scope{SourceID: "src-1", Table: "grants", Partition: "A"}
		var cur atomic.Pointer[Snapshot]
		s1 := feedSnapshot("A", 10, []any{"u1", "A", "alive"}, []any{"u2", "A", "expiring"})
		cur.Store(&s1)

		srv := httptest.NewServer(FeedHandler(func(r *http.Request) (ResolvedSource, error) {
			return ResolvedSource{
				Scope: scope,
				Key:   "tok",
				Source: func(context.Context) (Snapshot, error) {
					return *cur.Load(), nil
				},
			}, nil
		}, store))
		defer srv.Close()

		remote, err := RemoteFeedSource(srv.URL+"/partition", "tok", 0)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := remote(t.Context()); err != nil || len(got.Rows) != 2 {
			t.Fatalf("unexpected initial: %+v err=%v", got, err)
		}
		// Same slot 10, but expired row removed -> must NOT return 304.
		s2 := feedSnapshot("A", 10, []any{"u1", "A", "alive"})
		cur.Store(&s2)
		got2, err := remote(t.Context())
		if err != nil || len(got2.Rows) != 1 {
			t.Fatalf("expected updated snapshot with 1 row at same slot 10, got %+v err=%v", got2, err)
		}
	})

	t.Run("WaiterRetainedDuringMaxPartitionsEviction", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := NewFeedStore(FeedConfig{MaxPartitions: 1, MaxWait: 2 * time.Second})
			scopeA := Scope{SourceID: "src-1", Table: "grants", Partition: "A"}
			scopeB := Scope{SourceID: "src-1", Table: "grants", Partition: "B"}
			store.NotifyHint(scopeA, 10)

			psA := store.state(scopeA)
			done := make(chan time.Duration, 1)
			start := time.Now()
			go func() {
				store.waitForSlot(t.Context(), psA, 10, time.Second)
				done <- time.Since(start)
			}()
			synctest.Wait()
			// Accessing B while A has an active waiter should not strand A's waiter.
			_ = store.state(scopeB)
			store.NotifyHint(scopeA, 11)
			synctest.Wait()
			elapsed := <-done
			if elapsed >= time.Second {
				t.Fatalf("waiter was stranded during eviction (elapsed=%v)", elapsed)
			}
		})
	})

	t.Run("ServiceUnavailableSetsConnectionClose", func(t *testing.T) {
		cases := []struct {
			name    string
			handler http.Handler
		}{
			{
				name:    "FeedHandlerNilResolver",
				handler: FeedHandler(nil, nil),
			},
			{
				name: "FeedHandlerHTTPError503",
				handler: FeedHandler(func(*http.Request) (ResolvedSource, error) {
					return ResolvedSource{}, &HTTPError{Code: http.StatusServiceUnavailable}
				}, nil),
			},
			{
				name: "FeedHandlerIncompleteResolved",
				handler: FeedHandler(func(*http.Request) (ResolvedSource, error) {
					return ResolvedSource{}, nil
				}, nil),
			},
			{
				name: "FeedHandlerSourceError",
				handler: FeedHandler(func(*http.Request) (ResolvedSource, error) {
					return ResolvedSource{
						Scope: Scope{SourceID: "src-1", Table: "grants", Partition: "A"},
						Key:   "tok",
						Source: func(context.Context) (Snapshot, error) {
							return Snapshot{}, errors.New("frozen predecessor")
						},
					}, nil
				}, nil),
			},
			{
				name:    "TransportHandlerNilSource",
				handler: SnapshotHandler("tok", nil),
			},
			{
				name: "TransportHandlerSourceError",
				handler: SnapshotHandler("tok", func(context.Context) (Snapshot, error) {
					return Snapshot{}, errors.New("frozen predecessor")
				}),
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, "/partition", nil)
				req.Header.Set("Authorization", "Bearer tok")
				rec := httptest.NewRecorder()
				tc.handler.ServeHTTP(rec, req)
				if rec.Code != http.StatusServiceUnavailable {
					t.Fatalf("expected 503, got %d", rec.Code)
				}
				if got := rec.Header().Get("Connection"); got != "close" {
					t.Fatalf("expected Connection: close on 503, got %q", got)
				}
			})
		}

		// End-to-end: after a 503 from a retired predecessor, the next request
		// must dial a fresh TCP connection rather than reusing the pinned socket.
		var mu sync.Mutex
		var remoteAddrs []string
		var unavailable atomic.Bool
		unavailable.Store(true)
		scope := Scope{SourceID: "src-1", Table: "grants", Partition: "A"}
		snap := feedSnapshot("A", 1, []any{"u1", "A", "ok"})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			remoteAddrs = append(remoteAddrs, r.RemoteAddr)
			mu.Unlock()
			FeedHandler(func(*http.Request) (ResolvedSource, error) {
				if unavailable.Load() {
					return ResolvedSource{}, &HTTPError{Code: http.StatusServiceUnavailable}
				}
				return ResolvedSource{
					Scope:  scope,
					Key:    "tok",
					Source: func(context.Context) (Snapshot, error) { return snap, nil },
				}, nil
			}, nil).ServeHTTP(w, r)
		}))
		defer srv.Close()

		remote, err := RemoteFeedSource(srv.URL+"/partition", "tok", 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := remote(t.Context()); err == nil {
			t.Fatal("expected 503 error on first call")
		}
		unavailable.Store(false)
		got, err := remote(t.Context())
		if err != nil || got.Slot != 1 {
			t.Fatalf("expected second call to succeed after 503, got %+v err=%v", got, err)
		}
		mu.Lock()
		addrs := append([]string(nil), remoteAddrs...)
		mu.Unlock()
		if len(addrs) != 2 || addrs[0] == addrs[1] {
			t.Fatalf("expected fresh TCP connection after 503, got remoteAddrs=%v", addrs)
		}
	})
}
