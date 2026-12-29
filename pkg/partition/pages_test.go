package partition

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/mrchypark/rhiza/pkg/network"
)

func TestPagesReadCancellation(t *testing.T) {
	base, err := pack(feedSnapshot("a", 1, []any{"1", "a", "red"}))
	if err != nil {
		t.Fatal(err)
	}
	l, _, _ := pageLimits(t.Context())
	rec := httptest.NewRecorder()
	writePages(rec, "key", "nonce", "", nil, base, l)
	for _, at := range []int{1, 70, rec.Body.Len()} {
		for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
			resp := &http.Response{Header: rec.Header(), Body: io.NopCloser(io.MultiReader(
				bytes.NewReader(rec.Body.Bytes()[:at]), iotest.ErrReader(cause)))}
			_, next, err := readPages(resp, "key", "nonce", "", nil, l)
			if !errors.Is(err, cause) || next != nil {
				t.Errorf("at %d: want %v, got %v", at, cause, err)
			}
		}
	}
}

func TestRemoteFeedCanceledWaiter(t *testing.T) {
	entered := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		<-r.Context().Done()
	}))
	defer srv.Close()
	remote, err := RemoteFeedSource(srv.URL, "key", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { _, err := remote(ctx); done <- err }()
	defer func() { cancel(); <-done }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("first request never reached server")
	}
	waitCtx, stop := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer stop()
	waiter := make(chan error, 1)
	go func() { _, err := remote(waitCtx); waiter <- err }()
	select {
	case err := <-waiter:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("deadline blocked behind active request")
	}
}

func TestPagesLargeAndDelta(t *testing.T) {
	for _, flow := range []string{"snapshot", "feed"} {
		t.Run(flow, func(t *testing.T) {
			l := Limits{MaxBytes: 20 << 20, MaxRows: 18, PageBytes: 2 << 20, PageRows: 2}
			blob := bytes.Repeat([]byte{42}, 1<<20)
			var calls atomic.Uint64
			source := func(context.Context) (Snapshot, error) {
				slot := calls.Add(1)
				s := feedSnapshot("a", slot)
				for i := range 17 {
					s.Rows = append(s.Rows, []any{int64(i), "a", blob})
				}
				s.Rows = append(s.Rows, []any{int64(17), "a", int64(slot)})
				return s, nil
			}
			var h http.Handler = SnapshotHandler("key", source)
			if flow == "feed" {
				h = FeedHandler(func(*http.Request) (ResolvedSource, error) {
					return ResolvedSource{Scope: Scope{SourceID: "src-1", Partition: "a", Table: "grants"}, Key: "key", Source: source}, nil
				}, nil)
			}
			var deltaAttempts atomic.Uint32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, r.WithContext(WithLimits(r.Context(), l)))
				for k, v := range rec.Header() {
					w.Header()[k] = v
				}
				body := rec.Body.Bytes()
				if len(body) > 0 && body[0]&pageDelta != 0 {
					deltaAttempts.Or(1 << calls.Load())
				}
				if calls.Load() == 3 && len(body) > 0 {
					body = body[:len(body)/2]
				}
				w.WriteHeader(rec.Code)
				w.Write(body)
			}))
			defer srv.Close()
			remote, err := RemoteSource(srv.URL+"/partition", "key")
			if flow == "feed" {
				remote, err = RemoteFeedSource(srv.URL+"/partition", "key", 0)
			}
			if err != nil {
				t.Fatal(err)
			}
			learner, err := NewLearner("a", "grants", remote)
			if err != nil {
				t.Fatal(err)
			}
			defer learner.Close()
			for attempt, want := range []uint64{1, 2, 2, 4, 5} {
				err := learner.Sync(WithLimits(t.Context(), l))
				if (err != nil) != (attempt == 2) || calls.Load() != uint64(attempt+1) {
					t.Fatalf("sync %d: calls=%d err=%v", attempt+1, calls.Load(), err)
				}
				got, err := learner.Query(t.Context(), network.QueryRequest{SQL: "SELECT count(*), sum(CASE WHEN id = 17 THEN role ELSE 0 END), sum(CASE WHEN id < 17 THEN length(role) ELSE 0 END) FROM grants", Consistency: "local"})
				if err != nil || got.AppliedSlot != want || len(got.Rows) != 1 || !slices.Equal(got.Rows[0], []any{int64(18), int64(want), int64(17 << 20)}) {
					t.Fatalf("view after sync %d: slot=%d rows=%v err=%v", attempt+1, got.AppliedSlot, got.Rows, err)
				}
			}
			if got := deltaAttempts.Load(); got != 1<<2|1<<3|1<<5 {
				t.Fatalf("delta attempts %b; want deltas on 2, 3 and 5, full fallback on 4", got)
			}
		})
	}
}

func TestFeedPrivateBaseline(t *testing.T) {
	for _, paged := range []bool{false, true} {
		want := feedSnapshot("a", 1, []any{"1", "a", []byte("red")})
		handler := FeedHandler(func(*http.Request) (ResolvedSource, error) {
			return ResolvedSource{Scope: Scope{SourceID: "src-1", Partition: "a", Table: "grants"}, Key: "key",
				Source: func(context.Context) (Snapshot, error) { return want, nil }}, nil
		}, nil)
		ctx := t.Context()
		if paged {
			ctx = WithLimits(ctx, Limits{})
		}
		var unchanged atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, r.WithContext(ctx))
			if rec.Code == http.StatusNotModified {
				unchanged.Add(1)
			}
			for k, v := range rec.Header() {
				w.Header()[k] = v
			}
			w.WriteHeader(rec.Code)
			w.Write(rec.Body.Bytes())
		}))
		defer srv.Close()
		remote, err := RemoteFeedSource(srv.URL+"/partition", "key", 0)
		if err != nil {
			t.Fatal(err)
		}
		for i := range 3 {
			got, err := remote(ctx)
			if err != nil || !reflect.DeepEqual(got, want) || int(unchanged.Load()) != i {
				t.Fatalf("paged=%t call=%d got=%v err=%v 304s=%d", paged, i, got, err, unchanged.Load())
			}
			got.Columns[0] = "changed"
			got.Rows[0][0] = "changed"
			got.Rows[0][2].([]byte)[0] = 'x'
		}
	}
}

func TestFeedRejects304AfterBudgetReduction(t *testing.T) {
	want := feedSnapshot("a", 1, []any{"1", "a", "red"}, []any{"2", "a", "blue"})
	base, err := pack(want)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		nonce := r.Header.Get("X-Rhiza-Nonce")
		if calls.Add(1) == 1 {
			writePages(w, "key", nonce, "", nil, base, Limits{MaxRows: 2, MaxBytes: 1024, PageRows: 2, PageBytes: 1024})
			return
		}
		if r.Header.Get(baseHeader) != "" || r.Header.Get("If-None-Match") != "" || r.URL.Query().Get("since") != "0" {
			t.Error("advertised oversized baseline")
		}
		writeNotModified(w, "key", nonce, want.Slot, base.digest)
	}))
	defer srv.Close()
	remote, err := RemoteFeedSource(srv.URL+"/partition", "key", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := remote(WithLimits(t.Context(), Limits{})); err != nil {
		t.Fatal(err)
	}
	for _, limits := range []Limits{{MaxRows: 1}, {MaxBytes: len(base.body) - 1}} {
		if got, err := remote(WithLimits(t.Context(), limits)); err != errInvalidSnapshot || got.Rows != nil {
			t.Fatalf("limits=%v snapshot=%v err=%v", limits, got, err)
		}
	}
	if calls.Load() != 3 {
		t.Fatalf("requests=%d", calls.Load())
	}
}

func TestPagesBoundHeadersBeforeRead(t *testing.T) {
	var calls atomic.Int32
	source := func(context.Context) (Snapshot, error) {
		calls.Add(1)
		return feedSnapshot("a", 1), nil
	}
	feed := FeedHandler(func(*http.Request) (ResolvedSource, error) {
		return ResolvedSource{Scope: Scope{SourceID: "src-1", Partition: "a", Table: "grants"}, Key: "key", Source: source}, nil
	}, nil)
	for _, handler := range []http.Handler{feed, SnapshotHandler("key", source)} {
		for _, field := range []string{"X-Rhiza-Nonce", baseHeader} {
			r := httptest.NewRequestWithContext(WithLimits(t.Context(), Limits{}), "GET", "/partition", nil)
			r.Header.Set("Authorization", "Bearer key")
			r.Header.Set("X-Rhiza-Nonce", "nonce")
			r.Header.Set(field, strings.Repeat("a", 512<<10))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, r)
			if rec.Code != http.StatusBadRequest || calls.Load() != 0 {
				t.Fatalf("%s: status=%d calls=%d", field, rec.Code, calls.Load())
			}
		}
	}
}

func TestPagesRejectPartialAndOutOfBudget(t *testing.T) {
	s := feedSnapshot("a", 1, []any{"1", "a", "red"}, []any{"2", "a", "blue"}, []any{"3", "a", "black"})
	b, err := pack(s)
	if err != nil {
		t.Fatal(err)
	}
	l := Limits{MaxRows: 3, PageRows: 1, MaxBytes: len(b.body), PageBytes: len(b.body)}
	rec := httptest.NewRecorder()
	writePages(rec, "key", "nonce", "", nil, b, l)
	original := rec.Body.Bytes()
	second := 69 + int(binary.BigEndian.Uint32(original[1:]))
	changed := bytes.Clone(original)
	changed[second+69] ^= 1
	swapped := slices.Concat(original[second:], original[:second])
	read := func(data []byte, limits Limits) error {
		r := httptest.NewRecorder()
		r.Header().Set("Content-Type", pagesType)
		r.Header().Set("X-Rhiza-Nonce", "nonce")
		r.Header().Set(digestHeader, b.digest)
		r.Write(data)
		_, _, err := readPages(r.Result(), "key", "nonce", "", nil, limits)
		return err
	}
	if err := read(original, l); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{original[:second], original[:len(original)-1], changed, swapped, slices.Concat(original, []byte{1})} {
		if read(bad, l) == nil {
			t.Fatal("accepted invalid frames")
		}
	}
	for _, field := range []string{"rows", "bytes", "page bytes", "page rows"} {
		strict := l
		switch field {
		case "rows":
			strict.MaxRows--
		case "bytes":
			strict.MaxBytes--
		case "page bytes":
			strict.PageBytes = 8
		case "page rows":
			loose := l
			loose.PageRows = 3
			looseRec := httptest.NewRecorder()
			writePages(looseRec, "key", "nonce", "", nil, b, loose)
			if read(looseRec.Body.Bytes(), strict) == nil {
				t.Fatal("accepted oversized row page")
			}
			continue
		}
		if read(original, strict) == nil {
			t.Fatalf("ignored %s", field)
		}
	}
}
