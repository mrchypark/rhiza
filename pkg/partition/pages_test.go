package partition

import (
	"bytes"
	"context"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/mrchypark/rhiza/pkg/network"
)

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
			var deltas atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, r.WithContext(WithLimits(r.Context(), l)))
				for k, v := range rec.Header() {
					w.Header()[k] = v
				}
				body := rec.Body.Bytes()
				if len(body) > 0 && body[0]&pageDelta != 0 {
					deltas.Add(1)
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
			for attempt, want := range []uint64{1, 2, 2, 4} {
				err := learner.Sync(WithLimits(t.Context(), l))
				if (err != nil) != (attempt == 2) || calls.Load() != uint64(attempt+1) {
					t.Fatalf("sync %d: calls=%d err=%v", attempt+1, calls.Load(), err)
				}
				got, err := learner.Query(t.Context(), network.QueryRequest{SQL: "SELECT count(*), sum(CASE WHEN id = 17 THEN role ELSE 0 END), sum(CASE WHEN id < 17 THEN length(role) ELSE 0 END) FROM grants", Consistency: "local"})
				if err != nil || got.AppliedSlot != want || len(got.Rows) != 1 || !slices.Equal(got.Rows[0], []any{int64(18), int64(want), int64(17 << 20)}) {
					t.Fatalf("view after sync %d: slot=%d rows=%v err=%v", attempt+1, got.AppliedSlot, got.Rows, err)
				}
			}
			if deltas.Load() != 2 {
				t.Fatalf("deltas %d", deltas.Load())
			}
		})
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
