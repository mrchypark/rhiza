package partition

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
)

func manyRows(slot uint64) Snapshot {
	s := sample(slot)
	s.Rows = nil
	for i := range 100 {
		s.Rows = append(s.Rows, []any{"a", fmt.Sprint(i), bytes.Repeat([]byte{byte(i)}, 1024)})
	}
	return s
}

func TestSparseTransfer(t *testing.T) {
	var calls atomic.Uint64
	source := func(context.Context) (Snapshot, error) {
		s := manyRows(calls.Add(1))
		if s.Slot >= 2 {
			s.Rows[50][2] = []byte("changed")
		}
		if s.Slot >= 3 {
			s.Rows = slices.Delete(s.Rows, 20, 21)
		}
		if s.Slot >= 4 {
			s.Rows = slices.Insert(s.Rows, 30, []any{"a", "new", []byte("new")})
		}
		if s.Slot >= 5 {
			s.SourceID = "gen2"
		}
		return s, nil
	}
	h := SnapshotHandler("secret", source)
	type stat struct {
		kind  string
		bytes int
	}
	stats := make(chan stat, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Load() == 5 {
			h = SnapshotHandler("secret", source)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		stats <- stat{rec.Header().Get("Content-Type"), rec.Body.Len()}
		for k, v := range rec.Header() {
			w.Header()[k] = v
		}
		w.WriteHeader(rec.Code)
		io.Copy(w, rec.Body)
	}))
	defer srv.Close()
	remote, err := RemoteSource(srv.URL+"/partition", "secret")
	if err != nil {
		t.Fatal(err)
	}
	expected := []string{"initial", "update", "delete", "insert", "generation", "restart", "same rows"}
	for i, label := range expected {
		s, err := remote(t.Context())
		if err != nil {
			t.Fatal(label, err)
		}
		actual := <-stats
		if s.Slot != uint64(i+1) || calls.Load() != s.Slot || s.Rows[0][2].([]byte)[0] != 0 {
			t.Fatal(label, "source or baseline contaminated")
		}
		full, err := encode(s)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s: body=%d full=%d", label, actual.bytes, len(full))
		switch label {
		case "initial", "generation", "restart":
			if actual.kind != snapshotType || actual.bytes != len(full) {
				t.Fatal(label, actual)
			}
		default:
			if actual.kind != deltaType || actual.bytes >= len(full)/10 {
				t.Fatal(label, actual)
			}
		}
		if i == 1 && string(s.Rows[50][2].([]byte)) != "changed" {
			t.Fatal("missing update")
		}
		if i == 2 && (len(s.Rows) != 99 || s.Rows[20][1] != "21") {
			t.Fatal("missing deletion")
		}
		if i == 3 && (len(s.Rows) != 100 || s.Rows[30][1] != "new") {
			t.Fatal("missing insertion")
		}
		s.Rows[0][2].([]byte)[0] = 255
	}
}

func TestDeltaOrderedRows(t *testing.T) {
	s := manyRows(1)
	s.Columns = []string{"partition_id", "label", "payload"}
	old, err := pack(s)
	if err != nil {
		t.Fatal(err)
	}
	s.Slot++
	slices.Reverse(s.Rows)
	s.Rows = append(s.Rows, s.Rows[0])
	next, err := pack(s)
	if err != nil {
		t.Fatal(err)
	}
	d := delta(old, next)
	got, err := expand(old, d)
	if err != nil || !bytes.Equal(got, next.body) {
		t.Fatal(err)
	}
	if _, err := expand(next, d); err == nil {
		t.Fatal("wrong base")
	}
	for _, suffix := range [][]byte{{0, 0, 0, 0}, {0, 0, 0, 2, 1}, {128, 0, 0, 4, 255, 255, 255, 255}, binary.BigEndian.AppendUint32(nil, maxSnapshotBytes+1)} {
		if _, err := expand(old, append([]byte(old.digest), suffix...)); err == nil {
			t.Fatal("invalid delta", suffix)
		}
	}
}

func TestRemoteSourceIntegrity(t *testing.T) {
	for _, mode := range []string{"digest", "nonce", "truncated", "wrong base"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Uint64
			h := SnapshotHandler("secret", func(context.Context) (Snapshot, error) { return manyRows(calls.Add(1)), nil })
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, r)
				for k, v := range rec.Header() {
					w.Header()[k] = v
				}
				body := rec.Body.Bytes()
				if calls.Load() == 2 {
					if rec.Header().Get("Content-Type") != deltaType {
						t.Error("expected delta")
						return
					}
					switch mode {
					case "nonce":
						w.Header().Set(macHeader, signature("secret", "stale", r.Header.Get(baseHeader), deltaType, rec.Header().Get(digestHeader), body))
					case "truncated":
						body = body[:len(body)-1]
					case "wrong base":
						body[0] ^= 1
					case "digest":
						w.Header().Set(digestHeader, checksum([]byte("unrelated")))
					}
					if mode != "nonce" {
						w.Header().Set(macHeader, signature("secret", r.Header.Get("X-Rhiza-Nonce"), r.Header.Get(baseHeader), deltaType, w.Header().Get(digestHeader), body))
					}
				}
				w.Write(body)
			}))
			defer srv.Close()
			remote, err := RemoteSource(srv.URL+"/partition", "secret")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := remote(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := remote(t.Context()); err == nil {
				t.Fatal("accepted invalid response")
			}
			if s, err := remote(t.Context()); err != nil || s.Slot != 3 {
				t.Fatal("failed to rebootstrap", err)
			}
		})
	}
}

func TestConcurrentDelta(t *testing.T) {
	var calls atomic.Uint64
	srv := httptest.NewServer(SnapshotHandler("secret", func(context.Context) (Snapshot, error) { return manyRows(calls.Add(1)), nil }))
	defer srv.Close()
	remote, err := RemoteSource(srv.URL+"/partition", "secret")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := remote(t.Context()); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			s, err := remote(t.Context())
			if err != nil || !reflect.DeepEqual(s, manyRows(s.Slot)) {
				t.Error(err)
				return
			}
			s.Rows[0][2].([]byte)[0] = 255
		})
	}
	wg.Wait()
	if calls.Load() != 9 {
		t.Fatal(calls.Load())
	}
}
