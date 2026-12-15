package partition

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func TestPartitionWire(t *testing.T) {
	s := sample(1234)
	s.Columns = append(s.Columns, "num", "int", "n", "empty")
	s.Rows[0] = append(s.Rows[0], 2.5, int64(-7), nil, []byte{})
	b, err := encode(s)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decode(b)
	if err != nil || !reflect.DeepEqual(got, s) {
		t.Fatal(got, err)
	}
	for i := range b {
		if _, err := decode(b[:i]); err == nil {
			t.Fatal("truncated", i)
		}
	}
	if _, err := decode(append(b, 1)); err == nil {
		t.Fatal("extra bytes")
	}
}

func TestSnapshotHTTP(t *testing.T) {
	var slot uint64
	source := func(context.Context) (Snapshot, error) { slot++; return sample(slot), nil }
	h := SnapshotHandler("secret", source)
	for _, tc := range []struct{ method, path, auth string }{
		{"GET", "/partition", "Bearer other"}, {"GET", "/partition?partition=b", "Bearer secret"},
		{"POST", "/partition", "Bearer secret"}, {"GET", "/other", "Bearer secret"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Header.Set("Authorization", tc.auth)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code < 400 || slot != 0 {
			t.Fatal(tc.path, rec.Code)
		}
	}
	test := httptest.NewServer(h)
	defer test.Close()
	remote, err := RemoteSource(test.URL+"/partition", "secret")
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2; i++ {
		got, err := remote(t.Context())
		if err != nil || !reflect.DeepEqual(got, sample(uint64(i))) {
			t.Fatal(got, err)
		}
	}
}

func TestInvalidResponses(t *testing.T) {
	fail := SnapshotHandler("secret", func(context.Context) (Snapshot, error) { return Snapshot{}, errors.New("private") })
	for _, h := range []http.Handler{
		fail, http.RedirectHandler("/target", http.StatusTemporaryRedirect),
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/partition" {
				t.Error("redirected")
			}
			w.Header().Set("Content-Type", snapshotType)
			w.Header().Set("X-Rhiza-Nonce", "old")
			data, _ := encode(sample(1))
			w.Write(data)
		}),
	} {
		srv := httptest.NewServer(h)
		remote, err := RemoteSource(srv.URL+"/partition", "secret")
		if err != nil {
			t.Fatal(err)
		}
		_, err = remote(t.Context())
		srv.Close()
		if err == nil || strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), "secret") {
			t.Fatal(err)
		}
	}
}
