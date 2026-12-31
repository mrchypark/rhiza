package partitionclient

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func startFeedTLS(t *testing.T, h http.Handler) (*httptest.Server, ed25519.PublicKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := FeedServerTLS(priv)
	if err != nil {
		t.Fatal(err)
	}
	clear(priv)
	srv := httptest.NewUnstartedServer(h)
	srv.TLS = cfg
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, pub
}

func TestPinnedFeedSnapshotNotModifiedAndChange(t *testing.T) {
	store := NewFeedStore(FeedConfig{TrustHints: true})
	scope := Scope{SourceID: "src", Partition: "A", Table: "items"}
	h := FeedHandler(func(r *http.Request) (ResolvedSource, error) {
		if r.TLS == nil || r.TLS.Version != tls.VersionTLS13 || r.Header.Get("Authorization") != "Bearer tok" || r.URL.Query().Get("partition") != "A" {
			return ResolvedSource{}, errors.New("denied")
		}
		return ResolvedSource{Scope: scope, Key: "tok", Source: func(context.Context) (Snapshot, error) {
			return Snapshot{SourceID: "src", Partition: "A", Table: "items", Slot: 1,
				Columns: []string{"id", "partition_id", "v"}, Rows: [][]any{{"id", "A", "old"}}}, nil
		}}, nil
	}, store)
	results := make(chan int, 4)
	srv, pin := startFeedTLS(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		results <- rec.Code
		if r.URL.Query().Get("since") == "1" && (r.Header.Get("If-None-Match") == "" || r.URL.Query().Get("wait") != "10") {
			t.Error("missing long-poll or cache headers")
		}
		if rec.Code == 200 && r.URL.Query().Get("since") == "1" && rec.Header().Get("Content-Type") != feedType {
			t.Error("expected incremental feed")
		}
		for k, v := range rec.Header() {
			w.Header()[k] = v
		}
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
	}))
	endpoint := srv.URL + "/partition?partition=A"
	denied, err := PinnedRemoteFeedSource(endpoint, "other", 0, pin)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := denied(t.Context()); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("unauthorized: %v", err)
	}
	if <-results != http.StatusForbidden {
		t.Fatal("wrong denial")
	}
	src, err := PinnedRemoteFeedSource(endpoint, "tok", 10*time.Millisecond, pin)
	if err != nil {
		t.Fatal(err)
	}
	clear(pin)
	for _, status := range []int{200, 304} {
		snap, err := src(t.Context())
		if err != nil || snap.Slot != 1 || <-results != status {
			t.Fatalf("expected status %d: %+v %v", status, snap, err)
		}
	}
	store.RecordChanges(scope, 2, []ChangeOp{{Kind: OpUpsert, Row: []any{"id", "A", "new"}}})
	snap, err := src(t.Context())
	if err != nil || snap.Slot != 2 || len(snap.Rows) != 1 || snap.Rows[0][2] != "new" || <-results != 200 {
		t.Fatalf("changed snapshot: %+v %v", snap, err)
	}
}

func TestPinnedFeedRejectsDowngradeAndMismatchedKey(t *testing.T) {
	var downstream, requests atomic.Int32
	plain := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { downstream.Add(1) }))
	defer plain.Close()
	srv, pin := startFeedTLS(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Redirect(w, r, plain.URL, http.StatusFound)
	}))
	if _, err := PinnedRemoteFeedSource(plain.URL, "tok", 0, pin); err == nil {
		t.Fatal("accepted plaintext")
	}
	if _, err := FeedServerTLS(nil); err == nil {
		t.Fatal("accepted empty key")
	}
	for _, bad := range []ed25519.PublicKey{nil, pin[:31], make([]byte, 32)} {
		if _, err := PinnedRemoteFeedSource(srv.URL, "tok", 0, bad); err == nil {
			t.Fatal("invalid pin accepted")
		}
	}
	other, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	src, err := PinnedRemoteFeedSource(srv.URL, "tok", 0, other)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src(t.Context()); err == nil || !strings.Contains(err.Error(), "key mismatch") || requests.Load() != 0 {
		t.Fatalf("wrong pin: %v", err)
	}
	src, err = PinnedRemoteFeedSource(srv.URL, "tok", 0, pin)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src(t.Context()); err == nil || !strings.Contains(err.Error(), "302") || requests.Load() != 1 || downstream.Load() != 0 {
		t.Fatalf("redirect: %v", err)
	}
	old, err := tls.Dial("tcp", srv.Listener.Addr().String(), &tls.Config{MaxVersion: tls.VersionTLS12, InsecureSkipVerify: true})
	if err == nil {
		_ = old.Close()
		t.Fatal("server allowed TLS 1.2")
	}
}
