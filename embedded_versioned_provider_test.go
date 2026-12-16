package rhiza_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	localobj "github.com/mrchypark/rhiza/internal/objstore"
	thanosobj "github.com/thanos-io/objstore"
)

func TestEmbeddedObjectStorageVersionedGET(t *testing.T) {
	cfg := embeddedStoreConfig(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	const name = "fixture/archive/head.bin"
	testVersionedGET(t, cfg, ctx, name, false)
	if cfg.ObjStoreProvider == "azure" {
		testVersionedGET(t, cfg, ctx, "fixture/quoted/archive/head.bin", true)
	}
}

func testVersionedGET(t *testing.T, cfg rhiza.Config, ctx context.Context, name string, quoteETag bool) {
	t.Helper()
	var heads, gets, matches atomic.Int64
	var expectedMatch atomic.Value
	azure := cfg.ObjStoreProvider == "azure"
	if azure {
		// Count actual SDK requests, not logical MeteredBucket calls. The
		// original fixture still owns container creation and cleanup.
		target, err := url.Parse(embeddedEndpoint(t))
		if err != nil {
			t.Fatal(err)
		}
		proxy := httputil.NewSingleHostReverseProxy(target)
		if quoteETag {
			// Floci emits bare ETags. Exercise the quoted response separately,
			// without rewriting the SDK's outbound If-Match.
			proxy.ModifyResponse = func(resp *http.Response) error {
				if tag := resp.Header.Get("ETag"); tag != "" && !strings.HasPrefix(tag, "\"") {
					resp.Header.Set("ETag", "\""+tag+"\"")
				}
				return nil
			}
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/"+name) {
				switch r.Method {
				case http.MethodHead:
					heads.Add(1)
				case http.MethodGet:
					gets.Add(1)
				case http.MethodPut:
					if tag, ok := expectedMatch.Load().(string); ok && r.Header.Get("If-Match") == tag {
						matches.Add(1)
					}
				}
			}
			proxy.ServeHTTP(w, r)
		}))
		t.Cleanup(server.Close)
		cfg.ObjStoreAzureConnectionString = strings.Replace(cfg.ObjStoreAzureConnectionString, target.String(), server.URL, 1)
	}
	b, err := localobj.NewBucketForNamespace(ctx, embeddedBucketConfig(cfg), "fixture")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := b.Upload(ctx, name, strings.NewReader("first"), thanosobj.WithIfNotExists()); err != nil {
		t.Fatal(err)
	}
	read := func(r io.ReadCloser, want string) {
		t.Helper()
		body, err := io.ReadAll(r)
		if err := errors.Join(err, r.Close()); err != nil || string(body) != want {
			t.Fatalf("read body match=%t err=%v", string(body) == want, err)
		}
	}
	if cfg.ObjStoreProvider == "filesystem" {
		r, version, err := localobj.OpenVersioned(ctx, b, name)
		if r != nil {
			_ = r.Close()
		}
		if r != nil || version != nil || err != nil {
			t.Fatalf("filesystem must request ordinary fallback: %v", err)
		}
		return
	}
	attrs := func() thanosobj.ObjectVersion {
		t.Helper()
		a, err := b.Attributes(ctx, name)
		if err != nil || a.Version == nil || a.Version.Value == "" {
			t.Fatalf("missing provider version: %v", err)
		}
		return *a.Version
	}
	get := func(want string) {
		t.Helper()
		r, err := b.Get(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		read(r, want)
	}
	heads.Store(0)
	gets.Store(0)
	before := attrs()
	get("first")
	if attrs() != before {
		t.Fatal("baseline object changed")
	}
	baseHEAD, baseGET := heads.Swap(0), gets.Swap(0)
	r, version, err := localobj.OpenVersioned(ctx, b, name)
	if r != nil {
		read(r, "first")
	}
	if err != nil || r == nil || version == nil || *version != before {
		t.Fatalf("GET must return body and exact provider version, fallback=%t err=%v", r == nil && err == nil, err)
	}
	if azure {
		quoted := len(version.Value) >= 3 && version.Value[0] == '"' && version.Value[len(version.Value)-1] == '"'
		if version.Type != thanosobj.ETag || quoted != quoteETag {
			t.Fatalf("unexpected Azure ETag form for quoteFixture=%t", quoteETag)
		}
		// Recheck the live HEAD after reading the version-bound body.
		if attrs() != *version {
			t.Fatal("final HEAD disagrees with GET version")
		}
		t.Logf("Azure quoteFixture=%t stable read HEAD=%d GET=%d; versioned read including final HEAD=%d GET=%d", quoteETag, baseHEAD, baseGET, heads.Load(), gets.Load())
		if baseHEAD != 2 || baseGET != 1 || heads.Load() != 1 || gets.Load() != 1 {
			t.Fatal("unexpected Azure HTTP request counts")
		}
		expectedMatch.Store(version.Value)
	}
	if err := b.Upload(ctx, name, strings.NewReader("second"), thanosobj.WithIfMatch(version)); err != nil {
		t.Fatalf("matching version CAS: %v", err)
	}
	if attrs() == before {
		t.Fatal("CAS did not change the provider version")
	}
	if err := b.Upload(ctx, name, strings.NewReader("stale"), thanosobj.WithIfMatch(version)); err == nil || !b.IsConditionNotMetErr(err) {
		t.Fatalf("stale version CAS: %v", err)
	}
	if azure && matches.Load() != 2 {
		t.Fatalf("expected two exact If-Match PUTs, got %d", matches.Load())
	}
	get("second")
}
