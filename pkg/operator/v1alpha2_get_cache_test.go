package operator

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
)

func TestV1Alpha2GetCacheScopeAndDetachedResults(t *testing.T) {
	var calls atomic.Int32
	kube, _, closeServer := testKubernetes(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"version":%d}`, calls.Add(1))
	}))
	defer closeServer()
	cache := newV1Alpha2GetCache(kube)
	var first map[string]int
	if err := cache.get(t.Context(), "/object", &first); err != nil {
		t.Fatal(err)
	}
	first["version"] = 99
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	var hit map[string]int
	if err := cache.get(canceled, "/object", &hit); err != nil || hit["version"] != 1 {
		t.Fatalf("cached result=%v error=%v", hit, err)
	}
	var otherPath, freshScope map[string]int
	if err := cache.get(t.Context(), "/other", &otherPath); err != nil {
		t.Fatal(err)
	}
	if err := newV1Alpha2GetCache(kube).get(t.Context(), "/object", &freshScope); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 3 || otherPath["version"] != 2 || freshScope["version"] != 3 {
		t.Fatalf("calls=%d other=%v fresh=%v", calls.Load(), otherPath, freshScope)
	}
}

func TestV1Alpha2GetCacheRetainsSuccessfulFetchAfterDecodeError(t *testing.T) {
	var calls atomic.Int32
	kube, _, closeServer := testKubernetes(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		fmt.Fprint(w, `{"version":1}`)
	}))
	defer closeServer()
	cache := newV1Alpha2GetCache(kube)
	var wrong map[string]string
	if err := cache.get(t.Context(), "/object", &wrong); err == nil {
		t.Fatal("numeric value decoded as string")
	}
	var right map[string]int
	if err := cache.get(t.Context(), "/object", &right); err != nil || right["version"] != 1 || calls.Load() != 1 {
		t.Fatalf("result=%v calls=%d error=%v", right, calls.Load(), err)
	}
}

func TestV1Alpha2GetCacheDoesNotCacheFetchFailure(t *testing.T) {
	var calls atomic.Int32
	kube, _, closeServer := testKubernetes(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, `{"version":2}`)
	}))
	defer closeServer()
	cache := newV1Alpha2GetCache(kube)
	var result map[string]int
	var apiErr *APIError
	if err := cache.get(t.Context(), "/object", &result); !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("fetch error=%v", err)
	}
	if err := cache.get(t.Context(), "/object", &result); err != nil || result["version"] != 2 || calls.Load() != 2 {
		t.Fatalf("result=%v calls=%d error=%v", result, calls.Load(), err)
	}
}
