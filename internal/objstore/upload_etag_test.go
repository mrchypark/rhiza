package objstore

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/thanos-io/objstore"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestWithUploadETag(t *testing.T) {
	t.Run("single strong quoted ETag", func(t *testing.T) {
		m := &bucketMetrics{s3UploadETag: true}
		rt := m.transport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Etag": []string{`"abc123"`}}, Body: http.NoBody}, nil
		}))
		ctx, get := WithUploadETag(context.Background())
		req, _ := http.NewRequestWithContext(ctx, http.MethodPut, "https://example.com/archive/head.bin", nil)
		if _, err := rt.RoundTrip(req); err != nil {
			t.Fatal(err)
		}
		v := get()
		if v == nil || v.Type != objstore.ETag || v.Value != "abc123" {
			t.Fatalf("got %+v, want ETag abc123", v)
		}
	})

	t.Run("non-s3 metrics disabled returns nil", func(t *testing.T) {
		m := &bucketMetrics{s3UploadETag: false}
		rt := m.transport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Etag": []string{`"abc123"`}}, Body: http.NoBody}, nil
		}))
		ctx, get := WithUploadETag(context.Background())
		req, _ := http.NewRequestWithContext(ctx, http.MethodPut, "https://example.com/archive/head.bin", nil)
		if _, err := rt.RoundTrip(req); err != nil {
			t.Fatal(err)
		}
		if v := get(); v != nil {
			t.Fatalf("expected nil when s3UploadETag is false, got %+v", v)
		}
	})

	t.Run("weak ETag rejected", func(t *testing.T) {
		m := &bucketMetrics{s3UploadETag: true}
		rt := m.transport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Etag": []string{`W/"abc123"`}}, Body: http.NoBody}, nil
		}))
		ctx, get := WithUploadETag(context.Background())
		req, _ := http.NewRequestWithContext(ctx, http.MethodPut, "https://example.com/archive/head.bin", nil)
		if _, err := rt.RoundTrip(req); err != nil {
			t.Fatal(err)
		}
		if v := get(); v != nil {
			t.Fatalf("expected nil for weak ETag, got %+v", v)
		}
	})

	t.Run("multipart upload rejected", func(t *testing.T) {
		m := &bucketMetrics{s3UploadETag: true}
		rt := m.transport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Etag": []string{`"abc123"`}}, Body: http.NoBody}, nil
		}))
		ctx, get := WithUploadETag(context.Background())
		req, _ := http.NewRequestWithContext(ctx, http.MethodPut, "https://example.com/archive/head.bin?uploadId=1&partNumber=1", nil)
		if _, err := rt.RoundTrip(req); err != nil {
			t.Fatal(err)
		}
		if v := get(); v != nil {
			t.Fatalf("expected nil for multipart upload, got %+v", v)
		}
	})

	t.Run("retried or failed PUT rejected", func(t *testing.T) {
		m := &bucketMetrics{s3UploadETag: true}
		attempt := 0
		rt := m.transport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			attempt++
			if attempt == 1 {
				return nil, errors.New("boom")
			}
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Etag": []string{`"abc123"`}}, Body: http.NoBody}, nil
		}))
		ctx, get := WithUploadETag(context.Background())
		req, _ := http.NewRequestWithContext(ctx, http.MethodPut, "https://example.com/archive/head.bin", nil)
		_, _ = rt.RoundTrip(req)
		_, _ = rt.RoundTrip(req)
		if v := get(); v != nil {
			t.Fatalf("expected nil after retried PUT, got %+v", v)
		}
	})
}
