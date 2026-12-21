//go:build !no_azure

package objstore

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"

	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/providers/azure"
)

const azureHead = "cluster/archive/head.bin"
const azureBareTag = "abcdef01-2345-6789-abcd-ef0123456789"

func TestValidAzureETag(t *testing.T) {
	for _, tag := range []string{
		"", "*", "W/\"weak\"", "\"one\", \"two\"", "\"a\x00b\"", "\"a\x1fb\"", "\"a\x7fb\"", "\"quoted\"\n",
		strings.ToUpper(azureBareTag), azureBareTag[:35], azureBareTag + "0", azureBareTag + "\n",
		strings.Replace(azureBareTag, "-", "_", 1), "g" + azureBareTag[1:], "W/" + azureBareTag, azureBareTag + "," + azureBareTag,
	} {
		if validAzureETag(tag) {
			t.Errorf("accepted invalid ETag %q", tag)
		}
	}
}

func azureVersionBucket(t *testing.T, rt roundTripperFunc) *MeteredBucket {
	t.Helper()
	return azureVersionBucketWithAuth(t, "AccountKey=dGVzdA==", rt)
}

func azureVersionBucketWithAuth(t *testing.T, auth string, rt roundTripperFunc) *MeteredBucket {
	t.Helper()
	prev := azure.DefaultConfig
	defer func() { azure.DefaultConfig = prev }()
	azure.DefaultConfig.HTTPConfig.Transport = rt
	azure.DefaultConfig.PipelineConfig.MaxTries = 1
	azure.DefaultConfig.PipelineConfig.RetryDelay = 1
	azure.DefaultConfig.PipelineConfig.MaxRetryDelay = 1
	b, err := NewBucketForNamespace(WithReplayObservation(t.Context()), Config{Provider: ProviderAzure, Bucket: "container", AzureStorageAccount: "account", AzureConnectionString: "DefaultEndpointsProtocol=https;AccountName=account;" + auth + ";BlobEndpoint=https://localhost.invalid"}, "cluster")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

func azureVersionResponse(r *http.Request, value string) *http.Response {
	h := make(http.Header)
	h.Set("ETag", strconv.Quote(value))
	h.Set("Content-Length", strconv.Itoa(len(value)))
	h.Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
	return &http.Response{Request: r, Header: h, StatusCode: 200, ContentLength: int64(len(value)), Body: io.NopCloser(strings.NewReader(value))}
}

func TestAzureVersionedBinding(t *testing.T) {
	var n atomic.Int32
	b := azureVersionBucket(t, func(r *http.Request) (*http.Response, error) {
		switch r.Method {
		case http.MethodGet:
			return azureVersionResponse(r, fmt.Sprint(n.Add(1))), nil
		case http.MethodHead:
			return azureVersionResponse(r, "later"), nil
		case http.MethodPut:
			if r.Header.Get("If-Match") != strconv.Quote("1") {
				t.Errorf("If-Match=%q", r.Header.Get("If-Match"))
			}
			res := azureVersionResponse(r, "")
			res.StatusCode = http.StatusPreconditionFailed
			res.Header.Set("x-ms-error-code", "ConditionNotMet")
			return res, nil
		default:
			return nil, fmt.Errorf("unexpected %s", r.Method)
		}
	})
	ctx := t.Context()
	read := func(t *testing.T) *objstore.ObjectVersion {
		t.Helper()
		r, v, err := OpenVersioned(ctx, b, azureHead)
		if err != nil || r == nil || v == nil {
			t.Fatalf("GET version=%v err=%v", v, err)
		}
		data, err := io.ReadAll(r)
		if err = errors.Join(err, r.Close()); err != nil || v.Type != objstore.ETag || v.Value != strconv.Quote(string(data)) {
			t.Fatalf("version=%v data=%q err=%v", v, data, err)
		}
		return v
	}
	v := read(t)
	if s := b.Stats(); s.HTTPRequests != 1 || s.HTTPGetRequests != 1 || s.BytesDownloaded != 1 || s.HTTPResponseBodyBytes != 1 {
		t.Fatalf("single GET: %+v", s)
	}
	attrs, err := b.Attributes(ctx, azureHead)
	if err != nil || attrs.Version == nil || attrs.Version.Value != strconv.Quote("later") || *attrs.Version == *v {
		t.Fatalf("live change: %v %v", attrs.Version, err)
	}
	if err := b.Upload(ctx, azureHead, bytes.NewReader([]byte("new")), objstore.WithIfMatch(v)); !b.IsConditionNotMetErr(err) {
		t.Fatalf("stale CAS: %v", err)
	}
	t.Run("parallel", func(t *testing.T) {
		for range 12 {
			t.Run("get", func(t *testing.T) { t.Parallel(); read(t) })
		}
	})
	if n.Load() != 13 {
		t.Fatal(n.Load())
	}
}

func TestAzureVersionedBareUUID(t *testing.T) {
	var puts atomic.Int32
	b := azureVersionBucket(t, func(r *http.Request) (*http.Response, error) {
		res := azureVersionResponse(r, "data")
		res.Header.Set("ETag", azureBareTag)
		if r.Method == http.MethodPut {
			if got := r.Header.Get("If-Match"); got != azureBareTag {
				t.Errorf("If-Match=%q", got)
			}
			res.StatusCode = http.StatusCreated
			res.Header.Set("ETag", "12345678-abcd-1234-abcd-123456789abc")
			if puts.Add(1) > 1 {
				res.StatusCode = http.StatusPreconditionFailed
				res.Header.Set("x-ms-error-code", "ConditionNotMet")
			}
		}
		return res, nil
	})
	ctx := t.Context()
	r, v, err := OpenVersioned(ctx, b, azureHead)
	if err != nil || r == nil || v == nil || v.Type != objstore.ETag || v.Value != azureBareTag {
		t.Fatalf("bare GET version=%v err=%v", v, err)
	}
	data, err := io.ReadAll(r)
	if err = errors.Join(err, r.Close()); err != nil || string(data) != "data" || b.Stats().HTTPRequests != 1 {
		t.Fatalf("single GET data=%q err=%v requests=%d", data, err, b.Stats().HTTPRequests)
	}
	attrs, err := b.Attributes(ctx, azureHead)
	if err != nil || attrs.Version == nil || *attrs.Version != *v {
		t.Fatalf("live version=%v err=%v", attrs.Version, err)
	}
	if err := b.Upload(ctx, azureHead, strings.NewReader("new"), objstore.WithIfMatch(v)); err != nil {
		t.Fatal(err)
	}
	if err := b.Upload(ctx, azureHead, strings.NewReader("stale"), objstore.WithIfMatch(v)); !b.IsConditionNotMetErr(err) {
		t.Fatalf("stale CAS: %v", err)
	}
}

type azureCloseError struct{ io.ReadCloser }

func (azureCloseError) Close() error { return io.ErrClosedPipe }

func TestAzureVersionedFallback(t *testing.T) {
	for _, mode := range []string{"missing", "weak", "duplicate", "range", "retry", "resume", "short", "close", "failure", "transient", "mismatch", "encoded"} {
		t.Run(mode, func(t *testing.T) {
			var n atomic.Int32
			b := azureVersionBucket(t, func(r *http.Request) (*http.Response, error) {
				res := azureVersionResponse(r, "data")
				// azblob retries a closed pipe. Keep failing every body to
				// exercise exhaustion, and separately test a successful retry.
				if mode == "failure" {
					res.Body = io.NopCloser(iotest.ErrReader(io.ErrClosedPipe))
				}
				if n.Add(1) > 1 {
					if mode == "resume" {
						if r.Header.Get("If-Match") != strconv.Quote("data") || strings.Join(r.Header["x-ms-range"], ",") != "bytes=2-" {
							t.Errorf("bad resume condition")
						}
						res.StatusCode = 206
						res.Body = io.NopCloser(strings.NewReader("ta"))
						res.ContentLength = 2
						res.Header.Set("Content-Length", "2")
					}
					return res, nil
				}
				switch mode {
				case "missing":
					res.Header.Del("ETag")
				case "weak":
					res.Header.Set("ETag", "W/"+strconv.Quote("data"))
				case "duplicate":
					res.Header.Add("ETag", strconv.Quote("other"))
				case "range":
					res.StatusCode = 206
				case "mismatch":
					res.Header.Set("Content-Length", "5")
				case "encoded":
					res.Header.Set("Content-Encoding", "gzip")
				case "retry":
					res.StatusCode = 503
				case "resume":
					res.Body = io.NopCloser(io.MultiReader(strings.NewReader("da"), iotest.ErrReader(io.ErrUnexpectedEOF)))
				case "short":
					res.Body = io.NopCloser(strings.NewReader("da"))
				case "close":
					res.Body = azureCloseError{res.Body}
				case "transient":
					res.Body = io.NopCloser(iotest.ErrReader(io.ErrClosedPipe))
				}
				return res, nil
			})
			r, v, err := OpenVersioned(t.Context(), b, azureHead)
			var want error
			switch mode {
			case "short":
				want = io.ErrUnexpectedEOF
			case "close", "failure":
				want = io.ErrClosedPipe
			}
			if r != nil || v != nil || !errors.Is(err, want) {
				t.Fatalf("version=%v err=%v want %v", v, err, want)
			}
			count := int32(1)
			if mode == "failure" {
				count += 3 // azblob's default body retries
			} else if mode == "retry" || mode == "resume" || mode == "transient" {
				count++
			}
			if n.Load() != count {
				t.Fatalf("calls=%d want %d", n.Load(), count)
			}
			if s := b.Stats(); s.ReplayOpenReaders != 0 {
				t.Fatal("Azure reader leaked")
			}
		})
	}
}

func TestAzureVersionedSASSkipsProbe(t *testing.T) {
	b := azureVersionBucketWithAuth(t, "SharedAccessSignature=sv=2023-11-03&sig=test", func(r *http.Request) (*http.Response, error) {
		return azureVersionResponse(r, "data"), nil
	})
	r, v, err := OpenVersioned(t.Context(), b, azureHead)
	if r != nil || v != nil || err != nil || b.Stats().HTTPRequests != 0 {
		t.Fatalf("SAS probe version=%v err=%v calls=%d", v, err, b.Stats().HTTPRequests)
	}
}

func TestAzureVersionedLargeProof(t *testing.T) {
	for _, mode := range []string{"complete", "oversize", "resume"} {
		t.Run(mode, func(t *testing.T) {
			size := azureBufferLimit
			if mode == "oversize" {
				size++
			}
			var calls atomic.Int32
			b := azureVersionBucket(t, func(r *http.Request) (*http.Response, error) {
				res := azureVersionResponse(r, "version")
				res.ContentLength = int64(size)
				res.Header.Set("Content-Length", strconv.Itoa(size))
				if calls.Add(1) == 1 && mode == "resume" {
					res.Body = io.NopCloser(iotest.ErrReader(io.ErrUnexpectedEOF))
				} else if mode != "oversize" {
					res.Body = io.NopCloser(strings.NewReader(strings.Repeat("a", size)))
				}
				return res, nil
			})
			r, v, err := OpenVersioned(t.Context(), b, azureHead)
			if err != nil || b.Stats().ReplayOpenReaders != 0 {
				t.Fatalf("proof err=%v readers=%d", err, b.Stats().ReplayOpenReaders)
			}
			if mode != "complete" {
				if r != nil || v != nil || (mode == "resume" && calls.Load() != 2) {
					t.Fatalf("expected fallback: version=%v calls=%d", v, calls.Load())
				}
				return
			}
			if r == nil || v == nil || v.Value != strconv.Quote("version") || calls.Load() != 1 || b.Stats().BytesDownloaded != uint64(size) {
				t.Fatalf("proof version=%v calls=%d", v, calls.Load())
			}
			defer r.Close()
			data, ok := TakeBufferedObject(r)
			if !ok || len(data) != size || data[0] != 'a' || data[size-1] != 'a' {
				t.Fatalf("take proof: size=%d ok=%v", len(data), ok)
			}
			if n, err := r.Read(make([]byte, 1)); n != 0 || err != io.EOF {
				t.Fatal("proof was not consumed")
			}
		})
	}
	if _, ok := TakeBufferedObject(bytes.NewBufferString("unverified")); ok {
		t.Fatal("accepted foreign reader")
	}
}
