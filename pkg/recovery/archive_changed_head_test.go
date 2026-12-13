package recovery

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	objmetrics "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/thanos-io/objstore"
)

func TestLoadChangedArchiveHeadS3(t *testing.T) {
	for _, tc := range []struct {
		name        string
		heads, gets int32
	}{
		{"unchanged", 1, 0},
		{"stable", 2, 1},
		{"changed-at-get", 3, 2},
		{"missing-etag", 3, 2},
		{"changed-after-get", 2, 1},
		{"fixed", 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := encodeHead(archiveHead{ConfigID: 1, Generation: 2})
			if err != nil {
				t.Fatal(err)
			}
			var heads, gets atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
				w.Header().Set("Content-Length", fmt.Sprint(len(data)))
				w.Header().Set("ETag", "\"current\"")
				switch r.Method {
				case http.MethodHead:
					n := heads.Add(1)
					if tc.name == "unchanged" {
						w.Header().Set("ETag", "\"prior\"")
					} else if tc.name == "changed-after-get" && n > 1 {
						w.Header().Set("ETag", "\"successor\"")
					}
				case http.MethodGet:
					if gets.Add(1) == 1 && (tc.name == "changed-at-get" || tc.name == "missing-etag") {
						if tc.name == "missing-etag" {
							w.Header().Del("ETag")
						} else {
							w.Header().Set("ETag", "\"other\"")
						}
						_, _ = w.Write(make([]byte, len(data)))
						return
					}
					_, _ = w.Write(data)
				default:
					http.Error(w, "unexpected method", http.StatusBadRequest)
				}
			}))
			defer server.Close()
			bucket, err := objmetrics.NewBucketForNamespace(t.Context(), objmetrics.Config{
				Provider: objmetrics.ProviderS3, Endpoint: strings.TrimPrefix(server.URL, "http://"),
				Bucket: "archive-test", Region: "us-east-1", AccessKey: "test", SecretKey: "test-secret", Insecure: true,
			}, "cluster")
			if err != nil {
				t.Fatal(err)
			}
			defer bucket.Close()
			m := NewManager(bucket, "cluster", 1)
			defer m.Close()
			m.headCAS = &objstore.ObjectVersion{Type: objstore.ETag, Value: "prior"}
			err = m.loadHead(t.Context(), make(map[extentObject]Extent), tc.name == "fixed")
			wantVersion := "current"
			if tc.name == "changed-after-get" {
				if !errors.Is(err, errArchiveStateChanged) {
					t.Fatalf("expected final version check to reject stale HEAD, got %v", err)
				}
				wantVersion = "prior"
			} else if err != nil {
				t.Fatal(err)
			} else if tc.name == "unchanged" {
				wantVersion = "prior"
			}
			if version, ok := m.HeadVersion(); !ok || version.Value != wantVersion {
				t.Fatalf("version=%v, want %s", version, wantVersion)
			}
			if heads.Load() != tc.heads || gets.Load() != tc.gets {
				t.Fatalf("HEAD/GET=%d/%d, want %d/%d", heads.Load(), gets.Load(), tc.heads, tc.gets)
			}
		})
	}
}
