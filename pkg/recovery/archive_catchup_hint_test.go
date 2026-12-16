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

func TestArchiveCatchUpVersionedGetFirst(t *testing.T) {
	for _, tc := range []struct {
		name        string
		heads, gets int32
	}{
		{"ahead", 1, 1},
		{"no hint", 2, 1},
		{"missing etag", 3, 2},
		{"changed", 1, 1},
		{"corrupt", 0, 1},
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
					heads.Add(1)
					if tc.name == "changed" {
						w.Header().Set("ETag", "\"successor\"")
					}
				case http.MethodGet:
					if gets.Add(1) == 1 && tc.name == "missing etag" {
						w.Header().Del("ETag")
					}
					if tc.name == "corrupt" {
						_, _ = w.Write(make([]byte, len(data)))
						return
					}
					_, _ = w.Write(data)
				default:
					http.Error(w, "unexpected method", http.StatusBadRequest)
				}
			}))
			defer server.Close()
			b, err := objmetrics.NewBucketForNamespace(t.Context(), objmetrics.Config{
				Provider: objmetrics.ProviderS3, Endpoint: strings.TrimPrefix(server.URL, "http://"),
				Bucket: "archive-test", Region: "us-east-1", AccessKey: "test", SecretKey: "test-secret", Insecure: true,
			}, "cluster")
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()
			m := NewManager(b, "cluster", 1)
			defer m.Close()
			m.headCAS = &objstore.ObjectVersion{Type: objstore.ETag, Value: "prior"}
			want := "current"
			switch tc.name {
			case "changed":
				err = m.loadHeadWithHint(t.Context(), make(map[extentObject]Extent), false, 1)
				if !errors.Is(err, errArchiveStateChanged) {
					t.Fatalf("final HEAD did not reject stale GET: %v", err)
				}
				want = "prior"
			case "corrupt":
				if err := m.LoadForCatchUp(t.Context(), 1); err == nil {
					t.Fatal("accepted corrupt HEAD")
				}
				want = "prior"
			case "no hint":
				err = m.LoadForCatchUp(t.Context(), 0)
			default:
				err = m.LoadForCatchUp(t.Context(), 1)
			}
			if want == "current" && err != nil {
				t.Fatal(err)
			}
			if version, ok := m.HeadVersion(); !ok || version.Value != want || heads.Load() != tc.heads || gets.Load() != tc.gets {
				t.Fatalf("version=%v HEAD/GET=%d/%d, want %s %d/%d", version, heads.Load(), gets.Load(), want, tc.heads, tc.gets)
			}
		})
	}
}
