package recovery

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	objmetrics "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/thanos-io/objstore"
)

func TestCompetingVersionedReadback(t *testing.T) {
	ctx, bucket, _, writer := newSealableArchive(t)
	defer bucket.Close()
	defer writer.Close()
	initial := writer.head
	initial.Generation++
	first, err := encodeHead(initial)
	if err != nil {
		t.Fatal(err)
	}
	successor := initial
	successor.Generation++
	next, err := encodeHead(successor)
	if err != nil {
		t.Fatal(err)
	}
	key := writer.key(extentObjectKey(initial.TailHash, initial.TailObject))
	block, err := writer.readObject(ctx, key, maxExtentSize)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"warm", "cold", "replace during block GET", "corrupt HEAD", "corrupt block", "unstable"} {
		t.Run(mode, func(t *testing.T) {
			var heads, gets, blocks atomic.Int32
			var replaced atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				data, version := first, "first"
				switch {
				case strings.HasSuffix(r.URL.Path, "/archive/head.bin"):
					if replaced.Load() {
						data, version = next, "next"
					}
					if r.Method == http.MethodHead {
						heads.Add(1)
						if mode == "unstable" {
							version = "different"
						}
					} else {
						gets.Add(1)
						if mode == "corrupt HEAD" {
							data = make([]byte, len(data))
						}
					}
				case strings.HasSuffix(r.URL.Path, "/"+key):
					blocks.Add(1)
					data, version = block, "block"
					if mode == "replace during block GET" {
						replaced.Store(true)
					} else if mode == "corrupt block" {
						data = make([]byte, len(block))
					}
				default:
					http.Error(w, "unexpected object", http.StatusBadRequest)
					return
				}
				w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
				w.Header().Set("Content-Length", fmt.Sprint(len(data)))
				w.Header().Set("ETag", fmt.Sprintf("%q", version))
				if r.Method == http.MethodGet {
					_, _ = w.Write(data)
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
			if mode != "cold" {
				m.headCAS = &objstore.ObjectVersion{Type: objstore.ETag, Value: "prior"}
			}
			err = m.installPublishedHead(t.Context(), writer.head, m.headCAS, publishedExtents{})
			version, ok := m.HeadVersion()
			switch mode {
			case "warm", "cold":
				wantHeads := int32(1)
				if mode == "cold" {
					wantHeads = 2
				}
				if err != nil || !ok || version.Value != "first" || heads.Load() != wantHeads || gets.Load() != 1 || blocks.Load() != 1 {
					t.Fatalf("version=%v HEAD/GET/blocks=%d/%d/%d err=%v", version, heads.Load(), gets.Load(), blocks.Load(), err)
				}
			case "replace during block GET":
				if err != nil || !ok || version.Value != "next" || m.head.Generation != successor.Generation || blocks.Load() != 1 {
					t.Fatalf("version=%v generation=%d blocks=%d err=%v", version, m.head.Generation, blocks.Load(), err)
				}
			default:
				if err == nil || !ok || version.Value != "prior" || m.Tip() != 0 {
					t.Fatalf("accepted invalid readback: version=%v tip=%d err=%v", version, m.Tip(), err)
				}
			}
		})
	}
}
