package recovery

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	objmetrics "github.com/mrchypark/rhiza/internal/objstore"
)

func TestPublishedHeadUsesGCSGetGeneration(t *testing.T) {
	ctx := context.Background()
	head := archiveHead{ConfigID: 1, Generation: 2}
	data, err := encodeHead(head)
	if err != nil {
		t.Fatal(err)
	}
	var metadata, bodies atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/token":
			_, _ = fmt.Fprint(w, "{\"access_token\":\"local\",\"token_type\":\"Bearer\",\"expires_in\":3600}")
		case strings.Contains(r.URL.Path, "/storage/v1/b/") && r.URL.Query().Get("alt") != "media":
			metadata.Add(1)
			_, _ = fmt.Fprintf(w, "{\"generation\":\"27\",\"size\":\"%d\"}", len(data))
		default:
			bodies.Add(1)
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("X-Goog-Generation", "27")
			_, _ = w.Write(data)
		}
	}))
	defer server.Close()
	t.Setenv("STORAGE_EMULATOR_HOST", server.URL)
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	account, err := json.Marshal(map[string]string{
		"type": "service_account", "client_email": "rhiza@local.test", "token_uri": server.URL + "/token",
		"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})),
	})
	if err != nil {
		t.Fatal(err)
	}
	bucket, err := objmetrics.NewBucketForNamespace(ctx, objmetrics.Config{
		Provider: objmetrics.ProviderGCS, Bucket: "archive-test", ServiceAccount: string(account),
	}, "cluster")
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	m := NewManager(bucket, "cluster", 1)
	defer m.Close()
	if err := m.refreshPublishedHead(ctx, head, nil, nil); err != nil {
		t.Fatal(err)
	}
	if version, ok := m.HeadVersion(); !ok || version.Value != "27" || metadata.Load() != 1 || bodies.Load() != 1 {
		t.Fatalf("version=%v ok=%t metadata=%d bodies=%d", version, ok, metadata.Load(), bodies.Load())
	}
}

func TestPublishedHeadUsesS3GetVersion(t *testing.T) {
	for _, scenario := range []string{"stable", "changed", "missing"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			head := archiveHead{ConfigID: 1, Generation: 2}
			data, err := encodeHead(head)
			if err != nil {
				t.Fatal(err)
			}
			var heads, gets atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
				w.Header().Set("ETag", "\"current\"")
				w.Header().Set("Content-Length", fmt.Sprint(len(data)))
				switch r.Method {
				case http.MethodHead:
					heads.Add(1)
				case http.MethodGet:
					if gets.Add(1) == 1 && scenario != "stable" {
						if scenario == "changed" {
							w.Header().Set("ETag", "\"old\"")
						} else {
							w.Header().Del("ETag")
						}
						// Invalid bytes must never be bound to a later HEAD version.
						_, _ = w.Write(make([]byte, len(data)))
						return
					}
					_, _ = w.Write(data)
				default:
					http.Error(w, "unexpected method", http.StatusBadRequest)
				}
			}))
			defer server.Close()
			bucket, err := objmetrics.NewBucketForNamespace(ctx, objmetrics.Config{
				Provider: objmetrics.ProviderS3, Endpoint: strings.TrimPrefix(server.URL, "http://"),
				Bucket: "archive-test", Region: "us-east-1", AccessKey: "test", SecretKey: "test-secret", Insecure: true,
			}, "cluster")
			if err != nil {
				t.Fatal(err)
			}
			defer bucket.Close()
			m := NewManager(bucket, "cluster", 1)
			defer m.Close()
			if err := m.refreshPublishedHead(ctx, head, nil, nil); err != nil {
				t.Fatal(err)
			}
			if version, ok := m.HeadVersion(); !ok || version.Value != "current" {
				t.Fatalf("head version=%v ok=%t", version, ok)
			}
			wantGets := int32(1)
			if scenario != "stable" {
				wantGets = 2
			}
			if gets.Load() != wantGets || heads.Load() < 1 || scenario == "stable" && heads.Load() != 1 {
				t.Fatalf("GET=%d HEAD=%d; want %d GET and final HEAD only on stable read", gets.Load(), heads.Load(), wantGets)
			}
		})
	}
}
