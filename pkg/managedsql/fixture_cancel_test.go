//go:build rhiza_local_testhooks

package managedsql

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	thanos "github.com/thanos-io/objstore"
)

func init() { traceGraphRootPUTs = installGraphRootTrace }

func installGraphRootTrace(t *testing.T, endpoint string, control *sqlWireControl) {
	t.Helper()
	const header = "X-Rhiza-Test-Root-Attempt"
	root := regexp.MustCompile("^[0-9]{20}_[a-f0-9]{64}[.]json$")
	var serial atomic.Uint64
	var attempts sync.Map
	type attempt struct {
		path string
		ctx  context.Context
	}
	unregister, err := objectstore.RegisterS3RequestTrace(endpoint, func(r *http.Request, next http.RoundTripper) (*http.Response, error) {
		prefix := "/bucket/" + control.finalPrefix + "/checkpoint/roots/"
		name, owned := strings.CutPrefix(r.URL.Path, prefix)
		if r.Method != http.MethodPut || !owned || !root.MatchString(name) || r.Header.Get("If-None-Match") != "*" {
			return next.RoundTrip(r)
		}
		id := strconv.FormatUint(serial.Add(1), 10)
		r = r.Clone(r.Context())
		r.Header.Set(header, id)
		attempts.Store(id, attempt{r.URL.Path, r.Context()})
		resp, err := next.RoundTrip(r)
		// A canceled client may return before the handler reads the remainder.
		if err == nil || !errors.Is(context.Cause(r.Context()), localtesthooks.ErrLifecycleStopped) {
			attempts.Delete(id)
		}
		return resp, err
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(unregister)
	control.graphRootStopped = func(r *http.Request, err error) bool {
		if r.Method != http.MethodPut || !errors.Is(err, io.ErrUnexpectedEOF) || !errors.Is(r.Context().Err(), context.Canceled) {
			return false
		}
		raw, ok := attempts.LoadAndDelete(r.Header.Get(header))
		if !ok {
			return false
		}
		a := raw.(attempt)
		return a.path == r.URL.Path && errors.Is(context.Cause(a.ctx), localtesthooks.ErrLifecycleStopped)
	}
}

func TestGraphRootWireCancellation(t *testing.T) {
	for _, lifecycle := range []bool{true, false} {
		name := "caller"
		if lifecycle {
			name = "node-stop"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			server, c := sqlWireStore(t)
			c.finalPrefix = "owned"
			endpoint := strings.TrimPrefix(server.URL, "http://")
			installGraphRootTrace(t, endpoint, c)
			c.putReady = make(chan string, 1)
			c.putRelease = make(chan struct{})
			c.putReadGateBytes = 1
			c.putReadErrors = make(chan error, 1)
			var once sync.Once
			release := func() { once.Do(func() { close(c.putRelease) }) }
			defer release()
			stopped := make(chan bool, 1)
			classify := c.graphRootStopped
			c.graphRootStopped = func(r *http.Request, err error) bool {
				ok := classify(r, err)
				if ok {
					stopped <- true
				}
				return ok
			}
			bucket, err := objectstore.NewBucketForNamespace(ctx, objectstore.Config{Provider: objectstore.ProviderS3, Endpoint: endpoint, Bucket: "bucket", Region: "us-east-1", Insecure: true, AccessKey: "test", SecretKey: "test"}, c.finalPrefix)
			if err != nil {
				t.Fatal(err)
			}
			defer bucket.Close()
			key := "owned/checkpoint/roots/00000000000000000001_" + strings.Repeat("a", 64) + ".json"
			withCancel := context.WithCancel
			if lifecycle {
				withCancel = localtesthooks.WithLifecycleCancel
			}
			upload, stop := withCancel(ctx)
			defer stop()
			body := newObservedSDKUploadReader(bytes.Repeat([]byte("x"), 4<<20))
			done := make(chan error, 1)
			go func() { done <- bucket.Upload(upload, key, body, thanos.WithIfNotExists()) }()
			select {
			case <-c.putReady:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if body.remaining.Load() == 0 {
				t.Fatal("upload not interrupted")
			}
			stop()
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("canceled PUT succeeded")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			release()
			select {
			case <-stopped:
				if !lifecycle {
					t.Fatal("caller truncation masked")
				}
			case err := <-c.putReadErrors:
				if lifecycle || !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("unexpected classification: %v", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if exists, err := bucket.Exists(ctx, key); err != nil || exists {
				t.Fatalf("incomplete PUT exists=%t err=%v", exists, err)
			}
		})
	}
}
