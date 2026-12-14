package objstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	store "github.com/thanos-io/objstore"
)

func cleanTestObject(t *testing.T, b store.Bucket, key string) {
	t.Helper()
	ctx := context.Background()
	if err := b.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	exists, err := b.Exists(ctx, key)
	if err != nil || exists {
		t.Fatalf("test cleanup: exists=%v err=%v", exists, err)
	}
}
func TestProbeContract(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	b := store.NewInMemBucket()
	result, err := probe(ctx, b)
	if err != nil || result.Outcome != OutcomePassed || !strings.HasPrefix(result.Key, "rhiza-cas-probe/") {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	defer cleanTestObject(t, b, result.Key)
	exists, err := b.Exists(ctx, result.Key)
	if err != nil || !exists {
		t.Fatalf("manifest key absent: %v %v", exists, err)
	}
}

type corruptOnReject struct {
	store.Bucket
	which string
}

func (b corruptOnReject) Upload(ctx context.Context, key string, r io.Reader, opts ...store.ObjectUploadOption) error {
	p := store.ApplyObjectUploadOptions(opts...)
	err := b.Bucket.Upload(ctx, key, r, opts...)
	if err != nil && b.Bucket.IsConditionNotMetErr(err) && ((b.which == "duplicate" && p.IfNotExists) || (b.which == "stale" && p.Condition != nil)) {
		_ = b.Bucket.Upload(ctx, key, bytes.NewReader([]byte("altered")))
	}
	return err
}
func TestRejectedWriteMustPreserveValueAndVersion(t *testing.T) {
	for _, which := range []string{"duplicate", "stale"} {
		t.Run(which, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			base := store.NewInMemBucket()
			result, err := probe(ctx, corruptOnReject{Bucket: base, which: which})
			if result.Key != "" {
				defer cleanTestObject(t, base, result.Key)
			}
			if err == nil || result.Outcome != OutcomeFailed || !strings.Contains(result.Stage, "changed object") {
				t.Fatalf("result=%+v err=%v", result, err)
			}
		})
	}
}

type failingUpload struct{ store.Bucket }

func (b failingUpload) Upload(context.Context, string, io.Reader, ...store.ObjectUploadOption) error {
	return errors.New("unknown write outcome")
}
func TestUnknownWriteRetainsManifest(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	result, err := probe(ctx, failingUpload{store.NewInMemBucket()})
	if err == nil || result.Outcome != OutcomeInconclusive || result.Key == "" {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}
func TestExplicitOwnershipRequired(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := ProbeCAS(ctx, Config{Endpoint: "example.com", Bucket: "test", AccessKey: "test", SecretKey: "test"}); err == nil {
		t.Fatal("ownership assertion required")
	}
	if _, err := ProbeCAS(context.Background(), Config{}); err == nil {
		t.Fatal("deadline required")
	}
}
func TestS3AdapterStalledResponseHonorsDeadline(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests.Add(1); <-r.Context().Done() }))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	started := time.Now()
	result, err := ProbeCAS(ctx, Config{Endpoint: strings.TrimPrefix(server.URL, "http://"), Bucket: "test-bucket", Region: "us-east-1", AccessKey: "test", SecretKey: "test", Insecure: true, IsolatedOwnedEmulator: true})
	if err == nil || result.Outcome != OutcomeInconclusive || result.Key == "" {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if requests.Load() == 0 {
		t.Fatal("adapter did not reach local endpoint")
	}
	if time.Since(started) > 2*time.Second {
		t.Fatal("adapter did not stop after deadline")
	}
}

type brokenConcurrentCAS struct {
	store.Bucket
	uploads atomic.Int32
}

func (b *brokenConcurrentCAS) Upload(ctx context.Context, key string, r io.Reader, opts ...store.ObjectUploadOption) error {
	n := b.uploads.Add(1)
	if n >= 5 {
		return b.Bucket.Upload(ctx, key, r)
	}
	return b.Bucket.Upload(ctx, key, r, opts...)
}
func TestConcurrentMultipleWinnersFail(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	base := store.NewInMemBucket()
	result, err := probe(ctx, &brokenConcurrentCAS{Bucket: base})
	if result.Key != "" {
		defer cleanTestObject(t, base, result.Key)
	}
	if err == nil || result.Outcome != OutcomeFailed || !strings.Contains(result.Stage, "one winner") {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}

type stuckConcurrentUploads struct {
	store.Bucket
	uploads  atomic.Int32
	started  chan struct{}
	release  chan struct{}
	done     chan struct{}
	finished atomic.Int32
}

func (b *stuckConcurrentUploads) Upload(ctx context.Context, key string, r io.Reader, opts ...store.ObjectUploadOption) error {
	if b.uploads.Add(1) >= 5 {
		b.started <- struct{}{}
		<-b.release
		if b.finished.Add(1) == 2 {
			close(b.done)
		}
		return errors.New("stalled upload released")
	}
	return b.Bucket.Upload(ctx, key, r, opts...)
}
func TestConcurrentDeadlineAndStuckWorkerLimit(t *testing.T) {
	base := store.NewInMemBucket()
	stuck := &stuckConcurrentUploads{Bucket: base, started: make(chan struct{}, 2), release: make(chan struct{}), done: make(chan struct{})}
	defer func() {
		close(stuck.release)
		select {
		case <-stuck.done:
		case <-time.After(time.Second):
			t.Error("test workers did not stop")
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	result, err := probe(ctx, stuck)
	if err == nil || result.Outcome != OutcomeInconclusive || result.Key == "" || !strings.Contains(result.Stage, "deadline") {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("probe did not return at deadline")
	}
	for i := 0; i < 2; i++ {
		select {
		case <-stuck.started:
		default:
			t.Fatal("expected two stuck uploads")
		}
	}
	other := store.NewInMemBucket()
	c, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	blocked, e := probe(c, other)
	if blocked.Key != "" {
		defer cleanTestObject(t, other, blocked.Key)
	}
	if e == nil || blocked.Outcome != OutcomeInconclusive || blocked.Stage != "concurrent diagnostic unavailable" {
		t.Fatalf("unbounded concurrent diagnostic: %+v %v", blocked, e)
	}
	defer cleanTestObject(t, base, result.Key)
}

type stuckExists struct {
	store.Bucket
	entered chan struct{}
	release chan struct{}
	uploads atomic.Int32
}

func (b *stuckExists) Exists(context.Context, string) (bool, error) {
	close(b.entered)
	<-b.release
	return false, nil
}
func (b *stuckExists) Upload(ctx context.Context, key string, r io.Reader, opts ...store.ObjectUploadOption) error {
	b.uploads.Add(1)
	return b.Bucket.Upload(ctx, key, r, opts...)
}
func TestSequentialDeadlineAndWorkerLimit(t *testing.T) {
	b := &stuckExists{Bucket: store.NewInMemBucket(), entered: make(chan struct{}), release: make(chan struct{})}
	workerDone := make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	key := "rhiza-cas-probe/test-sequential-owned"
	started := time.Now()
	result, err := runBounded(ctx, key, func() (ProbeResult, error) {
		defer close(workerDone)
		return probeKey(ctx, contextBucket{Bucket: b}, key)
	})
	if err == nil || result.Key != key || result.Outcome != OutcomeInconclusive || time.Since(started) > time.Second {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	select {
	case <-b.entered:
	default:
		t.Fatal("sequential operation was not entered")
	}
	live, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	blocked, e := runBounded(live, "another-key", func() (ProbeResult, error) { t.Error("unexpected second worker"); return ProbeResult{}, nil })
	if e == nil || blocked.Stage != "diagnostic unavailable" {
		t.Fatalf("slot not retained: %+v %v", blocked, e)
	}
	close(b.release)
	select {
	case <-workerDone:
	case <-time.After(time.Second):
		t.Fatal("worker did not exit")
	}
	if b.uploads.Load() != 0 {
		t.Fatal("mutation started after cancellation")
	}
}

type blockedBody struct {
	io.ReadCloser
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (r *blockedBody) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.entered) })
	<-r.release
	return r.ReadCloser.Read(p)
}

type stuckBodyBucket struct {
	store.Bucket
	entered chan struct{}
	release chan struct{}
	uploads atomic.Int32
}

func (b *stuckBodyBucket) Upload(ctx context.Context, key string, r io.Reader, opts ...store.ObjectUploadOption) error {
	b.uploads.Add(1)
	return b.Bucket.Upload(ctx, key, r, opts...)
}
func (b *stuckBodyBucket) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	r, e := b.Bucket.Get(ctx, key)
	if e != nil {
		return nil, e
	}
	return &blockedBody{ReadCloser: r, entered: b.entered, release: b.release}, nil
}
func TestBodyReadDeadline(t *testing.T) {
	base := store.NewInMemBucket()
	b := &stuckBodyBucket{Bucket: base, entered: make(chan struct{}), release: make(chan struct{})}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	key := "rhiza-cas-probe/test-body-owned"
	done := make(chan struct{})
	result, err := runBounded(ctx, key, func() (ProbeResult, error) { defer close(done); return probeKey(ctx, contextBucket{Bucket: b}, key) })
	if err == nil || result.Key != key || result.Outcome != OutcomeInconclusive {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	select {
	case <-b.entered:
	default:
		t.Fatal("body read was not entered")
	}
	close(b.release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker did not exit")
	}
	if b.uploads.Load() != 1 {
		t.Fatalf("unexpected uploads: %d", b.uploads.Load())
	}
	cleanTestObject(t, base, key)
}

func TestExpiredContextNotAttempted(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	result, err := ProbeCAS(ctx, Config{})
	if !errors.Is(err, context.DeadlineExceeded) || result.Outcome != OutcomeInconclusive || result.Key != "" || result.Stage != "not attempted; context ended" {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}
func TestCompletedWorkerReleasesSlotBeforeReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for i := 0; i < 100; i++ {
		result, err := runBounded(ctx, "key", func() (ProbeResult, error) { return ProbeResult{Outcome: OutcomePassed}, nil })
		if err != nil || result.Outcome != OutcomePassed {
			t.Fatalf("iteration %d result=%+v err=%v", i, result, err)
		}
	}
}
func TestOverallSlotHeldForOutstandingUploads(t *testing.T) {
	base := store.NewInMemBucket()
	stuck := &stuckConcurrentUploads{Bucket: base, started: make(chan struct{}, 2), release: make(chan struct{}), done: make(chan struct{})}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	key := "rhiza-cas-probe/test-pending-owned"
	result, err := runBounded(ctx, key, func() (ProbeResult, error) { return probeKey(ctx, contextBucket{Bucket: stuck}, key) })
	if err == nil || result.Outcome != OutcomeInconclusive {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	next, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	blocked, e := runBounded(next, "other", func() (ProbeResult, error) { t.Error("unexpected worker"); return ProbeResult{}, nil })
	if e == nil || blocked.Stage != "diagnostic unavailable" {
		t.Fatalf("slot released before uploads: %+v %v", blocked, e)
	}
	close(stuck.release)
	select {
	case <-stuck.done:
	case <-time.After(time.Second):
		t.Fatal("workers did not stop")
	}
	cleanTestObject(t, base, key)
}
