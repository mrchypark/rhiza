package managedsql

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/thanos-io/objstore"
)

// Observes completed real SDK GETs; it never supplies locator contents.
type graphLocatorReads struct {
	objstore.Bucket
	count      atomic.Int32
	returned   chan int32
	pauseFirst <-chan struct{}
}

func (b *graphLocatorReads) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	r, err := b.Bucket.Get(ctx, key)
	n := b.count.Add(1)
	b.returned <- n
	if n == 1 && b.pauseFirst != nil {
		select {
		case <-b.pauseFirst:
		case <-ctx.Done():
			if r != nil {
				_ = r.Close()
			}
			return nil, ctx.Err()
		}
	}
	return r, err
}

func graphCurrentManager(t *testing.T, ctx context.Context, server *httptest.Server, bucket objstore.Bucket) *checkpoint.Manager {
	t.Helper()
	if bucket == nil {
		var err error
		bucket, err = objectstore.NewBucketForNamespace(ctx, objectstore.Config{Provider: objectstore.ProviderS3, Endpoint: strings.TrimPrefix(server.URL, "http://"), Bucket: "bucket", Region: "us-east-1", Insecure: true, AccessKey: "test", SecretKey: "test"}, "current-event")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = bucket.Close() })
	}
	cp, err := checkpoint.NewAppendOnlyManagerForPolicy(bucket, "current-event", t.TempDir(), sqlpolicy.ManagedGraphRequestMaterializationPolicy, 1)
	if err != nil {
		t.Fatal(err)
	}
	return cp
}

func graphCurrentFixture(t *testing.T) (*httptest.Server, *sqlWireControl, *graphLocatorReads, *checkpoint.Manager) {
	t.Helper()
	s, control := sqlWireStore(t)
	control.finalPrefix = "current-event"
	control.currentStored = make(chan struct{}, 1)
	b, err := objectstore.NewBucketForNamespace(context.Background(), objectstore.Config{Provider: objectstore.ProviderS3, Endpoint: strings.TrimPrefix(s.URL, "http://"), Bucket: "bucket", Region: "us-east-1", Insecure: true, AccessKey: "test", SecretKey: "test"}, control.finalPrefix)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	reads := &graphLocatorReads{Bucket: b, returned: make(chan int32, 8)}
	return s, control, reads, graphCurrentManager(t, context.Background(), s, reads)
}

func graphCurrentBody(t *testing.T, index uint64) string {
	t.Helper()
	// These are discovery hints, not claims of certified checkpoint authority.
	l := checkpoint.ManagedGraphLocator{Policy: int(sqlpolicy.ManagedGraphRequestMaterializationPolicy), Index: index, SealDecisionSlot: index + 1, RootHash: [32]byte{1}, SealDecisionHash: [32]byte{2}}
	b, err := json.Marshal(l)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func putGraphCurrent(t *testing.T, s *httptest.Server, key, body string, ifNone bool) int {
	t.Helper()
	r := httptest.NewRequest(http.MethodPut, "/bucket/"+key, strings.NewReader(body))
	if ifNone {
		r.Header.Set("If-None-Match", "*")
	}
	w := httptest.NewRecorder()
	s.Config.Handler.ServeHTTP(w, r)
	return w.Code
}

func TestGraphCurrentEventAlreadyPublishedAndCoalesced(t *testing.T) {
	s, c, reads, cp := graphCurrentFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, index := range []uint64{1, 2, 3} {
		if code := putGraphCurrent(t, s, c.finalPrefix+"/checkpoint/CURRENT", graphCurrentBody(t, index), false); code != http.StatusOK {
			t.Fatal(code)
		}
	}
	if len(c.currentStored) != 1 {
		t.Fatal("successful commits did not coalesce")
	}
	<-c.currentStored // No pending wakeup: initial SDK observation must still succeed.
	got, err := waitGraphProductLocator(ctx, cp, 3, c.currentStored)
	if err != nil || got.Index != 3 || reads.count.Load() != 1 {
		t.Fatalf("initial observation=%+v error=%v reads=%d", got, err, reads.count.Load())
	}
}

func TestGraphCurrentEventLowerIndexAndCancellation(t *testing.T) {
	s, c, reads, cp := graphCurrentFixture(t)
	if code := putGraphCurrent(t, s, c.finalPrefix+"/checkpoint/CURRENT", graphCurrentBody(t, 1), false); code != http.StatusOK {
		t.Fatal(code)
	}
	<-c.currentStored
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	var worker sync.WaitGroup
	worker.Add(1)
	defer func() { cancel(); worker.Wait() }()
	go func() {
		defer worker.Done()
		_, err := waitGraphProductLocator(ctx, cp, 5, c.currentStored)
		done <- err
	}()
	select {
	case <-reads.returned:
	case <-ctx.Done():
		t.Fatal("initial SDK read absent")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("lower index was accepted or cancellation lost: %v", err)
	}
	if reads.count.Load() != 1 {
		t.Fatal("lower CURRENT was polled without a new commit")
	}
}

func TestGraphCurrentEventCommitDuringSDKReadHasNoLostWake(t *testing.T) {
	s, c, reads, cp := graphCurrentFixture(t)
	if code := putGraphCurrent(t, s, c.finalPrefix+"/checkpoint/CURRENT", graphCurrentBody(t, 1), false); code != http.StatusOK {
		t.Fatal(code)
	}
	<-c.currentStored
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	release := make(chan struct{})
	reads.pauseFirst = release
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	done := make(chan struct {
		locator checkpoint.ManagedGraphLocator
		err     error
	}, 1)
	var worker sync.WaitGroup
	worker.Add(1)
	defer func() { cancel(); unblock(); worker.Wait() }()
	go func() {
		defer worker.Done()
		got, err := waitGraphProductLocator(ctx, cp, 5, c.currentStored)
		done <- struct {
			locator checkpoint.ManagedGraphLocator
			err     error
		}{got, err}
	}()
	select {
	case <-reads.returned:
	case <-ctx.Done():
		t.Fatal("first SDK read absent")
	}
	if code := putGraphCurrent(t, s, c.finalPrefix+"/checkpoint/CURRENT", graphCurrentBody(t, 5), false); code != http.StatusOK {
		t.Fatal(code)
	}
	unblock()
	result := <-done
	if result.err != nil || result.locator.Index != 5 || reads.count.Load() != 2 {
		t.Fatalf("lost wake result=%+v error=%v reads=%d", result.locator, result.err, reads.count.Load())
	}
}

func TestGraphCurrentEventRejectedOtherKeyAndBodyError(t *testing.T) {
	s, c, _, cp := graphCurrentFixture(t)
	key := c.finalPrefix + "/checkpoint/CURRENT"
	if code := putGraphCurrent(t, s, key, graphCurrentBody(t, 2), false); code != http.StatusOK {
		t.Fatal(code)
	}
	<-c.currentStored
	for _, test := range []struct {
		key    string
		ifNone bool
		status int
	}{
		{key, true, http.StatusPreconditionFailed},
		{key + ".other", false, http.StatusOK},
		{c.finalPrefix + "/other/checkpoint/CURRENT", false, http.StatusOK},
	} {
		if code := putGraphCurrent(t, s, test.key, graphCurrentBody(t, 9), test.ifNone); code != test.status {
			t.Fatal(code)
		}
		if len(c.currentStored) != 0 {
			t.Fatalf("non-commit woke observer: %s", test.key)
		}
	}
	c.putReadErrors = make(chan error, 1)
	r := httptest.NewRequest(http.MethodPut, "/bucket/"+key, io.MultiReader(strings.NewReader("partial"), iotest.ErrReader(io.ErrUnexpectedEOF)))
	w := httptest.NewRecorder()
	s.Config.Handler.ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest || len(c.currentStored) != 0 {
		t.Fatalf("failed body signaled commit: status=%d", w.Code)
	}
	if err := <-c.putReadErrors; !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	got, err := waitGraphProductLocator(ctx, cp, 2, c.currentStored)
	if err != nil || got.Index != 2 {
		t.Fatalf("failed mutation changed stored hint: %+v %v", got, err)
	}
}

func TestGraphCurrentEventSDKErrorIsNotRetriedByWaiter(t *testing.T) {
	var gets atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gets.Add(1)
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code><Message>fixture denial</Message></Error>")
	}))
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cp := graphCurrentManager(t, ctx, s, nil)
	_, err := waitGraphProductLocator(ctx, cp, 1, make(chan struct{}, 1))
	if err == nil || !strings.Contains(err.Error(), "fixture denial") || gets.Load() != 1 {
		t.Fatalf("SDK denial was hidden/retried: %v requests=%d", err, gets.Load())
	}
}
