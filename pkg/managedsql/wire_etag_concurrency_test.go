package managedsql

import (
	"crypto/md5"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSQLWireETagCalculationDoesNotBlockGet(t *testing.T) {
	s, control := sqlWireStore(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var armed atomic.Bool
	var once sync.Once
	var calculations atomic.Int64
	control.etagCalculated = func(r *http.Request, size int) {
		calculations.Add(1)
		if armed.Load() && r.Method == http.MethodPut && size == len("after") {
			once.Do(func() { close(entered); <-release })
		}
	}
	put := func(body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		s.Config.Handler.ServeHTTP(w, httptest.NewRequest(http.MethodPut, "/bucket/key", strings.NewReader(body)))
		return w
	}
	seed := put("old")
	if seed.Code != http.StatusOK {
		t.Fatal(seed.Code)
	}
	if seed.Header().Get("ETag") != fmt.Sprintf("\"%x\"", md5.Sum([]byte("old"))) {
		t.Fatal("seed ETag differs from body digest")
	}
	armed.Store(true)
	written := make(chan *httptest.ResponseRecorder, 1)
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	var workers sync.WaitGroup
	defer func() { unblock(); workers.Wait() }()
	workers.Add(1)
	go func() { defer workers.Done(); written <- put("after") }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("PUT did not enter ETag calculation")
	}
	read := make(chan *httptest.ResponseRecorder, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		w := httptest.NewRecorder()
		s.Config.Handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/bucket/key", nil))
		read <- w
	}()
	select {
	case w := <-read:
		if w.Code != http.StatusOK || w.Body.String() != "old" || w.Header().Get("ETag") != seed.Header().Get("ETag") {
			t.Fatalf("GET lost old atomic snapshot: code=%d body=%q etag=%s", w.Code, w.Body.String(), w.Header().Get("ETag"))
		}
	case <-time.After(2 * time.Second):
		unblock()
		<-written
		<-read
		t.Fatal("ETag calculation blocked independent GET")
	}
	unblock()
	completed := <-written
	if completed.Code != http.StatusOK {
		t.Fatal(completed.Code)
	}
	current := httptest.NewRecorder()
	s.Config.Handler.ServeHTTP(current, httptest.NewRequest(http.MethodGet, "/bucket/key", nil))
	if current.Body.String() != "after" || current.Header().Get("ETag") != completed.Header().Get("ETag") {
		t.Fatal("GET did not observe committed body and ETag together")
	}
	head := httptest.NewRecorder()
	s.Config.Handler.ServeHTTP(head, httptest.NewRequest(http.MethodHead, "/bucket/key", nil))
	if head.Code != http.StatusOK || head.Body.Len() != 0 || head.Header().Get("ETag") != completed.Header().Get("ETag") || head.Header().Get("Content-Length") != strconv.Itoa(len("after")) {
		t.Fatal("HEAD did not retain committed ETag and length without a body")
	}
	if calculations.Load() != 2 {
		t.Fatalf("ETag calculations=%d, want one per PUT and none for GET/HEAD", calculations.Load())
	}
}

func TestSQLWireConditionalOverwriteKeepsBodyAndETagAtomic(t *testing.T) {
	s, control := sqlWireStore(t)
	seed := httptest.NewRecorder()
	s.Config.Handler.ServeHTTP(seed, httptest.NewRequest(http.MethodPut, "/bucket/key", strings.NewReader("old")))
	entered, release := make(chan struct{}, 2), make(chan struct{})
	control.putReadStarted = func(*http.Request) { entered <- struct{}{}; <-release }
	type result struct {
		body     string
		response *httptest.ResponseRecorder
	}
	results := make(chan result, 2)
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	var workers sync.WaitGroup
	defer func() { unblock(); workers.Wait() }()
	for _, body := range []string{"left", "right"} {
		workers.Add(1)
		go func(body string) {
			defer workers.Done()
			r := httptest.NewRequest(http.MethodPut, "/bucket/key", strings.NewReader(body))
			r.Header.Set("If-Match", seed.Header().Get("ETag"))
			w := httptest.NewRecorder()
			s.Config.Handler.ServeHTTP(w, r)
			results <- result{body, w}
		}(body)
	}
	for range 2 {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			unblock()
			t.Fatal("conditional writers did not both enter body read")
		}
	}
	unblock()
	a, b := <-results, <-results
	if a.response.Code == http.StatusPreconditionFailed {
		a, b = b, a
	}
	if a.response.Code != http.StatusOK || b.response.Code != http.StatusPreconditionFailed {
		t.Fatalf("conditional overwrite statuses %d, %d", a.response.Code, b.response.Code)
	}
	w := httptest.NewRecorder()
	s.Config.Handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/bucket/key", nil))
	wantETag := fmt.Sprintf("\"%x\"", md5.Sum([]byte(a.body)))
	if w.Body.String() != a.body || w.Header().Get("ETag") != wantETag || a.response.Header().Get("ETag") != wantETag {
		t.Fatal("winning body and ETag were not committed atomically")
	}
	list := httptest.NewRecorder()
	s.Config.Handler.ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/bucket/?list-type=2", nil))
	var listed struct {
		Contents []struct{ ETag string }
	}
	if err := xml.Unmarshal(list.Body.Bytes(), &listed); err != nil || len(listed.Contents) != 1 || listed.Contents[0].ETag != wantETag {
		t.Fatalf("LIST ETag differs from GET/PUT: %s", list.Body.String())
	}
}
