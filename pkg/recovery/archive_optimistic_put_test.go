package recovery

import (
	"bufio"
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	objmetrics "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

type s3TestObject struct {
	data []byte
	etag string
}

type s3TestServer struct {
	server    *httptest.Server
	mu        sync.Mutex
	objects   map[string]s3TestObject
	seq       uint64
	beforePut func(key string)

	gets      atomic.Uint64
	heads     atomic.Uint64
	puts      atomic.Uint64
	lists     atomic.Uint64
	headGets  atomic.Uint64
	headHeads atomic.Uint64
	headPuts  atomic.Uint64
	blockPuts atomic.Uint64
	lockHeads atomic.Uint64
	lockGets  atomic.Uint64
	lockPuts  atomic.Uint64
}

func newS3TestServer(t testing.TB) *s3TestServer {
	t.Helper()
	s := &s3TestServer{
		objects: make(map[string]s3TestObject),
	}
	s.server = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	t.Cleanup(s.server.Close)
	return s
}

func (s *s3TestServer) resetCounts() {
	s.gets.Store(0)
	s.heads.Store(0)
	s.puts.Store(0)
	s.lists.Store(0)
	s.headGets.Store(0)
	s.headHeads.Store(0)
	s.headPuts.Store(0)
	s.blockPuts.Store(0)
	s.lockHeads.Store(0)
	s.lockGets.Store(0)
	s.lockPuts.Store(0)
}

func (s *s3TestServer) bucket(t testing.TB, prefix string) objstore.Bucket {
	t.Helper()
	b, err := objmetrics.NewBucketForNamespace(context.Background(), objmetrics.Config{
		Provider:  objmetrics.ProviderS3,
		Endpoint:  strings.TrimPrefix(s.server.URL, "http://"),
		Bucket:    "archive-test",
		Region:    "us-east-1",
		AccessKey: "test",
		SecretKey: "test-secret",
		Insecure:  true,
	}, prefix)
	if err != nil {
		if strings.Contains(err.Error(), "unsupported") || strings.Contains(err.Error(), "disabled") {
			t.Skipf("s3 provider unavailable: %v", err)
		}
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func (s *s3TestServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	const bucketPrefix = "/archive-test"
	if !strings.HasPrefix(r.URL.Path, bucketPrefix) {
		http.Error(w, "unknown bucket", http.StatusNotFound)
		return
	}
	key := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, bucketPrefix), "/")
	if r.Method == http.MethodGet && key == "" && (r.URL.Query().Get("list-type") == "2" || r.URL.Query().Has("prefix")) {
		s.lists.Add(1)
		s.serveListV2(w, r)
		return
	}
	switch r.Method {
	case http.MethodHead:
		s.heads.Add(1)
		if strings.HasSuffix(key, "/archive/head.bin") {
			s.headHeads.Add(1)
		} else if strings.HasSuffix(key, "/archive/PUBLISH_LOCK") {
			s.lockHeads.Add(1)
		}
		s.mu.Lock()
		obj, ok := s.objects[key]
		s.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
		w.Header().Set("Content-Length", fmt.Sprint(len(obj.data)))
		w.Header().Set("ETag", fmt.Sprintf("%q", obj.etag))
	case http.MethodGet:
		s.gets.Add(1)
		if strings.HasSuffix(key, "/archive/head.bin") {
			s.headGets.Add(1)
		} else if strings.HasSuffix(key, "/archive/PUBLISH_LOCK") {
			s.lockGets.Add(1)
		}
		s.mu.Lock()
		obj, ok := s.objects[key]
		s.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = fmt.Fprint(w, "<Error><Code>NoSuchKey</Code></Error>")
			return
		}
		w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
		w.Header().Set("Content-Length", fmt.Sprint(len(obj.data)))
		w.Header().Set("ETag", fmt.Sprintf("%q", obj.etag))
		_, _ = w.Write(obj.data)
	case http.MethodPut:
		body, err := readS3PutBody(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		hook := s.beforePut
		s.mu.Unlock()
		if hook != nil {
			hook(key)
		}
		s.puts.Add(1)
		if strings.HasSuffix(key, "/archive/head.bin") {
			s.headPuts.Add(1)
		} else if strings.Contains(key, "/archive/blocks/") {
			s.blockPuts.Add(1)
		} else if strings.HasSuffix(key, "/archive/PUBLISH_LOCK") {
			s.lockPuts.Add(1)
		}
		ifNoneMatch := strings.TrimSpace(r.Header.Get("If-None-Match"))
		ifMatch := strings.Trim(strings.TrimSpace(r.Header.Get("If-Match")), "\"")

		s.mu.Lock()
		defer s.mu.Unlock()
		existing, exists := s.objects[key]
		if ifNoneMatch == "*" && exists {
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = fmt.Fprint(w, "<Error><Code>PreconditionFailed</Code></Error>")
			return
		}
		if ifMatch != "" && (!exists || existing.etag != ifMatch) {
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = fmt.Fprint(w, "<Error><Code>PreconditionFailed</Code></Error>")
			return
		}
		s.seq++
		etag := fmt.Sprintf("etag-%d", s.seq)
		s.objects[key] = s3TestObject{data: body, etag: etag}
		w.Header().Set("ETag", fmt.Sprintf("%q", etag))
		w.WriteHeader(http.StatusOK)
	case http.MethodDelete:
		s.mu.Lock()
		delete(s.objects, key)
		s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "unsupported method", http.StatusMethodNotAllowed)
	}
}

type testWindowSource struct {
	source
	mu  sync.Mutex
	tip quepaxa.Slot
}

func (w *testWindowSource) setTip(tip quepaxa.Slot) {
	w.mu.Lock()
	w.tip = tip
	w.mu.Unlock()
}

func (w *testWindowSource) Tip() quepaxa.Slot {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.tip
}

func (w *testWindowSource) DecisionsFromBounded(from quepaxa.Slot, itemLimit, payloadByteLimit int) ([]quepaxa.DecidedValue, quepaxa.Slot, error) {
	tip := w.Tip()
	decisions, srcTip, err := w.source.DecisionsFromBounded(from, itemLimit, payloadByteLimit)
	if err != nil {
		return decisions, min(srcTip, tip), err
	}
	return trimArchiveCertifiedWindow(decisions, from, tip, itemLimit, payloadByteLimit), min(srcTip, tip), nil
}

func readS3PutBody(r *http.Request) ([]byte, error) {
	if !strings.HasPrefix(r.Header.Get("X-Amz-Content-Sha256"), "STREAMING-") {
		return io.ReadAll(r.Body)
	}
	br := bufio.NewReader(r.Body)
	var out bytes.Buffer
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if semi := strings.IndexByte(line, ';'); semi >= 0 {
			line = line[:semi]
		}
		size, err := strconv.ParseInt(line, 16, 64)
		if err != nil {
			return nil, fmt.Errorf("parse aws chunk size %q: %w", line, err)
		}
		if size == 0 {
			return out.Bytes(), nil
		}
		if _, err := io.CopyN(&out, br, size); err != nil {
			return nil, err
		}
		crlf, err := br.ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		if strings.TrimRight(crlf, "\r\n") != "" {
			return nil, fmt.Errorf("unexpected aws chunk delimiter %q", crlf)
		}
	}
}

func (s *s3TestServer) serveListV2(w http.ResponseWriter, r *http.Request) {
	prefix := r.URL.Query().Get("prefix")
	type content struct {
		Key          string `xml:"Key"`
		LastModified string `xml:"LastModified"`
		ETag         string `xml:"ETag"`
		Size         int    `xml:"Size"`
	}
	type listResult struct {
		XMLName     xml.Name  `xml:"ListBucketResult"`
		Xmlns       string    `xml:"xmlns,attr"`
		Name        string    `xml:"Name"`
		Prefix      string    `xml:"Prefix"`
		KeyCount    int       `xml:"KeyCount"`
		MaxKeys     int       `xml:"MaxKeys"`
		IsTruncated bool      `xml:"IsTruncated"`
		Contents    []content `xml:"Contents"`
	}
	s.mu.Lock()
	var keys []string
	for k := range s.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	contents := make([]content, 0, len(keys))
	for _, k := range keys {
		obj := s.objects[k]
		contents = append(contents, content{
			Key:          k,
			LastModified: "2006-01-02T15:04:05.000Z",
			ETag:         fmt.Sprintf("%q", obj.etag),
			Size:         len(obj.data),
		})
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(listResult{
		Xmlns:    "http://s3.amazonaws.com/doc/2006-03-01/",
		Name:     "archive-test",
		Prefix:   prefix,
		KeyCount: len(contents),
		MaxKeys:  1000,
		Contents: contents,
	})
}

func TestAppendOnlyNonInlineSteadyStateTwoPUTsZeroReads(t *testing.T) {
	for _, codec := range []string{"", ArchiveCodecS2} {
		name := "default"
		if codec != "" {
			name = codec
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			srv := newS3TestServer(t)
			b := srv.bucket(t, "ha")
			m, err := NewAppendOnlyManager(b, "ha", 1)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			if codec != "" {
				registerArchiveCodec(t, m, []quepaxa.Member{{ID: "n1", PublicKey: testPublicKey("n1")}}, "async", codec)
			}
			rawSrc, err := newArchiveMemorySource(4, 512)
			if err != nil {
				t.Fatal(err)
			}
			src := &testWindowSource{source: rawSrc, tip: 1}

			// Cold genesis flush warms headCAS and chainChecked.
			if err := m.SyncThrough(ctx, src, 1); err != nil {
				t.Fatal(err)
			}

			for slot := quepaxa.Slot(2); slot <= 4; slot++ {
				src.setTip(slot)
				srv.resetCounts()
				if err := m.SyncThrough(ctx, src, slot); err != nil {
					t.Fatalf("slot %d sync: %v", slot, err)
				}
				if puts, blocks, heads := srv.puts.Load(), srv.blockPuts.Load(), srv.headPuts.Load(); puts != 2 || blocks != 1 || heads != 1 {
					t.Fatalf("slot %d PUTs=%d (blocks=%d heads=%d), want 2 (1/1)", slot, puts, blocks, heads)
				}
				if gets, heads, locks := srv.gets.Load(), srv.heads.Load(), srv.lockPuts.Load()+srv.lockHeads.Load()+srv.lockGets.Load(); gets != 0 || heads != 0 || locks != 0 {
					t.Fatalf("slot %d reads gets=%d heads=%d lockOps=%d, want 0/0/0", slot, gets, heads, locks)
				}
				if m.Tip() != slot || !m.chainChecked {
					t.Fatalf("slot %d tip=%d chainChecked=%t", slot, m.Tip(), m.chainChecked)
				}
			}

			cold, err := NewAppendOnlyManager(b, "ha", 1)
			if err != nil {
				t.Fatal(err)
			}
			defer cold.Close()
			tip, err := cold.CheckUnsealedTip(ctx)
			if err != nil || tip != 4 {
				t.Fatalf("CheckUnsealedTip=%d err=%v", tip, err)
			}
			got, gotTip, err := cold.DecisionsFrom(ctx, 1, 10)
			if err != nil || gotTip != 4 || len(got) != 4 {
				t.Fatalf("cold DecisionsFrom tip=%d count=%d err=%v", gotTip, len(got), err)
			}
		})
	}
}

func TestAppendOnlyNonInlineMultiExtentCASFirst(t *testing.T) {
	ctx := t.Context()
	srv := newS3TestServer(t)
	b := srv.bucket(t, "ha")
	m, err := NewAppendOnlyManager(b, "ha", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	rawSrc, err := newArchiveMemorySource(maxExtentItems+5, 64)
	if err != nil {
		t.Fatal(err)
	}
	src := &testWindowSource{source: rawSrc, tip: 1}
	if err := m.SyncThrough(ctx, src, 1); err != nil {
		t.Fatal(err)
	}
	src.setTip(rawSrc.Tip())
	srv.resetCounts()
	if err := m.SyncThrough(ctx, src, rawSrc.Tip()); err != nil {
		t.Fatal(err)
	}
	if puts, blocks, heads := srv.puts.Load(), srv.blockPuts.Load(), srv.headPuts.Load(); puts != 3 || blocks != 2 || heads != 1 {
		t.Fatalf("multi-extent PUTs=%d (blocks=%d heads=%d), want 3 (2/1)", puts, blocks, heads)
	}
	if gets, heads := srv.gets.Load(), srv.heads.Load(); gets != 0 || heads != 0 {
		t.Fatalf("multi-extent reads gets=%d heads=%d, want 0/0", gets, heads)
	}

	cold, err := NewAppendOnlyManager(b, "ha", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer cold.Close()
	if err := cold.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if cold.Tip() != rawSrc.Tip() || len(cold.extents) != 3 {
		t.Fatalf("cold tip=%d extents=%d, want %d/3", cold.Tip(), len(cold.extents), rawSrc.Tip())
	}
}

func TestAppendOnlyNonInlineCASConflictFallback(t *testing.T) {
	t.Run("peer_already_covered", func(t *testing.T) {
		ctx := t.Context()
		srv := newS3TestServer(t)
		b := srv.bucket(t, "ha")
		m, err := NewAppendOnlyManager(b, "ha", 1)
		if err != nil {
			t.Fatal(err)
		}
		peer, err := NewAppendOnlyManager(b, "ha", 1)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		defer peer.Close()
		rawSrc, err := newArchiveMemorySource(4, 128)
		if err != nil {
			t.Fatal(err)
		}
		src := &testWindowSource{source: rawSrc, tip: 1}
		if err := m.SyncThrough(ctx, src, 1); err != nil {
			t.Fatal(err)
		}
		if err := peer.Load(ctx); err != nil {
			t.Fatal(err)
		}
		src.setTip(2)
		if err := peer.SyncThrough(ctx, src, 2); err != nil {
			t.Fatal(err)
		}
		srv.resetCounts()
		if err := m.SyncThrough(ctx, src, 2); err != nil {
			t.Fatalf("conflict covered sync: %v", err)
		}
		if m.Tip() != 2 || srv.lockPuts.Load() != 0 {
			t.Fatalf("tip=%d lockPuts=%d, want 2/0", m.Tip(), srv.lockPuts.Load())
		}
		// Next flush on m returns to 2-PUT steady state.
		src.setTip(3)
		srv.resetCounts()
		if err := m.SyncThrough(ctx, src, 3); err != nil {
			t.Fatal(err)
		}
		if srv.puts.Load() != 2 || srv.gets.Load() != 0 || srv.heads.Load() != 0 {
			t.Fatalf("post-conflict PUT/GET/HEAD=%d/%d/%d, want 2/0/0", srv.puts.Load(), srv.gets.Load(), srv.heads.Load())
		}
	})

	t.Run("peer_partial_advance_retries_optimistically_without_lock", func(t *testing.T) {
		ctx := t.Context()
		srv := newS3TestServer(t)
		b := srv.bucket(t, "ha")
		m, err := NewAppendOnlyManager(b, "ha", 1)
		if err != nil {
			t.Fatal(err)
		}
		peer, err := NewAppendOnlyManager(b, "ha", 1)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		defer peer.Close()
		rawSrc, err := newArchiveMemorySource(4, 128)
		if err != nil {
			t.Fatal(err)
		}
		src := &testWindowSource{source: rawSrc, tip: 1}
		if err := m.SyncThrough(ctx, src, 1); err != nil {
			t.Fatal(err)
		}
		if err := peer.Load(ctx); err != nil {
			t.Fatal(err)
		}
		src.setTip(2)
		if err := peer.SyncThrough(ctx, src, 2); err != nil {
			t.Fatal(err)
		}
		src.setTip(3)
		srv.resetCounts()
		if err := m.SyncThrough(ctx, src, 3); err != nil {
			t.Fatalf("optimistic conflict retry sync: %v", err)
		}
		if m.Tip() != 3 || srv.lockPuts.Load() != 0 {
			t.Fatalf("tip=%d lockPuts=%d, want tip=3 and 0 PUBLISH_LOCK puts on single CAS conflict", m.Tip(), srv.lockPuts.Load())
		}
		// Next steady-state flush returns to 2 PUTs, 0 GET/HEADs.
		src.setTip(4)
		srv.resetCounts()
		if err := m.SyncThrough(ctx, src, 4); err != nil {
			t.Fatal(err)
		}
		if srv.puts.Load() != 2 || srv.gets.Load() != 0 || srv.heads.Load() != 0 {
			t.Fatalf("post-retry PUT/GET/HEAD=%d/%d/%d, want 2/0/0", srv.puts.Load(), srv.gets.Load(), srv.heads.Load())
		}
	})

	t.Run("sealed_on_conflict", func(t *testing.T) {
		ctx := t.Context()
		srv := newS3TestServer(t)
		b := srv.bucket(t, "ha")
		m, err := NewAppendOnlyManager(b, "ha", 1)
		if err != nil {
			t.Fatal(err)
		}
		sealer, err := NewAppendOnlyManager(b, "ha", 1)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		defer sealer.Close()
		rawSrc, err := newArchiveMemorySource(2, 128)
		if err != nil {
			t.Fatal(err)
		}
		src := &testWindowSource{source: rawSrc, tip: 1}
		if err := m.SyncThrough(ctx, src, 1); err != nil {
			t.Fatal(err)
		}
		if err := sealer.SealForRecovery(ctx, "seal-op"); err != nil {
			t.Fatal(err)
		}
		src.setTip(2)
		if err := m.SyncThrough(ctx, src, 2); !errors.Is(err, ErrArchiveSealed) {
			t.Fatalf("post-seal SyncThrough = %v, want ErrArchiveSealed", err)
		}
	})
}

func TestAppendOnlyNonInlineMissingLocalStateFallback(t *testing.T) {
	t.Run("after_trim_requires_load_then_resumes_cas_first", func(t *testing.T) {
		ctx := t.Context()
		srv := newS3TestServer(t)
		b := srv.bucket(t, "ha")
		wal, err := qlog.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		defer wal.Close()
		core, err := quepaxa.New(quepaxa.Config{
			NodeID:  "n1",
			Cluster: quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{{ID: "n1"}}},
			WAL:     wal,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := core.Propose(ctx, []byte("slot-1")); err != nil {
			t.Fatal(err)
		}
		prefix, ok := core.PrefixHash(1)
		if !ok {
			t.Fatal("missing prefix")
		}
		seal := quepaxa.CheckpointSeal{ConfigID: 1, Index: 1, RootHash: [32]byte{1}, StateHash: [32]byte{2}, PrefixHash: prefix, NextLeaderOrder: []quepaxa.NodeID{"n1"}}
		core.SetCheckpointValidator(func(context.Context, quepaxa.CheckpointSeal) error { return nil })
		if err := core.PrepareCheckpoint(ctx, seal); err != nil {
			t.Fatal(err)
		}
		sealVal, err := quepaxa.EncodeCheckpointSeal(seal)
		if err != nil {
			t.Fatal(err)
		}
		sealSlot, _, err := core.Propose(ctx, sealVal)
		if err != nil {
			t.Fatal(err)
		}
		decision, ok := core.CertifiedValue(sealSlot)
		if !ok {
			t.Fatal("missing checkpoint decision")
		}
		m, err := NewAppendOnlyManager(b, "ha", 1)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		if err := m.SyncThrough(ctx, core, core.Tip()); err != nil {
			t.Fatal(err)
		}
		if err := m.TrimThrough(ctx, quepaxa.SealedCheckpoint{CheckpointSeal: seal, DecisionSlot: sealSlot}, decision); err != nil {
			t.Fatal(err)
		}
		if m.chainChecked {
			t.Fatal("expected TrimThrough to clear chainChecked")
		}
		if _, _, err := core.Propose(ctx, []byte("after-trim-1")); err != nil {
			t.Fatal(err)
		}
		srv.resetCounts()
		if err := m.SyncThrough(ctx, core, core.Tip()); err != nil {
			t.Fatal(err)
		}
		// Must have run Load/ensurePublicationLockFree before publishing.
		if srv.heads.Load() == 0 {
			t.Fatal("expected Load/PUBLISH_LOCK check after TrimThrough cleared chainChecked")
		}
		// Next steady-state flush uses 2 PUTs, 0 GET/HEADs again.
		if _, _, err := core.Propose(ctx, []byte("after-trim-2")); err != nil {
			t.Fatal(err)
		}
		srv.resetCounts()
		if err := m.SyncThrough(ctx, core, core.Tip()); err != nil {
			t.Fatal(err)
		}
		if srv.puts.Load() != 2 || srv.gets.Load() != 0 || srv.heads.Load() != 0 {
			t.Fatalf("post-trim steady-state PUT/GET/HEAD=%d/%d/%d, want 2/0/0", srv.puts.Load(), srv.gets.Load(), srv.heads.Load())
		}
	})

	t.Run("divergent_prefix_fails_before_any_upload", func(t *testing.T) {
		ctx := t.Context()
		srv := newS3TestServer(t)
		b := srv.bucket(t, "ha")
		m, err := NewAppendOnlyManager(b, "ha", 1)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		rawSrc, err := newArchiveMemorySource(2, 64)
		if err != nil {
			t.Fatal(err)
		}
		src := &testWindowSource{source: rawSrc, tip: 1}
		if err := m.SyncThrough(ctx, src, 1); err != nil {
			t.Fatal(err)
		}
		other, err := newArchiveMemorySource(2, 96)
		if err != nil {
			t.Fatal(err)
		}
		srv.resetCounts()
		if err := m.SyncThrough(ctx, other, 2); err == nil || !strings.Contains(err.Error(), "archive prefix mismatch") {
			t.Fatalf("divergent source = %v, want prefix mismatch", err)
		}
		if srv.puts.Load() != 0 {
			t.Fatalf("divergent source performed %d PUTs, want 0", srv.puts.Load())
		}
	})
}

func TestNonAppendOnlyNonInlineStillChecksPublishLock(t *testing.T) {
	ctx := t.Context()
	srv := newS3TestServer(t)
	b := srv.bucket(t, "local")
	m := NewManager(b, "local", 1)
	defer m.Close()
	rawSrc, err := newArchiveMemorySource(3, 128)
	if err != nil {
		t.Fatal(err)
	}
	src := &testWindowSource{source: rawSrc, tip: 1}
	if err := m.SyncThrough(ctx, src, 1); err != nil {
		t.Fatal(err)
	}

	// Steady-state flush on non-append-only non-inline must still check PUBLISH_LOCK + Load.
	src.setTip(2)
	srv.resetCounts()
	if err := m.SyncThrough(ctx, src, 2); err != nil {
		t.Fatal(err)
	}
	if srv.lockHeads.Load() == 0 || srv.headHeads.Load() == 0 {
		t.Fatalf("non-append-only skipped lock/head checks: lockHeads=%d headHeads=%d", srv.lockHeads.Load(), srv.headHeads.Load())
	}

	// Active PUBLISH_LOCK (e.g. Cleanup or TrimThrough) must block non-append-only sync.
	holder := NewManager(b, "local", 1)
	defer holder.Close()
	lease, err := holder.acquireArchiveLock(ctx, holder.publicationLockKey(), "cleanup-holder", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.releaseArchiveLock(context.Background(), holder.publicationLockKey(), lease) }()

	src.setTip(3)
	srv.resetCounts()
	waitCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	if err := m.SyncThrough(waitCtx, src, 3); !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrArchiveBusy) {
		t.Fatalf("non-append-only sync proceeded while PUBLISH_LOCK held: %v", err)
	}
	if srv.puts.Load() != 0 {
		t.Fatalf("non-append-only uploaded %d objects while PUBLISH_LOCK held", srv.puts.Load())
	}
}

func BenchmarkAppendOnlyNonInlineS3Flush(b *testing.B) {
	ctx := b.Context()
	srv := newS3TestServer(b)
	bucket := srv.bucket(b, "ha")
	m, err := NewAppendOnlyManager(bucket, "ha", 1)
	if err != nil {
		b.Fatal(err)
	}
	defer m.Close()

	rawSrc, err := newArchiveMemorySource(b.N+1, 512)
	if err != nil {
		b.Fatal(err)
	}
	src := &testWindowSource{source: rawSrc, tip: 1}
	if err := m.SyncThrough(ctx, src, 1); err != nil {
		b.Fatal(err)
	}
	srv.resetCounts()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		slot := quepaxa.Slot(i + 2)
		src.setTip(slot)
		if err := m.SyncThrough(ctx, src, slot); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if b.N > 0 {
		b.ReportMetric(float64(srv.puts.Load())/float64(b.N), "PUT/op")
		b.ReportMetric(float64(srv.gets.Load())/float64(b.N), "GET/op")
		b.ReportMetric(float64(srv.heads.Load())/float64(b.N), "HEAD/op")
	}
}
