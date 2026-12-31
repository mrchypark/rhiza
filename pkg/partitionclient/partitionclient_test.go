package partitionclient

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mrchypark/rhiza/pkg/network"
)

type stubServiceGetter struct {
	payload map[string]any
	err     error
}

func (s stubServiceGetter) Get(_ context.Context, _ string, out any) error {
	if s.err != nil {
		return s.err
	}
	b, err := json.Marshal(s.payload)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, out)
}

func TestNewLearnerAndNativeKey(t *testing.T) {
	if _, err := NewLearner("A", "items", nil); err == nil {
		t.Fatal("expected error for nil source")
	}
	k, err := NativeKey("tenant-a", "user-1")
	if err != nil || k != "rhiza:kv1:dGVuYW50LWE:user-1" {
		t.Fatalf("NativeKey encoding changed: (%q, %v)", k, err)
	}
}

func TestNewGuardedLearnerValidation(t *testing.T) {
	_, err := NewGuardedLearner("A", "items", GuardConfig{
		Kubernetes: stubServiceGetter{},
		Namespace:  "default",
		Endpoint:   "http://rhiza-sql:8080/partition",
		Token:      "tok",
		ServiceUID: "svc-1",
		SourceUID:  "src-1",
		Durability: "async",
	})
	if err == nil {
		t.Fatal("expected async consent error")
	}
	_, err = NewGuardedLearner("A", "items", GuardConfig{
		Kubernetes: stubServiceGetter{err: errors.New("boom")},
		Namespace:  "BAD_NS",
		Endpoint:   "http://rhiza-sql:8080/partition",
		Token:      "tok",
		ServiceUID: "svc-1",
		SourceUID:  "src-1",
	})
	if err == nil {
		t.Fatal("expected invalid namespace error")
	}
}

func TestLearnerSharesNetworkQueryContract(t *testing.T) {
	var _ func(*Learner, context.Context, network.QueryRequest) (network.QueryResponse, error) = (*Learner).Query
	if ErrNotReady != network.ErrNotReady || ErrInvalidRequest != network.ErrInvalidRequest {
		t.Fatal("learner and server must share query errors")
	}
}

func TestPartitionClientExcludesCloudAndOperatorDeps(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", ".").Output()
	if err != nil {
		t.Fatalf("go list -deps: %v", err)
	}
	forbidden := []string{
		"github.com/quic-go/",
		"pkg/network",
		"pkg/materializer",
		"internal/objstore",
		"pkg/operator",
		"pkg/managedsql",
		"pkg/node",
		"aws-sdk-go-v2",
		"cloud.google.com/go",
		"azure-sdk-for-go",
		"google.golang.org/grpc",
		"apache/arrow-go",
	}
	deps := string(out)
	for _, f := range forbidden {
		if strings.Contains(deps, f) {
			t.Fatalf("pkg/partitionclient unexpectedly depends on %q", f)
		}
	}
}

func TestLearnerDataDirFileBackedSQLAndCleanup(t *testing.T) {
	dir := t.TempDir()
	slot := uint64(1)
	src := func(context.Context) (Snapshot, error) {
		val := "v1"
		if slot == 2 {
			val = "v2"
		}
		return Snapshot{
			SourceID:  "src-1",
			Partition: "A",
			Table:     "items",
			Slot:      slot,
			Columns:   []string{"partition_id", "key", "value"},
			Rows:      [][]any{{"A", "k1", []byte(val)}},
		}, nil
	}
	l, err := NewLearner("A", "items", src)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.SetDataDir(dir); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := l.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	resp, err := l.Query(ctx, network.QueryRequest{SQL: "SELECT value FROM items WHERE key='k1'", Consistency: "local"})
	if err != nil || len(resp.Rows) != 1 || string(resp.Rows[0][0].([]byte)) != "v1" {
		t.Fatalf("v1 query = (%+v, %v)", resp, err)
	}
	matches, err := filepath.Glob(filepath.Join(dir, "partition-view-*.db"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("expected 1 view db file in %s, got %v (err=%v)", dir, matches, err)
	}
	firstFile := matches[0]

	// SetIndexes must clean up the previous file-backed view DB before rebuilding.
	if err := l.SetIndexes(IndexSpec{Name: "idx_items_key", Columns: []string{"key"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(firstFile); !os.IsNotExist(err) {
		t.Fatalf("expected old view file %s to be deleted on SetIndexes, stat err=%v", firstFile, err)
	}
	resp, err = l.Query(ctx, network.QueryRequest{SQL: "SELECT value FROM items WHERE key='k1'", Consistency: "local"})
	if err != nil || len(resp.Rows) != 1 || string(resp.Rows[0][0].([]byte)) != "v1" {
		t.Fatalf("post-SetIndexes query = (%+v, %v)", resp, err)
	}
	matches, err = filepath.Glob(filepath.Join(dir, "partition-view-*.db"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("expected 1 view db file after SetIndexes rebuild, got %v (err=%v)", matches, err)
	}
	firstFile = matches[0]

	// Second sync swaps the view and must delete the old file.
	slot = 2
	if err := l.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(firstFile); !os.IsNotExist(err) {
		t.Fatalf("expected old view file %s to be deleted, stat err=%v", firstFile, err)
	}
	resp, err = l.Query(ctx, network.QueryRequest{SQL: "SELECT value FROM items WHERE key='k1'", Consistency: "local"})
	if err != nil || len(resp.Rows) != 1 || string(resp.Rows[0][0].([]byte)) != "v2" {
		t.Fatalf("v2 query = (%+v, %v)", resp, err)
	}

	// Close must delete the active view file.
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("expected empty data dir after Close, got %v (err=%v)", entries, err)
	}

	// SetDataDir("") reverts to :memory:.
	slot = 1
	l2, err := NewLearner("A", "items", src)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if err := l2.SetDataDir(dir); err != nil {
		t.Fatal(err)
	}
	if err := l2.SetDataDir(""); err != nil {
		t.Fatal(err)
	}
	if err := l2.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := l2.Query(ctx, network.QueryRequest{SQL: "SELECT value FROM items WHERE key='k1'", Consistency: "local"}); err != nil {
		t.Fatal(err)
	}
	entries, err = os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("expected no files when reverted to :memory:, got %v (err=%v)", entries, err)
	}
}

func TestLearnerSetDataDirValidationAndReset(t *testing.T) {
	ctx := t.Context()
	src := func(context.Context) (Snapshot, error) {
		return Snapshot{
			SourceID:  "src-1",
			Partition: "A",
			Table:     "items",
			Slot:      1,
			Columns:   []string{"partition_id", "key", "value"},
			Rows:      [][]any{{"A", "k1", []byte("v1")}},
		}, nil
	}
	l, err := NewLearner("A", "items", src)
	if err != nil {
		t.Fatal(err)
	}

	// Whitespace-only directory must be rejected.
	if err := l.SetDataDir("   "); err == nil {
		t.Fatal("expected error for whitespace-only data dir")
	}

	// Switching directories resets the already-open DB and deletes the old file.
	dir1 := t.TempDir()
	dir2 := t.TempDir()
	if err := l.SetDataDir(dir1); err != nil {
		t.Fatal(err)
	}
	if err := l.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Query(ctx, network.QueryRequest{SQL: "SELECT value FROM items WHERE key='k1'", Consistency: "local"}); err != nil {
		t.Fatal(err)
	}
	if matches, err := filepath.Glob(filepath.Join(dir1, "partition-view-*.db")); err != nil || len(matches) != 1 {
		t.Fatalf("expected 1 db file in dir1, got %v (err=%v)", matches, err)
	}
	if err := l.SetDataDir(dir2); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(dir1); err != nil || len(entries) != 0 {
		t.Fatalf("expected dir1 empty after switching to dir2, got %v (err=%v)", entries, err)
	}
	if _, err := l.Query(ctx, network.QueryRequest{SQL: "SELECT value FROM items WHERE key='k1'", Consistency: "local"}); err != nil {
		t.Fatal(err)
	}
	if matches, err := filepath.Glob(filepath.Join(dir2, "partition-view-*.db")); err != nil || len(matches) != 1 {
		t.Fatalf("expected 1 db file in dir2, got %v (err=%v)", matches, err)
	}

	// Reverting to "" resets the open DB and removes the file in dir2.
	if err := l.SetDataDir(""); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(dir2); err != nil || len(entries) != 0 {
		t.Fatalf("expected dir2 empty after reverting to :memory:, got %v (err=%v)", entries, err)
	}

	// Read-only directory must fail fast when not running as root.
	if os.Geteuid() != 0 {
		roDir := filepath.Join(t.TempDir(), "readonly")
		if err := os.Mkdir(roDir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(roDir, 0o700) })
		if err := l.SetDataDir(roDir); err == nil {
			t.Fatal("expected error for read-only data dir")
		}
	}

	// Calling SetDataDir after Close must return network.ErrNotReady without creating directories.
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	nonExistent := filepath.Join(t.TempDir(), "should-not-exist")
	if err := l.SetDataDir(nonExistent); !errors.Is(err, network.ErrNotReady) {
		t.Fatalf("SetDataDir after Close = %v, want %v", err, network.ErrNotReady)
	}
	if _, err := os.Stat(nonExistent); !os.IsNotExist(err) {
		t.Fatalf("expected %s not to be created after Close, stat err=%v", nonExistent, err)
	}
	if err := l.SetDataDir(dir1); !errors.Is(err, network.ErrNotReady) {
		t.Fatalf("SetDataDir after Close = %v, want %v", err, network.ErrNotReady)
	}
	if entries, err := os.ReadDir(dir1); err != nil || len(entries) != 0 {
		t.Fatalf("expected dir1 empty after rejected SetDataDir, got %v (err=%v)", entries, err)
	}
}

func TestRemoveDBFilesIncludesJournal(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "partition-view-test.db")
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		if err := os.WriteFile(base+suffix, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := removeDBFiles(base); err != nil {
		t.Fatalf("removeDBFiles: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("expected empty dir after removeDBFiles, got %v (err=%v)", entries, err)
	}
}

func TestLearnerDataDirConcurrentRace(t *testing.T) {
	dir1 := t.TempDir()
	dir2 := t.TempDir()
	var slot atomic.Uint64
	slot.Store(1)
	src := func(context.Context) (Snapshot, error) {
		s := slot.Load()
		return Snapshot{
			SourceID:  "src-1",
			Partition: "A",
			Table:     "items",
			Slot:      s,
			Columns:   []string{"partition_id", "key", "value"},
			Rows:      [][]any{{"A", "k1", []byte("v")}},
		}, nil
	}
	l, err := NewLearner("A", "items", src)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.SetDataDir(dir1); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := l.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	var mutatorsWG, readerWG sync.WaitGroup
	stop := make(chan struct{})

	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = l.Query(ctx, network.QueryRequest{SQL: "SELECT value FROM items WHERE key='k1'", Consistency: "local"})
			}
		}
	}()
	mutatorsWG.Add(3)
	go func() {
		defer mutatorsWG.Done()
		for i := uint64(2); i < 20; i++ {
			slot.Store(i)
			_ = l.Sync(ctx)
		}
	}()
	go func() {
		defer mutatorsWG.Done()
		for i := 0; i < 10; i++ {
			if i%2 == 0 {
				_ = l.SetDataDir(dir2)
			} else {
				_ = l.SetDataDir(dir1)
			}
		}
	}()
	go func() {
		defer mutatorsWG.Done()
		for i := 0; i < 10; i++ {
			if i%2 == 0 {
				_ = l.SetIndexes(IndexSpec{Name: "idx_items_key", Columns: []string{"key"}})
			} else {
				_ = l.SetIndexes()
			}
		}
	}()

	mutatorsWG.Wait()
	close(stop)
	readerWG.Wait()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{dir1, dir2} {
		entries, err := os.ReadDir(d)
		if err != nil || len(entries) != 0 {
			t.Fatalf("expected %s empty after Close, got %v (err=%v)", d, entries, err)
		}
	}
}
