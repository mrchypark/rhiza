package partitionclient

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
	if err != nil || !strings.HasPrefix(k, "rhiza:kv1:") {
		t.Fatalf("NativeKey = (%q, %v), want rhiza:kv1: prefix", k, err)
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

func TestPartitionClientExcludesCloudAndOperatorDeps(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", ".").Output()
	if err != nil {
		t.Fatalf("go list -deps: %v", err)
	}
	forbidden := []string{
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
