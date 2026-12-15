package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/ncruces/go-sqlite3/driver"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/providers/filesystem"
)

const baseline = "04a6006e9c29cf9a652397f209896e79984ce344"

type fixture struct {
	Identity  recovery.PreparedStartupIdentity
	Bootstrap quepaxa.Cluster
	Prefix    string
	Tip       uint64
	Window    uint64
}

type observedBucket struct {
	objstore.Bucket
	reads, writes atomic.Int64
}

func (b *observedBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	b.reads.Add(1)
	return b.Bucket.Get(ctx, name)
}
func (b *observedBucket) GetRange(ctx context.Context, name string, off, length int64) (io.ReadCloser, error) {
	b.reads.Add(1)
	return b.Bucket.GetRange(ctx, name, off, length)
}
func (b *observedBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	b.reads.Add(1)
	return b.Bucket.Attributes(ctx, name)
}
func (b *observedBucket) Exists(ctx context.Context, name string) (bool, error) {
	b.reads.Add(1)
	return b.Bucket.Exists(ctx, name)
}
func (b *observedBucket) Iter(ctx context.Context, dir string, f func(string) error, options ...objstore.IterOption) error {
	b.reads.Add(1)
	return b.Bucket.Iter(ctx, dir, f, options...)
}
func (b *observedBucket) IterWithAttributes(ctx context.Context, dir string, f func(objstore.IterObjectAttributes) error, options ...objstore.IterOption) error {
	b.reads.Add(1)
	return b.Bucket.IterWithAttributes(ctx, dir, f, options...)
}
func (b *observedBucket) Upload(context.Context, string, io.Reader, ...objstore.ObjectUploadOption) error {
	b.writes.Add(1)
	return errors.New("qualification source is read-only")
}
func (b *observedBucket) Delete(context.Context, string) error {
	b.writes.Add(1)
	return errors.New("qualification source is read-only")
}

func inspect(path string) (policy string, window, tip, rows uint64, err error) {
	db, err := driver.Open("file:" + filepath.ToSlash(path) + "?mode=ro&immutable=1")
	if err != nil {
		return "", 0, 0, 0, err
	}
	defer db.Close()
	err = db.QueryRow(`SELECT (SELECT value FROM _rhiza_meta WHERE key='sql_execution_policy'),(SELECT value FROM _rhiza_meta WHERE key='sql_idempotency_window'),(SELECT value FROM _rhiza_meta WHERE key='applied_slot'),(SELECT COUNT(*) FROM records)`).Scan(&policy, &window, &tip, &rows)
	return
}

func run() error {
	if len(os.Args) != 3 || (os.Args[2] != "v037" && os.Args[2] != "candidate") {
		return errors.New("expected owned fixture directory and v037 or candidate")
	}
	root, exporter := os.Args[1], os.Args[2]
	raw, err := os.ReadFile(filepath.Join(root, "fixture.json"))
	if err != nil {
		return err
	}
	var f fixture
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&f); err != nil {
		return err
	}
	if f.Window != 1024 || f.Tip == 0 {
		return errors.New("unexpected counterexample fixture")
	}
	sourcePolicy, sourceWindow, sourceTip, sourceRows, err := inspect(filepath.Join(root, "handoff-v2", "sqlite.db"))
	if err != nil || sourcePolicy != "8" || sourceWindow != f.Window || sourceTip != f.Tip || sourceRows != 1 {
		return fmt.Errorf("invalid actual mixed source: policy=%s window=%d tip=%d rows=%d error=%v", sourcePolicy, sourceWindow, sourceTip, sourceRows, err)
	}
	bucket, err := filesystem.NewBucket(filepath.Join(root, "bucket"))
	if err != nil {
		return err
	}
	defer bucket.Close()
	observed := &observedBucket{Bucket: bucket}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	v1Target := filepath.Join(root, "old-v1-target")
	// This is the real baseline public loader, linked through the launcher's
	// exact git-archive replacement. No copied decoder or new facade is used.
	prepared, err := recovery.LoadPreparedStartup(ctx, observed, f.Prefix, 1, f.Bootstrap, filepath.Join(root, "handoff-v1"), v1Target, f.Identity)
	v1Reads := observed.reads.Load()
	var policy, rejection string
	var window uint64
	var archiveReads int64
	if exporter == "v037" {
		if err != nil || prepared == nil {
			return fmt.Errorf("baseline Version1 counterexample did not reconstruct: %v", err)
		}
		var tip, rows uint64
		policy, window, tip, rows, err = inspect(filepath.Join(prepared.Directory(), "sqlite.db"))
		if err != nil || policy != "7" || window != 65536 || tip != f.Tip || rows != 1 || v1Reads == 0 || observed.writes.Load() != 0 {
			return fmt.Errorf("baseline counterexample invalid: policy=%s window=%d tip=%d rows=%d reads=%d writes=%d error=%v", policy, window, tip, rows, v1Reads, observed.writes.Load(), err)
		}
	} else {
		// The old loader substitutes the captured HEAD from completed.json.
		// It must reject that header before fetching any immutable object.
		const invalidHead = "invalid archive head header"
		if prepared != nil || err == nil || err.Error() != invalidHead || v1Reads != 0 || observed.writes.Load() != 0 {
			return fmt.Errorf("candidate Version1 guard failed: reads=%d writes=%d error=%v", v1Reads, observed.writes.Load(), err)
		}
		if _, err := os.Lstat(v1Target); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("candidate Version1 created a target: %v", err)
		}
		rejection = invalidHead
		// Separately prove the same rejection after actual bucket reads.
		view, err := recovery.OpenReadOnlyView(ctx, observed, f.Prefix, 1, f.Bootstrap)
		if view != nil || err == nil || err.Error() != invalidHead || observed.reads.Load() == 0 || observed.writes.Load() != 0 {
			return fmt.Errorf("candidate live HEAD guard failed: reads=%d writes=%d error=%v", observed.reads.Load(), observed.writes.Load(), err)
		}
		archiveReads = observed.reads.Load()
	}
	observed.reads.Store(0)
	v2Target := filepath.Join(root, "old-v2-target")
	prepared, err = recovery.LoadPreparedStartup(ctx, observed, f.Prefix, 1, f.Bootstrap, filepath.Join(root, "handoff-v2"), v2Target, f.Identity)
	if prepared != nil || err == nil || err.Error() != "preparation identity mismatch" || observed.reads.Load() != 0 || observed.writes.Load() != 0 {
		return fmt.Errorf("baseline Version2 guard failed: reads=%d writes=%d error=%v", observed.reads.Load(), observed.writes.Load(), err)
	}
	if _, err := os.Lstat(v2Target); !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("Version2 created a target: %v", err)
	}
	manifest, err := os.ReadFile(filepath.Join(root, "handoff-v2", "completed.json"))
	if err != nil {
		return err
	}
	result := struct {
		Exporter       string `json:"exporter"`
		V1Rejection    string `json:"v1_rejection,omitempty"`
		V1TargetAbsent bool   `json:"v1_target_absent"`
		ArchiveReads   int64  `json:"live_archive_reads"`
		SourceWrites   int64  `json:"source_writes"`
		Baseline       string `json:"baseline"`
		SourcePolicy   string `json:"source_policy"`
		SourceWindow   uint64 `json:"source_window"`
		RebuiltPolicy  string `json:"v1_rebuilt_policy,omitempty"`
		RebuiltWindow  uint64 `json:"v1_rebuilt_window,omitempty"`
		Tip            uint64 `json:"tip"`
		V1SourceReads  int64  `json:"v1_source_reads"`
		V2SourceReads  int64  `json:"v2_source_reads"`
		V2TargetAbsent bool   `json:"v2_target_absent"`
		ManifestSHA    string `json:"manifest_sha256"`
	}{
		Exporter: exporter, Baseline: baseline, SourcePolicy: sourcePolicy, SourceWindow: sourceWindow,
		RebuiltPolicy: policy, RebuiltWindow: window, Tip: f.Tip, V1SourceReads: v1Reads,
		V1Rejection: rejection, V1TargetAbsent: exporter == "candidate", ArchiveReads: archiveReads,
		SourceWrites: observed.writes.Load(), V2SourceReads: observed.reads.Load(), V2TargetAbsent: true,
		ManifestSHA: fmt.Sprintf("%x", sha256.Sum256(manifest)),
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
