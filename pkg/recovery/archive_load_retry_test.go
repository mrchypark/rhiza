package recovery

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/thanos-io/objstore"
)

// Hooks affect only the reader; the real writer uses the underlying bucket.
type archiveLoadHookBucket struct {
	objstore.Bucket
	gets         map[string]int
	onGet        func(string) error
	onAttributes func(string) error
}

func (b *archiveLoadHookBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	if strings.Contains(name, "/archive/blocks/") {
		b.gets[name]++
	}
	if b.onGet != nil {
		if err := b.onGet(name); err != nil {
			return nil, err
		}
	}
	return b.Bucket.Get(ctx, name)
}

func (b *archiveLoadHookBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	if b.onAttributes != nil {
		if err := b.onAttributes(name); err != nil {
			return objstore.ObjectAttributes{}, err
		}
	}
	return b.Bucket.Attributes(ctx, name)
}

func TestArchiveUnexpectedPublicationReadback(t *testing.T) {
	for _, action := range []string{"stable", "remote-advance", "local-advance", "block-error"} {
		t.Run(action, func(t *testing.T) {
			ctx, base, core, writer := newSealableArchive(t)
			defer writer.Close()
			appendOne := func() {
				t.Helper()
				if _, _, err := core.Propose(ctx, []byte(fmt.Sprint(core.Tip()+1))); err != nil {
					t.Fatal(err)
				}
				if err := writer.SyncThrough(ctx, core, core.Tip()); err != nil {
					t.Fatal(err)
				}
			}
			reader := NewManager(base, "cluster", 1)
			defer reader.Close()
			if err := reader.Load(ctx); err != nil {
				t.Fatal(err)
			}
			prior := reader.headCAS
			appendOne()
			expected := writer.head
			appendOne()

			b := &countingBucket{Bucket: base}
			hook := &archiveLoadHookBucket{Bucket: b, gets: map[string]int{}}
			reader.bucket = hook
			fault := errors.New("extent read failed")
			hook.onGet = func(name string) error {
				if !strings.Contains(name, "/archive/blocks/") {
					return nil
				}
				hook.onGet = nil
				switch action {
				case "remote-advance":
					appendOne()
				case "local-advance":
					// Simulate a concurrent refresh installing a newer local
					// version during chain validation.
					if err := reader.Load(ctx); err != nil {
						t.Fatal(err)
					}
				case "block-error":
					return fault
				}
				return nil
			}
			err := reader.installPublishedHead(ctx, expected, prior, publishedExtents{})
			if action == "block-error" {
				if !errors.Is(err, fault) || reader.Tip() != 1 {
					t.Fatalf("bad extent accepted: tip=%d err=%v", reader.Tip(), err)
				}
				return
			}
			if err != nil || reader.Tip() != writer.Tip() || !sameObjectVersion(reader.headCAS, writer.headCAS) {
				t.Fatalf("readback tip=%d want=%d err=%v", reader.Tip(), writer.Tip(), err)
			}
			if action == "remote-advance" {
				if len(hook.gets) != 3 || b.blockGets.Load() != 3 {
					t.Fatalf("remote retry: %d unique blocks, %d GETs; want 3 blocks read once each", len(hook.gets), b.blockGets.Load())
				}
			}
			// Two readback attributes, three from the concurrent load, one
			// final live check, then one reload after the local CAS mismatch.
			if action == "local-advance" && b.archiveHeads.Load() != 7 {
				t.Fatalf("local race: HEAD attributes=%d, want 7", b.archiveHeads.Load())
			}
			if action == "stable" {
				// One stable fallback readback plus final live check, no
				// duplicate GET or speculative publication.
				if g, a, blocks, p := b.archiveHeadGets.Load(), b.archiveHeads.Load(), b.blockGets.Load(), b.puts.Load(); g != 1 || a != 3 || blocks != 2 || p != 0 {
					t.Fatalf("HEAD GET/attrs, block GET, PUT = %d/%d/%d/%d, want 1/3/2/0", g, a, blocks, p)
				}
			}
		})
	}
}

func TestArchiveLoadRetriesHeadAppendWithoutRereadingExtents(t *testing.T) {
	ctx, bucket, core, writer := newSealableArchive(t)
	defer writer.Close()
	appendExtent := func() {
		t.Helper()
		if _, _, err := core.Propose(ctx, []byte(fmt.Sprintf("write-%d", core.Tip()+1))); err != nil {
			t.Fatal(err)
		}
		if err := writer.SyncThrough(ctx, core, core.Tip()); err != nil {
			t.Fatal(err)
		}
	}
	appendExtent()
	appendExtent()
	hook := &archiveLoadHookBucket{Bucket: bucket, gets: map[string]int{}}
	reader := NewManager(hook, "cluster", 1)
	defer reader.Close()
	blocks := 0
	hook.onGet = func(name string) error {
		if strings.Contains(name, "/archive/blocks/") {
			blocks++
			if blocks == 2 {
				// The stable HEAD and newest extent have already been read.
				if reader.Tip() != 0 {
					t.Fatal("partial head installed before retry")
				}
				appendExtent()
			}
		}
		return nil
	}
	if err := reader.Load(ctx); err != nil {
		t.Fatalf("load across append: %v", err)
	}
	if reader.Tip() != 4 {
		t.Fatalf("tip=%d, want 4", reader.Tip())
	}
	if len(hook.gets) != 4 {
		t.Fatalf("read %d distinct extents, want 4", len(hook.gets))
	}
	for name, count := range hook.gets {
		if count != 1 {
			t.Errorf("%s GETs=%d, want 1 across retries", name, count)
		}
	}
	gotVersion, ok := reader.HeadVersion()
	wantVersion, _ := writer.HeadVersion()
	if !ok || gotVersion != wantVersion {
		t.Fatal("reader did not install the final HEAD version")
	}
}

func TestArchiveLoadOverlappingSnapshots(t *testing.T) {
	ctx, bucket, core, writer := newSealableArchive(t)
	defer writer.Close()
	hook := &archiveLoadHookBucket{Bucket: bucket, gets: map[string]int{}}
	reader := NewManager(hook, "cluster", 1)
	defer reader.Close()
	if err := reader.Load(ctx); err != nil {
		t.Fatal(err)
	}
	old := reader.extents
	if len(old) != 1 || old[0].End != 1 {
		t.Fatal("expected one installed extent")
	}
	if _, _, err := core.Propose(ctx, []byte("second")); err != nil {
		t.Fatal(err)
	}
	if err := writer.SyncThrough(ctx, core, core.Tip()); err != nil {
		t.Fatal(err)
	}
	// Install a newer snapshot between the outer load's capture and first HEAD.
	hook.onAttributes = func(string) error {
		hook.onAttributes = nil
		return reader.Load(ctx)
	}
	if err := reader.loadLocked(ctx, make(map[extentObject]Extent)); !errors.Is(err, errArchiveStateChanged) {
		t.Fatalf("stale load returned %v, want retry", err)
	}
	version, ok := reader.HeadVersion()
	want, _ := writer.HeadVersion()
	if !ok || version != want || reader.Tip() != 2 || len(reader.extents) != 2 || old[0].End != 1 {
		t.Fatal("overlapping load changed the retained snapshot or lost the newer head")
	}
}

func TestArchiveLoadFailurePreservesInstalledState(t *testing.T) {
	for _, mode := range []string{"churn", "cancellation", "corruption", "first-head"} {
		t.Run(mode, func(t *testing.T) {
			ctx, bucket, core, writer := newSealableArchive(t)
			defer writer.Close()
			hook := &archiveLoadHookBucket{Bucket: bucket, gets: map[string]int{}}
			reader := NewManager(hook, "cluster", 1)
			defer reader.Close()
			if err := reader.Load(ctx); err != nil {
				t.Fatal(err)
			}
			oldHead := reader.head
			oldVersion, _ := reader.HeadVersion()
			oldExtentCount := len(reader.extents)
			appendExtent := func() {
				t.Helper()
				if _, _, err := core.Propose(ctx, []byte(fmt.Sprintf("write-%d", core.Tip()+1))); err != nil {
					t.Fatal(err)
				}
				if err := writer.SyncThrough(ctx, core, core.Tip()); err != nil {
					t.Fatal(err)
				}
			}
			appendExtent()
			appendExtent()
			loadCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			finalChecks := 0
			headAttributes := 0
			hook.onAttributes = func(name string) error {
				if strings.HasSuffix(name, "/archive/head.bin") {
					headAttributes++
					if headAttributes%3 == 0 {
						finalChecks++
						if reader.Tip() != 1 {
							t.Fatal("partial tip exposed during load")
						}
						appendExtent()
					}
				}
				return nil
			}
			if mode == "first-head" {
				hook.onAttributes = func(string) error { return io.ErrUnexpectedEOF }
			} else if mode != "churn" {
				hook.onAttributes = nil
				blocks := 0
				hook.onGet = func(name string) error {
					if strings.Contains(name, "/archive/blocks/") {
						blocks++
						if blocks == 2 {
							if mode == "cancellation" {
								cancel()
								return context.Canceled
							}
							if err := bucket.Upload(ctx, name, strings.NewReader("corrupt extent")); err != nil {
								t.Fatal(err)
							}
						}
					}
					return nil
				}
			}
			err := reader.Load(loadCtx)
			if mode == "first-head" && !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("first HEAD error = %v", err)
			}
			if err == nil {
				t.Fatal("unstable or invalid archive was accepted")
			}
			if mode == "churn" && (finalChecks != maxPublishRetries || !strings.Contains(err.Error(), "changed too often")) {
				t.Errorf("final checks=%d error=%v, want bounded retry exhaustion", finalChecks, err)
			}
			if mode == "cancellation" && !errors.Is(err, context.Canceled) {
				t.Errorf("error=%v, want cancellation", err)
			}
			version, ok := reader.HeadVersion()
			if reader.Tip() != 1 || !ok || version != oldVersion || !archiveHeadsEqual(reader.head, oldHead) || len(reader.extents) != oldExtentCount {
				t.Fatal("failed load published partial manager state")
			}
		})
	}
}
