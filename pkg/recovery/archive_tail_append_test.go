package recovery

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thanos-io/objstore"
)

func TestArchiveTailAppendDoesNotTrustOwnPublication(t *testing.T) {
	ctx, bucket, _, initial := newSealableArchive(t)
	defer initial.Close()
	reader := NewManager(bucket, "cluster", 1)
	defer reader.Close()
	if err := reader.Load(ctx); err != nil {
		t.Fatal(err)
	}
	// The source's second block is internally valid, but its first decision
	// differs from the one the reader has already validated.
	_, _, divergent, _, _ := newArchiveSyncAdmissionManagers(t)
	for _, value := range []string{"different first", "second"} {
		if _, _, err := divergent.Propose(ctx, []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	if err := reader.SyncThrough(ctx, divergent, 2); err != nil {
		t.Fatal(err)
	}
	if reader.extents[0].EndPrefix == reader.extents[1].StartPrefix {
		t.Fatal("fixture did not create a broken prefix")
	}
	// Simulate another publisher extending the second block correctly.
	if _, _, err := divergent.Propose(ctx, []byte("third")); err != nil {
		t.Fatal(err)
	}
	next := reader.head
	next.Generation++
	block, data, _, err := reader.buildExtent(divergent, 3, 3, next.TailHash, next.TailObject)
	if err != nil {
		t.Fatal(err)
	}
	if err := reader.uploadExtent(ctx, block.hash, data, next.Generation); err != nil {
		t.Fatal(err)
	}
	next.Tip, next.TailHash, next.TailObject = block.End, block.hash, next.Generation
	body, err := encodeHead(next)
	if err != nil {
		t.Fatal(err)
	}
	if err := bucket.Upload(ctx, reader.key("archive/head.bin"), bytes.NewReader(body), objstore.WithIfMatch(reader.headCAS)); err != nil {
		t.Fatal(err)
	}
	if err := reader.Load(ctx); err == nil || !strings.Contains(err.Error(), "invalid shared archive block chain") || reader.Tip() != 2 {
		t.Fatalf("trusted unvalidated publication: tip=%d err=%v", reader.Tip(), err)
	}
}

type appendCheckBarrier struct {
	objstore.Bucket
	arrived chan struct{}
	resume  chan struct{}
}

func (b *appendCheckBarrier) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	b.arrived <- struct{}{}
	select {
	case <-b.resume:
		return b.Bucket.Attributes(ctx, name)
	case <-ctx.Done():
		return objstore.ObjectAttributes{}, ctx.Err()
	}
}

func TestArchiveTailAppendConcurrentLoads(t *testing.T) {
	ctx, bucket, core, writer := newSealableArchive(t)
	defer writer.Close()
	reader := NewManager(bucket, "cluster", 1)
	defer reader.Close()
	if err := reader.Load(ctx); err != nil {
		t.Fatal(err)
	}
	reader.extents = slices.Grow(reader.extents, 4)
	first := &reader.extents[0]
	for i := range 3 {
		if _, _, err := core.Propose(ctx, []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
		if err := writer.SyncThrough(ctx, core, core.Tip()); err != nil {
			t.Fatal(err)
		}
	}
	// All readers start validation against the same local CAS and backing
	// array. Only one of them may write into its spare capacity.
	const readers = 8
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	barrier := &appendCheckBarrier{Bucket: bucket, arrived: make(chan struct{}, readers), resume: make(chan struct{})}
	reader.bucket = barrier
	oldCAS := reader.headCAS
	head := writer.head
	attrs, err := bucket.Attributes(ctx, writer.key("archive/head.bin"))
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan error, readers)
	for range readers {
		go func() {
			results <- reader.validateLoadedHead(ctx, make(map[extentObject]Extent), false, head, attrs, oldCAS)
		}()
	}
	for range readers {
		select {
		case <-barrier.arrived:
		case <-ctx.Done():
			t.Error("readers did not reach the final version check")
		}
	}
	close(barrier.resume)
	installed := 0
	for range readers {
		if err := <-results; err == nil {
			installed++
		} else if !errors.Is(err, errArchiveStateChanged) {
			t.Errorf("load: %v", err)
		}
	}
	if installed != 1 || len(reader.extents) != 4 || &reader.extents[0] != first || !archiveRefPrefixEqual(reader.extents, writer.extents) {
		t.Fatalf("installed=%d extents=%d; want one in-place append of three blocks", installed, len(reader.extents))
	}
}

func TestArchiveTailAppendRejectsBadJoin(t *testing.T) {
	ctx, bucket, core, writer := newSealableArchive(t)
	defer writer.Close()
	reader := NewManager(bucket, "cluster", 1)
	defer reader.Close()
	if err := reader.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := core.Propose(ctx, []byte("next")); err != nil {
		t.Fatal(err)
	}
	if err := writer.SyncThrough(ctx, core, core.Tip()); err != nil {
		t.Fatal(err)
	}
	head := writer.head
	attrs, err := bucket.Attributes(ctx, writer.key("archive/head.bin"))
	if err != nil {
		t.Fatal(err)
	}
	key := extentObject{hash: head.TailHash, id: head.TailObject}
	for _, field := range []string{"prefix", "hash", "object", "end"} {
		t.Run(field, func(t *testing.T) {
			// Inject an individually validated suffix reference, isolating
			// the chain checks that must still run at the reuse boundary.
			ref := writer.extents[1]
			switch field {
			case "prefix":
				ref.StartPrefix[0] ^= 1
			case "hash":
				ref.PreviousHash[0] ^= 1
			case "object":
				ref.PreviousObject++
			case "end":
				ref.Start++
			}
			verified := map[extentObject]Extent{key: ref}
			if err := reader.validateLoadedHead(ctx, verified, false, head, attrs, reader.headCAS); err == nil || reader.Tip() != 1 {
				t.Fatalf("accepted bad %s join: %v, tip=%d", field, err, reader.Tip())
			}
		})
	}
}

func TestArchiveTailAppendRechecksRemoteVersion(t *testing.T) {
	ctx, bucket, core, writer := newSealableArchive(t)
	defer writer.Close()
	hook := &archiveLoadHookBucket{Bucket: bucket, gets: make(map[string]int)}
	reader := NewManager(hook, "cluster", 1)
	defer reader.Close()
	if err := reader.Load(ctx); err != nil {
		t.Fatal(err)
	}
	appendOne := func() {
		t.Helper()
		if _, _, err := core.Propose(ctx, []byte{byte(core.Tip())}); err != nil {
			t.Fatal(err)
		}
		if err := writer.SyncThrough(ctx, core, core.Tip()); err != nil {
			t.Fatal(err)
		}
	}
	appendOne()
	hook.onGet = func(name string) error {
		if strings.Contains(name, "/archive/blocks/") {
			hook.onGet = nil
			appendOne()
		}
		return nil
	}
	if err := reader.loadLocked(ctx, make(map[extentObject]Extent)); !errors.Is(err, errArchiveStateChanged) || reader.Tip() != 1 {
		t.Fatalf("remote movement: err=%v tip=%d", err, reader.Tip())
	}
	if err := reader.Load(ctx); err != nil || reader.Tip() != core.Tip() {
		t.Fatalf("refresh: err=%v tip=%d", err, reader.Tip())
	}
}
