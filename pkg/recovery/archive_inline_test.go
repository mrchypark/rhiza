package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	objmetrics "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

func TestInlineArchivePublication(t *testing.T) {
	ctx := t.Context()
	b := &countingBucket{Bucket: objstore.NewInMemBucket()}
	defer b.Close()
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	cluster := quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{{ID: "n1"}}}
	core, err := quepaxa.New(quepaxa.Config{NodeID: "n1", Cluster: cluster, WAL: wal})
	if err != nil {
		t.Fatal(err)
	}
	reg := NewMembershipRecord("ha", cluster.Members, "before-ack")
	reg.ArchiveCodec = ArchiveCodecInlineS2
	if err := b.Upload(ctx, "ha/voters/membership.json", bytes.NewReader(mustJSON(reg))); err != nil {
		t.Fatal(err)
	}
	writer, err := NewAppendOnlyManager(b, "ha", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if err := writer.EnableArchiveInline(ctx); err != nil {
		t.Fatal(err)
	}
	rng := rand.NewChaCha8([32]byte{1})
	values := [][]byte{bytes.Repeat([]byte("a"), 500), make([]byte, 2300), make([]byte, 2300), make([]byte, 8192), []byte("tail"), []byte("replacement")}
	for _, value := range values[1:4] {
		if _, err := rng.Read(value); err != nil {
			t.Fatal(err)
		}
	}
	var snap *RecoverySnapshot
	var prefix *Extent
	var reader *Manager
	for i, value := range values {
		otherHeads := b.heads.Load() - b.archiveHeads.Load()
		slot, _, err := core.Propose(ctx, value)
		if err != nil {
			t.Fatal(err)
		}
		if err := writer.SyncThrough(ctx, core, slot); err != nil {
			t.Fatal(err)
		}
		if b.heads.Load()-b.archiveHeads.Load() != otherHeads || b.publicationLockPuts.Load() != 0 {
			t.Fatalf("unexpected out-of-band lock at %d", slot)
		}
		if got, want := b.blockPuts.Load(), []uint64{0, 1, 2, 4, 4, 4}[i]; got != want {
			t.Fatalf("slot %d: block PUTs=%d want %d", slot, got, want)
		}
		if i == 0 {
			snap, err = writer.BeginRecoverySnapshot(ctx, "reader", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Close(ctx)
		}
		cold := NewManager(b, "ha", 1)
		defer cold.Close()
		if err := cold.Load(ctx); err != nil {
			t.Fatal(err)
		}
		if !writer.chainChecked {
			t.Fatal("lost verified prefix after inline append")
		}
		if i == 4 {
			prefix, reader = &writer.extents[0], cold
		}
		if i == 5 {
			first := &reader.extents[0]
			errs := make(chan error, 8)
			for range cap(errs) {
				go func() { errs <- reader.Load(ctx) }()
			}
			for range cap(errs) {
				if err := <-errs; err != nil {
					t.Error(err)
				}
			}
			if prefix != &writer.extents[0] || first != &reader.extents[0] || reader.Tip() != slot {
				t.Fatal("inline replacement copied or lost the verified prefix")
			}
		}
		if !cold.head.InlineFormat || (len(cold.head.Inline) != 0) != (i != 3) {
			t.Fatalf("unexpected inline state at %d", slot)
		}
		if i == 1 || i == 2 {
			tail := cold.extents[len(cold.extents)-1]
			if size := len(cold.head.Inline); size <= 1024 || size > 4096 || tail.Start != slot {
				t.Fatalf("fresh tail at %d: start=%d size=%d", slot, tail.Start, size)
			}
		}
		if i == 5 && (len(cold.head.Inline) > 1024 || cold.extents[len(cold.extents)-1].Start != 5) {
			t.Fatal("small tail did not merge within the transfer target")
		}
		got, tip, err := cold.DecisionsFrom(ctx, 1, 10)
		if err != nil || tip != slot || len(got) != i+1 {
			t.Fatalf("cold tip=%d count=%d err=%v", tip, len(got), err)
		}
		for j, decision := range got {
			if !bytes.Equal(decision.Value, values[j]) {
				t.Fatalf("decision %d changed", j+1)
			}
		}
	}
	writer.cacheMu.Lock()
	clear(writer.cache)
	writer.cacheLRU = nil
	writer.cacheMu.Unlock()
	page, tip, err := snap.DecisionsFrom(ctx, 1, 5)
	if err != nil || tip != 1 || len(page) != 1 || !bytes.Equal(page[0].Value, values[0]) {
		t.Fatalf("old snapshot tip=%d count=%d err=%v", tip, len(page), err)
	}
	slot, _, err := core.Propose(ctx, []byte("forbidden"))
	if err != nil {
		t.Fatal(err)
	}
	legacy := NewManager(b, "ha", 1)
	defer legacy.Close()
	before := b.puts.Load()
	if err := legacy.SyncThrough(ctx, core, slot); err == nil || b.puts.Load() != before {
		t.Fatalf("legacy publication: err=%v puts=%d", err, b.puts.Load()-before)
	}
	if err := writer.SealForRecovery(ctx, "drill"); err != nil || b.puts.Load() != before+1 {
		t.Fatalf("managed seal: %v", err)
	}
	if err := writer.SealForRecovery(ctx, "drill"); err != nil || b.puts.Load() != before+1 {
		t.Fatalf("repeated managed seal: %v", err)
	}
}

func mergedSpillSource(t *testing.T) archiveBenchmarkSource {
	t.Helper()
	src := archiveBenchmarkSource{prefixes: make([][32]byte, 4)}
	rng := rand.NewChaCha8([32]byte{42})
	for slot := quepaxa.Slot(1); slot <= 3; slot++ {
		value := make([]byte, 500)
		if _, err := rng.Read(value); err != nil {
			t.Fatal(err)
		}
		d := localFixtureDecision(t, slot, value)
		src.decisions = append(src.decisions, d)
		src.prefixes[slot] = quepaxa.AdvancePrefixHash(src.prefixes[slot-1], slot, d.Hash)
	}
	return src
}

type mergedSpillCollisionBucket struct {
	objstore.Bucket
	beforeBlock func() error
	blockKey    string
	blockLost   bool
	headLost    bool
}

func (b *mergedSpillCollisionBucket) Upload(ctx context.Context, key string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	if strings.HasPrefix(key, "ha/archive/blocks/") {
		if b.blockKey != "" {
			return errors.New("unexpected second spill attempt")
		}
		b.blockKey = key
		// The caller has already revalidated its predecessor. Let another
		// publisher finish the identical spill before forwarding this PUT.
		if err := b.beforeBlock(); err != nil {
			return err
		}
	}
	err := b.Bucket.Upload(ctx, key, r, opts...)
	if err != nil && b.IsConditionNotMetErr(err) {
		switch key {
		case b.blockKey:
			b.blockLost = true
		case "ha/archive/head.bin":
			b.headLost = true
		}
	}
	return err
}

func TestInlineArchiveMergedSpillCollision(t *testing.T) {
	ctx := t.Context()
	b := objstore.NewInMemBucket()
	t.Cleanup(func() { b.Close() })
	src := mergedSpillSource(t)
	winner := inlineTestManager(t, b)
	if err := winner.syncNow(ctx, src, 1); err != nil {
		t.Fatal(err)
	}
	prior := winner.head.Generation
	gate := &mergedSpillCollisionBucket{Bucket: b, beforeBlock: func() error {
		return winner.syncNow(ctx, src, 2)
	}}
	loser := inlineTestManager(t, gate)
	if err := loser.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if err := loser.syncNow(ctx, src, 2); err != nil {
		t.Fatal(err)
	}
	head := winner.head
	if !gate.blockLost || !gate.headLost || gate.blockKey != winner.key(extentObjectKey(head.TailHash, head.TailObject)) {
		t.Fatalf("expected identical block and stale HEAD conflicts: block=%t head=%t", gate.blockLost, gate.headLost)
	}
	cold := inlineTestManager(t, b)
	if err := cold.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if head.Generation != prior+1 || head.TailObject != head.Generation || len(head.Inline) != 0 ||
		!archiveHeadsEqual(head, loser.head) || !archiveHeadsEqual(head, cold.head) {
		t.Fatal("publishers did not converge on the single winning external HEAD")
	}
	page, tip, err := cold.DecisionsFrom(ctx, 1, 3)
	if err != nil || tip != 2 || len(page) != 2 {
		t.Fatalf("cold tip=%d count=%d err=%v", tip, len(page), err)
	}
	for i, d := range page {
		if !bytes.Equal(d.Value, src.decisions[i].Value) || !bytes.Equal(d.Certificate, src.decisions[i].Certificate) {
			t.Fatalf("changed decision %d", i+1)
		}
	}
}

func TestInlineArchiveConflictVersionedGet(t *testing.T) {
	ctx := t.Context()
	b := objstore.NewInMemBucket()
	t.Cleanup(func() { b.Close() })
	src := mergedSpillSource(t)
	winner := inlineTestManager(t, b)
	if err := winner.syncNow(ctx, src, 1); err != nil {
		t.Fatal(err)
	}
	prior, err := encodeHead(winner.head)
	if err != nil {
		t.Fatal(err)
	}
	if err := winner.syncNow(ctx, src, 2); err != nil {
		t.Fatal(err)
	}
	current, err := encodeHead(winner.head)
	if err != nil {
		t.Fatal(err)
	}
	key := winner.key(extentObjectKey(winner.head.TailHash, winner.head.TailObject))
	block, err := winner.readObject(ctx, key, maxExtentSize)
	if err != nil {
		t.Fatal(err)
	}
	for _, missing := range []bool{false, true} {
		t.Run(fmt.Sprintf("missing=%t", missing), func(t *testing.T) {
			var heads, gets, blocks, conflicts atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				head := strings.HasSuffix(r.URL.Path, "/ha/archive/head.bin")
				if !head && !strings.HasSuffix(r.URL.Path, "/"+key) {
					http.Error(w, "unexpected key", http.StatusBadRequest)
					return
				}
				if r.Method == http.MethodPut {
					if head {
						conflicts.Add(1)
					}
					w.WriteHeader(http.StatusPreconditionFailed)
					fmt.Fprint(w, "<Error><Code>PreconditionFailed</Code></Error>")
					return
				}
				data, tag := block, "block"
				if head {
					data, tag = prior, "prior"
					if conflicts.Load() != 0 {
						data, tag = current, "current"
						if r.Method == http.MethodHead {
							heads.Add(1)
						} else {
							gets.Add(1)
						}
					}
				} else if blocks.Add(1) > 1 && missing {
					// Delete after the conditional block PUT was verified.
					w.WriteHeader(http.StatusNotFound)
					fmt.Fprint(w, "<Error><Code>NoSuchKey</Code></Error>")
					return
				}
				w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
				w.Header().Set("Content-Length", fmt.Sprint(len(data)))
				w.Header().Set("ETag", fmt.Sprintf("%q", tag))
				if r.Method == http.MethodGet {
					w.Write(data)
				}
			}))
			defer s.Close()
			store, err := objmetrics.NewBucketForNamespace(ctx, objmetrics.Config{
				Provider: objmetrics.ProviderS3, Endpoint: strings.TrimPrefix(s.URL, "http://"),
				Bucket: "archive-test", Region: "us-east-1", AccessKey: "test", SecretKey: "test-secret", Insecure: true,
			}, "ha")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { store.Close() })
			m := inlineTestManager(t, store)
			if err := m.Load(ctx); err != nil {
				t.Fatal(err)
			}
			err = m.syncNow(ctx, src, 2)
			if conflicts.Load() != 1 {
				t.Fatalf("HEAD conflicts=%d err=%v", conflicts.Load(), err)
			}
			if missing {
				if err == nil || m.Tip() != 1 || blocks.Load() < 2 {
					t.Fatalf("missing block: tip=%d blocks=%d err=%v", m.Tip(), blocks.Load(), err)
				}
			} else if err != nil || !archiveHeadsEqual(m.head, winner.head) || heads.Load() != 1 || gets.Load() != 1 || blocks.Load() != 2 {
				t.Fatalf("tip=%d HEAD/GET/blocks=%d/%d/%d err=%v", m.Tip(), heads.Load(), gets.Load(), blocks.Load(), err)
			}
		})
	}
}

func TestInlineArchiveMergedSpill(t *testing.T) {
	ctx := t.Context()
	b := &countingBucket{Bucket: objstore.NewInMemBucket()}
	t.Cleanup(func() { b.Close() })
	writer, peer := inlineTestManager(t, b), inlineTestManager(t, b)
	src := mergedSpillSource(t)
	if err := writer.syncNow(ctx, src, 1); err != nil {
		t.Fatal(err)
	}
	pin, err := writer.BeginRecoverySnapshot(ctx, "prior", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close(ctx)
	if err := peer.Load(ctx); err != nil {
		t.Fatal(err)
	}
	old := peer.head
	_, next, _, err := peer.buildExtent(src, 2, 2, old.TailHash, old.Generation+1)
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.syncNow(ctx, src, 2); err != nil {
		t.Fatal(err)
	}
	head := writer.head
	if len(head.Inline) != 0 || len(writer.extents) != 1 || head.TailObject != old.Generation+1 || b.blockPuts.Load() != 1 {
		t.Fatalf("expected one merged external block: inline=%d refs=%d object=%d puts=%d", len(head.Inline), len(writer.extents), head.TailObject, b.blockPuts.Load())
	}
	attrs, err := b.Attributes(ctx, writer.key(extentObjectKey(head.TailHash, head.TailObject)))
	if err != nil || attrs.Size <= inlineMergeTarget || attrs.Size >= int64(len(old.Inline)+len(next)) {
		t.Fatalf("merged=%d old=%d next=%d err=%v", attrs.Size, len(old.Inline), len(next), err)
	}
	// The stale competitor must recheck the generation before any block PUT.
	if err := peer.syncNow(ctx, src, 2); err != nil || peer.Tip() != 2 || b.blockPuts.Load() != 1 {
		t.Fatalf("peer tip=%d puts=%d err=%v", peer.Tip(), b.blockPuts.Load(), err)
	}
	reopened := inlineTestManager(t, b)
	if err := reopened.Load(ctx); err != nil || reopened.Tip() != 2 || len(reopened.extents) != 1 || reopened.extents[0].Start != 1 {
		t.Fatalf("merged reopen tip=%d refs=%d err=%v", reopened.Tip(), len(reopened.extents), err)
	}
	if err := peer.syncNow(ctx, src, 3); err != nil {
		t.Fatal(err)
	}
	gc := NewManager(b, "ha", 1)
	defer gc.Close()
	gc.inline.Store(true)
	gc.compression.Store(true)
	if err := gc.Cleanup(ctx, 0); err != nil {
		t.Fatal(err)
	}
	page, tip, err := pin.DecisionsFrom(ctx, 1, 3)
	if err != nil || tip != 1 || len(page) != 1 || !bytes.Equal(page[0].Value, src.decisions[0].Value) {
		t.Fatalf("prior snapshot tip=%d count=%d err=%v", tip, len(page), err)
	}
	cold := inlineTestManager(t, b)
	if err := cold.Load(ctx); err != nil {
		t.Fatal(err)
	}
	page, tip, err = cold.DecisionsFrom(ctx, 1, 3)
	if err != nil || tip != 3 || len(page) != 3 {
		t.Fatalf("cold tip=%d count=%d err=%v", tip, len(page), err)
	}
	for i, d := range page {
		if !bytes.Equal(d.Value, src.decisions[i].Value) || !bytes.Equal(d.Certificate, src.decisions[i].Certificate) {
			t.Fatalf("changed decision %d", i+1)
		}
	}
}

func TestInlineArchiveRejectsLegacyHead(t *testing.T) {
	b := objstore.NewInMemBucket()
	defer b.Close()
	legacy := NewManager(b, "ha", 1)
	defer legacy.Close()
	src, err := newArchiveMemorySource(1, 32)
	if err != nil {
		t.Fatal(err)
	}
	if err := legacy.SyncThrough(t.Context(), src, 1); err != nil {
		t.Fatal(err)
	}
	m := inlineTestManager(t, b)
	if err := m.Load(t.Context()); err == nil || m.Tip() != 0 {
		t.Fatalf("loaded legacy HEAD: tip=%d err=%v", m.Tip(), err)
	}
}

func inlineTestManager(t *testing.T, b objstore.Bucket) *Manager {
	t.Helper()
	m, err := NewAppendOnlyManager(b, "ha", 1)
	if err != nil {
		t.Fatal(err)
	}
	m.compression.Store(true)
	m.inline.Store(true)
	t.Cleanup(func() { m.Close() })
	return m
}

func TestInlineArchiveMaintenance(t *testing.T) {
	ctx := context.Background()
	b := &countingBucket{Bucket: objstore.NewInMemBucket()}
	defer b.Close()
	a, peer := inlineTestManager(t, b), inlineTestManager(t, b)
	src, err := newArchiveMemorySource(3, 32)
	if err != nil {
		t.Fatal(err)
	}
	key := a.publicationLockKey()
	if _, err := a.acquireArchiveLock(ctx, key, "owner", time.Minute); !errors.Is(err, ErrArchiveHeadMissing) {
		t.Fatalf("created placeholder HEAD: %v", err)
	}
	if err := a.InitializeFencedGeneration(ctx, 1, src.prefixes[1], [32]byte{1}); !errors.Is(err, errInlineGeneration) || b.puts.Load() != 0 {
		t.Fatalf("unsupported fenced initialization: %v", err)
	}
	if err := a.syncNow(ctx, src, 1); err != nil {
		t.Fatal(err)
	}
	if err := peer.Load(ctx); err != nil {
		t.Fatal(err)
	}
	stale, version := peer.head, peer.headCAS
	lock, err := a.acquireArchiveLock(ctx, key, "owner", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	optimistic := context.WithValue(ctx, optimisticSyncContextKey{}, true)
	if err := peer.publishHead(optimistic, stale, version); !b.IsConditionNotMetErr(err) {
		t.Fatalf("stale CAS: %v", err)
	}
	if err := peer.syncNow(ctx, src, 2); !errors.Is(err, ErrArchiveBusy) {
		t.Fatalf("busy append: %v", err)
	}
	if _, err := peer.acquireArchiveLock(ctx, key, "other", time.Minute); !errors.Is(err, ErrArchiveBusy) {
		t.Fatalf("second owner: %v", err)
	}
	wrong := *lock
	wrong.OwnerID = "other"
	if err := peer.releaseArchiveLock(ctx, key, &wrong); !errors.Is(err, ErrArchiveBusy) {
		t.Fatalf("foreign release: %v", err)
	}
	renewed, err := a.renewArchiveLock(ctx, key, lock, 2*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	failing := inlineTestManager(t, &failArchiveHeadBucket{Bucket: b})
	if err := failing.releaseArchiveLock(ctx, key, renewed); err == nil {
		t.Fatal("failed release reported success")
	}
	if err := peer.syncNow(ctx, src, 2); !errors.Is(err, ErrArchiveBusy) {
		t.Fatalf("lost lease after failed release: %v", err)
	}
	if err := a.releaseArchiveLock(ctx, key, renewed); err != nil {
		t.Fatal(err)
	}
	if err := peer.withPublicationLock(ctx, "owner", func(ctx context.Context) error {
		if err := a.releaseArchiveLock(ctx, key, lock); !errors.Is(err, ErrArchiveBusy) {
			t.Fatalf("stale generation release: %v", err)
		}
		if err := peer.Load(ctx); err != nil {
			return err
		}
		return peer.syncNowLocked(ctx, src, 2)
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.SyncThrough(ctx, src, 3); err != nil || b.publicationLockPuts.Load() != 0 {
		t.Fatalf("post-release append: %v lock puts=%d", err, b.publicationLockPuts.Load())
	}
}

func TestInlineTrimRetainsSmallerOriginal(t *testing.T) {
	// A short suffix below the compression minimum can exceed the entire
	// compressed original. The reference still starts at the new base+1.
	b := objstore.NewInMemBucket()
	t.Cleanup(func() { b.Close() })
	m := inlineTestManager(t, b)
	value := make([]byte, 72)
	tail := Extent{ConfigID: 1, Start: 1, End: 2}
	for slot := quepaxa.Slot(1); slot <= 2; slot++ {
		d := quepaxa.DecidedValue{Slot: slot, Value: value, Hash: sha256.Sum256(value), Certificate: []byte{1}}
		tail.Decisions = append(tail.Decisions, d)
		tail.EndPrefix = quepaxa.AdvancePrefixHash(tail.EndPrefix, slot, d.Hash)
	}
	raw, err := encodeExtent(tail)
	if err != nil {
		t.Fatal(err)
	}
	tail.inline, err = compressArchiveExtent(raw)
	if err != nil {
		t.Fatal(err)
	}
	tail.hash, tail.object = sha256.Sum256(tail.inline), 1
	ref := extentRef(tail)
	ref.Start, ref.StartPrefix = 2, extentPrefixes(tail)[1]
	head := archiveHead{InlineFormat: true, Inline: tail.inline, Generation: 2, Base: 1, BasePrefix: ref.StartPrefix, Tip: 2, TailHash: tail.hash, TailObject: 1}
	before := head
	got, err := m.trimInlineTail(&head, ref)
	if err != nil || !archiveHeadsEqual(before, head) || got.hash != ref.hash || got.Start != 2 || got.object != 1 {
		t.Fatalf("non-beneficial rewrite: %v", err)
	}
	head.BasePrefix[0] ^= 1
	if _, err := m.trimInlineTail(&head, ref); err == nil {
		t.Fatal("accepted mismatched trim prefix")
	}
}

type inlineTrimConflictBucket struct {
	*countingBucket
	conflicted bool
}

func (b *inlineTrimConflictBucket) Upload(ctx context.Context, key string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	if !b.conflicted && strings.HasSuffix(key, "/archive/head.bin") {
		data, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		r = bytes.NewReader(data)
		head, err := decodeHead(data)
		if err != nil {
			return err
		}
		if head.Base != 0 {
			// Change the live lease version after trim preparation, before CAS.
			current, err := b.Get(ctx, key)
			if err != nil {
				return err
			}
			body, err := io.ReadAll(current)
			if err = errors.Join(err, current.Close()); err != nil {
				return err
			}
			old, err := decodeHead(body)
			if err != nil {
				return err
			}
			old.Maintenance.LeaseUntilMS++
			renewed, err := encodeHead(old)
			if err != nil {
				return err
			}
			if err := b.countingBucket.Upload(ctx, key, bytes.NewReader(renewed), opts...); err != nil {
				return err
			}
			err = b.countingBucket.Upload(ctx, key, r, opts...)
			b.conflicted = b.IsConditionNotMetErr(err)
			return err
		}
	}
	return b.countingBucket.Upload(ctx, key, r, opts...)
}

func TestInlineArchiveTrimAndSnapshot(t *testing.T) {
	ctx, _, core, initial := newSealableArchive(t)
	defer initial.Close()
	b := &inlineTrimConflictBucket{countingBucket: &countingBucket{Bucket: objstore.NewInMemBucket()}}
	defer b.Close()
	m := inlineTestManager(t, b)
	prefix, ok := core.PrefixHash(1)
	if !ok {
		t.Fatal("missing prefix")
	}
	seal := quepaxa.CheckpointSeal{ConfigID: 1, Index: 1, RootHash: [32]byte{1}, StateHash: [32]byte{2}, PrefixHash: prefix, NextLeaderOrder: []quepaxa.NodeID{"n1"}}
	core.SetCheckpointValidator(func(context.Context, quepaxa.CheckpointSeal) error { return nil })
	if err := core.PrepareCheckpoint(ctx, seal); err != nil {
		t.Fatal(err)
	}
	value, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}
	slot, _, err := core.Propose(ctx, value)
	if err != nil {
		t.Fatal(err)
	}
	decision, ok := core.CertifiedValue(slot)
	if !ok {
		t.Fatal("missing checkpoint decision")
	}
	if err := m.SyncThrough(ctx, core, slot); err != nil {
		t.Fatal(err)
	}
	snapshot, err := m.BeginRecoverySnapshot(ctx, "reader", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint := quepaxa.SealedCheckpoint{CheckpointSeal: seal, DecisionSlot: slot}
	if err := m.TrimThrough(ctx, checkpoint, decision); !errors.Is(err, ErrActiveRecoveryPin) {
		t.Fatalf("pinned trim: %v", err)
	}
	oldTail := m.extents[0]
	before := bytes.Clone(oldTail.inline)
	page, _, err := snapshot.DecisionsFrom(ctx, 1, 2)
	if err != nil || len(page) != 2 {
		t.Fatalf("snapshot read: %d %v", len(page), err)
	}
	if err := snapshot.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.TrimThrough(ctx, checkpoint, decision); err != nil {
		t.Fatal(err)
	}
	cold := inlineTestManager(t, b)
	if err := cold.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if !b.conflicted || b.blockPuts.Load() != 0 || b.blockGets.Load() != 0 || len(cold.head.Inline) == 0 || len(cold.head.Inline) >= len(before) {
		t.Fatalf("conflict=%t block PUT/GET=%d/%d inline bytes=%d -> %d", b.conflicted, b.blockPuts.Load(), b.blockGets.Load(), len(before), len(cold.head.Inline))
	}
	if !bytes.Equal(oldTail.inline, before) {
		t.Fatal("mutated old inline bytes")
	}
	t.Logf("inline tail before=%d after=%d bytes", len(before), len(cold.head.Inline))
	restored, err := cold.decodeStoredExtent(cold.head.Inline, cold.head.TailHash, cold.head.TailObject)
	if err != nil || restored.Start != 2 || restored.StartPrefix != prefix || len(restored.Decisions) != 1 || !archiveDecisionsEqual(&restored.Decisions[0], &decision) {
		t.Fatalf("cold trimmed suffix: start=%d count=%d err=%v", restored.Start, len(restored.Decisions), err)
	}
	if _, _, err := core.Propose(ctx, []byte("after trim")); err != nil {
		t.Fatal(err)
	}
	if err := cold.SyncThrough(ctx, core, core.Tip()); err != nil {
		t.Fatal(err)
	}
	final := inlineTestManager(t, b)
	if err := final.Load(ctx); err != nil {
		t.Fatal(err)
	}
	got, tip, err := final.DecisionsFrom(ctx, 2, 10)
	if err != nil || tip != 3 || len(got) != 2 || !bytes.Equal(got[0].Value, value) {
		t.Fatalf("trimmed suffix: tip=%d count=%d err=%v", tip, len(got), err)
	}
}
