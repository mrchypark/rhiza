package recovery

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

func inlineCASFixture(t *testing.T) (*countingBucket, *Manager, *Manager, *archiveMemorySource) {
	t.Helper()
	b := &countingBucket{Bucket: objstore.NewInMemBucket()}
	t.Cleanup(func() { b.Close() })
	m, peer := inlineTestManager(t, b), inlineTestManager(t, b)
	src, err := newArchiveMemorySource(64, 32)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.syncNow(t.Context(), src, 1); err != nil {
		t.Fatal(err)
	}
	if err := peer.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.heads.Store(0)
	b.gets.Store(0)
	b.puts.Store(0)
	return b, m, peer, src
}

func TestInlineCASFirstReadback(t *testing.T) {
	b, m, _, src := inlineCASFixture(t)
	if err := m.syncNow(t.Context(), src, 2); err != nil {
		t.Fatal(err)
	}
	// In-memory adapters use Attributes/Get/Attributes for readback. No
	// additional HEAD probe or PUBLISH_LOCK observation precedes the CAS.
	if b.heads.Load() != 2 || b.gets.Load() != 1 || b.puts.Load() != 1 || b.blockPuts.Load() != 0 {
		t.Fatalf("attributes=%d gets=%d puts=%d blocks=%d", b.heads.Load(), b.gets.Load(), b.puts.Load(), b.blockPuts.Load())
	}
}

type inlineBuildCounter struct {
	archiveBenchmarkSource
	builds int
}

func (s *inlineBuildCounter) DecisionsFromBounded(from quepaxa.Slot, limit, budget int) ([]quepaxa.DecidedValue, quepaxa.Slot, error) {
	s.builds++
	return s.archiveBenchmarkSource.DecisionsFromBounded(from, limit, budget)
}

func TestInlineCASFirstPeerAdvance(t *testing.T) {
	b, m, peer, src := inlineCASFixture(t)
	ctx := t.Context()
	if err := peer.syncNow(ctx, src, 2); err != nil {
		t.Fatal(err)
	}
	before := b.puts.Load()
	if err := m.syncNow(ctx, src, 2); err != nil || m.Tip() != 2 || b.puts.Load() != before+1 {
		t.Fatalf("conflict recheck: tip=%d attempts=%d err=%v", m.Tip(), b.puts.Load()-before, err)
	}
	large := make([]byte, 2*maxInlineExtentSize)
	if _, err := rand.NewChaCha8([32]byte{1}).Read(large); err != nil {
		t.Fatal(err)
	}
	decisions, _, err := src.DecisionsFromBounded(1, 2, maxExtentPayload)
	if err != nil {
		t.Fatal(err)
	}
	third := localFixtureDecision(t, 3, large)
	big := &inlineBuildCounter{archiveBenchmarkSource: archiveBenchmarkSource{
		decisions: append(decisions, third),
		prefixes:  append(src.prefixes[:3:3], quepaxa.AdvancePrefixHash(src.prefixes[2], 3, third.Hash)),
	}}
	if err := peer.syncNow(ctx, big, big.Tip()); err != nil {
		t.Fatal(err)
	}
	if big.builds != 1 || b.blockPuts.Load() != 2 {
		t.Fatalf("spill: builds=%d blocks=%d, want 1 and 2", big.builds, b.blockPuts.Load())
	}
	before = b.puts.Load()
	if err := m.syncNow(ctx, big, big.Tip()); err != nil || m.Tip() != big.Tip() || b.puts.Load() != before {
		t.Fatalf("stale spill: tip=%d writes=%d err=%v", m.Tip(), b.puts.Load()-before, err)
	}
}

func TestInlineCASFirstMaintenanceAndCoveredSeal(t *testing.T) {
	b, m, peer, src := inlineCASFixture(t)
	ctx := context.Background()
	key := peer.publicationLockKey()
	lock, err := peer.acquireArchiveLock(ctx, key, "other", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.syncNow(ctx, src, 2); !errors.Is(err, ErrArchiveBusy) || m.Tip() != 1 {
		t.Fatalf("active lease: tip=%d err=%v", m.Tip(), err)
	}
	if err := peer.releaseArchiveLock(ctx, key, lock); err != nil {
		t.Fatal(err)
	}
	if err := m.Load(ctx); err != nil {
		t.Fatal(err)
	}
	// Model remote sealing directly: the public generation API deliberately
	// refuses inline generations. A cached covered attempt must not succeed.
	head := m.head
	head.Sealed = true
	head.SealOwner = [32]byte{1}
	data, err := encodeHead(head)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Upload(ctx, m.key("archive/head.bin"), bytes.NewReader(data), objstore.WithIfMatch(m.headCAS)); err != nil {
		t.Fatal(err)
	}
	m.transitionMu.Lock()
	err = m.syncNowAttemptLocked(context.WithValue(ctx, optimisticSyncContextKey{}, true), src, 1, true)
	m.transitionMu.Unlock()
	if err != errInlineNeedsLoad {
		t.Fatalf("covered attempt: %v", err)
	}
	if err := m.syncNow(ctx, src, 2); !errors.Is(err, ErrArchiveSealed) {
		t.Fatalf("stale append after seal: %v", err)
	}
}

type ambiguousInlineCASBucket struct {
	objstore.Bucket
	err error
}

func (b ambiguousInlineCASBucket) Upload(ctx context.Context, key string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	if err := b.Bucket.Upload(ctx, key, r, opts...); err != nil {
		return err
	}
	return b.err
}

func TestInlineCASFirstUnknownWrite(t *testing.T) {
	b, m, peer, src := inlineCASFixture(t)
	lost := errors.New("lost PUT acknowledgement")
	m.bucket = ambiguousInlineCASBucket{Bucket: b, err: lost}
	if err := m.syncNow(t.Context(), src, 2); !errors.Is(err, lost) || m.Tip() != 1 || b.puts.Load() != 1 {
		t.Fatalf("ambiguous PUT: tip=%d attempts=%d err=%v", m.Tip(), b.puts.Load(), err)
	}
	if err := peer.Load(t.Context()); err != nil || peer.Tip() != 2 {
		t.Fatalf("remote publication: tip=%d err=%v", peer.Tip(), err)
	}
}

func TestInlineCASFirstConcurrentReadback(t *testing.T) {
	b, m, peer, src := inlineCASFixture(t)
	ctx := t.Context()
	m.bucket = &racingHeadBucket{Bucket: b, run: func() {
		if err := peer.Load(ctx); err != nil {
			t.Fatal(err)
		}
		if err := peer.syncNow(ctx, src, 3); err != nil {
			t.Fatal(err)
		}
	}}
	if err := m.syncNow(ctx, src, 2); err != nil || m.Tip() != 3 || !sameObjectVersion(m.headCAS, peer.headCAS) {
		t.Fatalf("concurrent readback: tip=%d err=%v", m.Tip(), err)
	}
}

func TestInlineCASFirstDivergentPrefix(t *testing.T) {
	b, m, _, _ := inlineCASFixture(t)
	other, err := newArchiveMemorySource(2, 64)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.syncNow(t.Context(), other, 2); err == nil || b.puts.Load() != 0 || m.Tip() != 1 {
		t.Fatalf("divergent source: tip=%d puts=%d err=%v", m.Tip(), b.puts.Load(), err)
	}
}

func TestInlineCASFirstPeerTrim(t *testing.T) {
	ctx, _, core, initial := newSealableArchive(t)
	defer initial.Close()
	b := objstore.NewInMemBucket()
	defer b.Close()
	m, peer := inlineTestManager(t, b), inlineTestManager(t, b)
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
	if err := m.syncNow(ctx, core, slot); err != nil {
		t.Fatal(err)
	}
	if err := peer.TrimThrough(ctx, quepaxa.SealedCheckpoint{CheckpointSeal: seal, DecisionSlot: slot}, decision); err != nil {
		t.Fatal(err)
	}
	if _, _, err := core.Propose(ctx, []byte("after trim")); err != nil {
		t.Fatal(err)
	}
	if err := m.syncNow(ctx, core, core.Tip()); err != nil {
		t.Fatal(err)
	}
	cold := inlineTestManager(t, b)
	if err := cold.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if cold.head.Base != 1 || cold.head.BasePrefix != prefix || cold.Tip() != core.Tip() {
		t.Fatalf("stale publisher lost trim: base=%d tip=%d", cold.head.Base, cold.Tip())
	}
}
