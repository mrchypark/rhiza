package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

// This fixture publishes real certified QCKPs without trimming HEAD. A locator
// is discovery data, not permission to replace a previously captured history.
func TestManagedRequestReadOnlyLocatorAndFixedHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const policy = sqlpolicy.ManagedRequestMaterializationPolicy
	const protocol = sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
	const window = types.DefaultIdempotencyWindowSlots
	const prefix = "request-view"
	bucket := objstore.NewInMemBucket()
	// Keep provider conditional-operation capabilities visible, but deny every
	// actual upload/delete through the reader (including conditional uploads).
	readonly := &haReadOnlyRecordingBucket{Bucket: bucket}
	t.Cleanup(func() {
		if readonly.mutations != 0 {
			t.Fatalf("read-only source attempted %d mutations", readonly.mutations)
		}
	})
	bootstrap := quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{{ID: "request-view", PublicKey: testPublicKey("request-view")}}}
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := wal.Close(); err != nil {
			t.Error(err)
		}
	})
	core, err := quepaxa.New(quepaxa.Config{NodeID: "request-view", Cluster: bootstrap, WAL: wal})
	if err != nil {
		t.Fatal(err)
	}
	producer, err := materializer.OpenManagedSQLKVWithAppendOnlyOriginals(filepath.Join(t.TempDir(), "producer.sqlite"), 1, window)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := producer.Close(); err != nil {
			t.Error(err)
		}
	})
	archive, err := NewAppendOnlyManagerWithValueValidator(bucket, prefix, 1, types.ValidateManagedKVExecutionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(archive.Close)
	if err := archive.Load(ctx); err != nil {
		t.Fatal(err)
	}
	cp, err := checkpoint.NewAppendOnlyManagerForPolicy(bucket, prefix, t.TempDir(), policy, 1)
	if err != nil {
		t.Fatal(err)
	}
	core.SetCheckpointValidator(func(ctx context.Context, s quepaxa.CheckpointSeal) error {
		return cp.Verify(ctx, uint64(s.Index), s.RootHash, s.StateHash)
	})
	proposeLocal := func(value []byte) quepaxa.DecidedValue {
		t.Helper()
		slot, _, err := core.Propose(ctx, value)
		if err != nil {
			t.Fatal(err)
		}
		d, ok := core.CertifiedValue(slot)
		if !ok || len(d.Certificate) == 0 {
			t.Fatal("actual certified decision unavailable")
		}
		if err := producer.ApplyBatch(ctx, []quepaxa.DecidedValue{d}); err != nil {
			t.Fatal(err)
		}
		return d
	}
	propose := func(value []byte) quepaxa.DecidedValue {
		t.Helper()
		d := proposeLocal(value)
		if err := archive.SyncThrough(ctx, core, d.Slot); err != nil {
			t.Fatal(err)
		}
		return d
	}
	write := func(id string) {
		t.Helper()
		value, err := types.EncodeManagedKVCommand(types.KVCommand{RequestID: id, Operation: "put", Key: id, Value: []byte(id)})
		if err != nil {
			t.Fatal(err)
		}
		propose(value)
	}
	checkpointNow := func() checkpoint.ManagedAppendOnlyLocator {
		t.Helper()
		files, cut, release, err := producer.CheckpointFilesAt(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		sources := make([]checkpoint.Source, len(files))
		for i, f := range files {
			sources[i] = checkpoint.Source{Role: string(f.Role), Path: f.Path}
		}
		root, err := cp.CreateManagedAppendOnlyCandidate(ctx, sources, cut)
		if err != nil {
			t.Fatal(err)
		}
		prefixHash, ok := core.PrefixHash(quepaxa.Slot(cut))
		if !ok {
			t.Fatal("checkpoint prefix unavailable")
		}
		next, following, err := core.CheckpointLeaderOrders(quepaxa.Slot(cut))
		if err != nil {
			t.Fatal(err)
		}
		seal := quepaxa.CheckpointSeal{ConfigID: 1, Index: quepaxa.Slot(cut), RootHash: root.RootHash, StateHash: root.Hash, PrefixHash: prefixHash, NextLeaderOrder: next, FollowingLeaderOrder: following}
		if err := core.PrepareCheckpoint(ctx, seal); err != nil {
			t.Fatal(err)
		}
		value, err := quepaxa.EncodeCheckpointSeal(seal)
		if err != nil {
			t.Fatal(err)
		}
		d := propose(value)
		l := checkpoint.ManagedAppendOnlyLocator{Policy: int(policy), Index: cut, RootHash: root.RootHash, SealDecisionSlot: uint64(d.Slot), SealDecisionHash: d.Hash}
		if err := cp.PromoteManagedAppendOnlyLocator(ctx, l); err != nil {
			t.Fatal(err)
		}
		return l
	}
	open := func() *ReadOnlyView {
		t.Helper()
		before := requestViewBucketHashes(t, ctx, bucket)
		v, err := OpenReadOnlyViewForApplicationProtocol(ctx, readonly, prefix, 1, bootstrap, policy, window, protocol, false)
		if err != nil {
			t.Fatal(err)
		}
		if after := requestViewBucketHashes(t, ctx, bucket); !reflect.DeepEqual(before, after) {
			t.Fatal("read-only discovery mutated source objects")
		}
		return v
	}
	identity := mixedPreparedIdentity()
	identity.Generation = 0
	publish := func(v *ReadOnlyView) string {
		t.Helper()
		dir := filepath.Join(t.TempDir(), "handoff")
		if err := PublishPreparedStartupForPolicy(ctx, v, dir, identity, policy, window); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	load := func(t *testing.T, dir string, want *ReadOnlyView, ids ...string) {
		t.Helper()
		before := requestViewBucketHashes(t, ctx, bucket)
		p, err := LoadPreparedStartupForApplicationProtocol(ctx, readonly, prefix, 1, bootstrap, dir, filepath.Join(t.TempDir(), "verified"), identity, policy, window, protocol, false)
		if err != nil {
			t.Fatal("fixed handoff changed after CURRENT advanced", err)
		}
		if p.View().Base() != want.Base() || p.View().Tip() != want.Tip() || p.View().prefixHash != want.prefixHash || !bytes.Equal(p.View().CapturedHead(), want.CapturedHead()) || !reflect.DeepEqual(p.View().Decisions(), want.Decisions()) {
			t.Fatal("fixed handoff changed base, prefix, HEAD, or certified suffix")
		}
		seal, decision, hasBase := p.View().RecoveryBase()
		wantSeal, wantDecision, wantBase := want.RecoveryBase()
		if hasBase != wantBase || !reflect.DeepEqual(seal, wantSeal) || !reflect.DeepEqual(decision, wantDecision) || !reflect.DeepEqual(p.View().root, want.root) {
			t.Fatal("fixed handoff changed certified seal, decision, or checkpoint root")
		}
		if after := requestViewBucketHashes(t, ctx, bucket); !reflect.DeepEqual(before, after) {
			t.Fatal("read-only handoff reconstruction mutated source objects")
		}
		m, err := materializer.OpenManagedSQLKVWithAppendOnlyOriginals(filepath.Join(p.Directory(), "sqlite.db"), 1, window)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := m.Close(); err != nil {
				t.Error(err)
			}
		}()
		if m.Tip() != uint64(want.Tip()) {
			t.Fatalf("fixed H tip=%d want=%d", m.Tip(), want.Tip())
		}
		for _, id := range ids {
			if _, found, err := m.RetainedRequestOriginal(ctx, types.MutationKV, id); err != nil || !found {
				t.Fatalf("retained original %q missing: found=%t err=%v", id, found, err)
			}
		}
	}
	write("before-checkpoint")
	noCheckpoint := open()
	if noCheckpoint.Base() != 0 {
		t.Fatal("checkpointless fixture unexpectedly has a base")
	}
	noCheckpointHandoff := publish(noCheckpoint)
	l := checkpointNow()
	write("suffix")
	view := open()
	// Keep these as independent subtests: the unpatched reader must fail the
	// checkpoint assertion, while checkpointless H remains separately exercised.
	t.Run("select-certified-current-with-suffix", func(t *testing.T) {
		seal, d, ok := view.RecoveryBase()
		if !ok || uint64(view.Base()) != l.Index || seal.RootHash != l.RootHash || uint64(d.Slot) != l.SealDecisionSlot || view.Tip() != core.Tip() || len(view.Decisions()) == 0 {
			t.Fatalf("CURRENT certified base/suffix lost: base=%d tip=%d certified=%t", view.Base(), view.Tip(), ok)
		}
	})
	selectedHandoff := publish(view)
	write("after-H")
	latest := checkpointNow()
	ddl, err := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: "managed-ddl", SQL: "CREATE TABLE recovered (n INTEGER PRIMARY KEY)"}})
	if err != nil {
		t.Fatal(err)
	}
	propose(ddl)
	before := requestViewBucketHashes(t, ctx, bucket)
	t.Run("checkpointless-H-survives-later-current", func(t *testing.T) {
		load(t, noCheckpointHandoff, noCheckpoint, "before-checkpoint")
	})
	t.Run("selected-H-survives-later-current", func(t *testing.T) {
		load(t, selectedHandoff, view, "before-checkpoint", "suffix")
	})
	if after := requestViewBucketHashes(t, ctx, bucket); !reflect.DeepEqual(before, after) {
		t.Fatal("read-only reconstruction mutated source objects")
	}
	if err := archive.loadHead(ctx, make(map[extentObject]Extent), true); err != nil {
		t.Fatal(err)
	}
	if archive.head.Base != 0 || core.CompactionFloor() != 0 {
		t.Fatal("read-only checkpoint selection trimmed archive or producer WAL")
	}
	t.Run("captured-H-discovers-older-verified-qckp-after-current-advances", func(t *testing.T) {
		before := requestViewBucketHashes(t, ctx, bucket)
		fixed, err := OpenReadOnlyViewAtHeadForApplicationProtocol(ctx, readonly, prefix, 1, bootstrap, view.CapturedHead(), policy, window, protocol, false)
		if err != nil {
			t.Fatal(err)
		}
		seal, decision, ok := fixed.RecoveryBase()
		if !ok || fixed.Base() != quepaxa.Slot(l.Index) || seal.RootHash != l.RootHash || decision.Slot != quepaxa.Slot(l.SealDecisionSlot) || fixed.Tip() != view.Tip() {
			t.Fatalf("older verified QCKP was not selected: base=%d tip=%d ok=%t seal=%+v decision=%d", fixed.Base(), fixed.Tip(), ok, seal, decision.Slot)
		}
		if after := requestViewBucketHashes(t, ctx, bucket); !reflect.DeepEqual(before, after) {
			t.Fatal("captured-head discovery mutated source objects")
		}
	})
	t.Run("captured-checkpointless-H-does-not-import-J", func(t *testing.T) {
		before := requestViewBucketHashes(t, ctx, bucket)
		v, err := OpenReadOnlyViewAtHeadForApplicationProtocol(ctx, readonly, prefix, 1, bootstrap, noCheckpoint.CapturedHead(), policy, window, protocol, false)
		if err != nil {
			t.Fatal(err)
		}
		if v.Base() != 0 || v.Tip() != noCheckpoint.Tip() || !bytes.Equal(v.CapturedHead(), noCheckpoint.CapturedHead()) || v.prefixHash != noCheckpoint.prefixHash {
			t.Fatal("future CURRENT changed checkpointless captured H")
		}
		if after := requestViewBucketHashes(t, ctx, bucket); !reflect.DeepEqual(before, after) {
			t.Fatal("captured HEAD reader mutated source objects")
		}
	})
	t.Run("pinned-restore-excludes-unpublished-certified-tail", func(t *testing.T) {
		published := open()
		if published.Tip() != core.Tip() {
			t.Fatalf("published cut tip=%d, want producer certified tip=%d", published.Tip(), core.Tip())
		}
		before := requestViewBucketHashes(t, ctx, bucket)
		const tail = "unpublished-tail"
		value, err := types.EncodeManagedKVCommand(types.KVCommand{RequestID: tail, Operation: "put", Key: tail, Value: []byte(tail)})
		if err != nil {
			t.Fatal(err)
		}
		decision := proposeLocal(value)
		if err := core.EnsureDurableThrough(ctx, decision.Slot); err != nil {
			t.Fatal(err)
		}
		if decision.Slot <= published.Tip() || core.Tip() != decision.Slot || producer.Tip() != uint64(decision.Slot) {
			t.Fatal("fixture did not certify and apply a later local write")
		}
		if got, found, err := producer.KVGet(ctx, tail, time.Now()); err != nil || !found || string(got) != tail {
			t.Fatalf("producer tail missing: found=%t err=%v", found, err)
		}
		if after := requestViewBucketHashes(t, ctx, bucket); !reflect.DeepEqual(before, after) {
			t.Fatal("local tail unexpectedly changed published objects")
		}
		fixed, err := OpenReadOnlyViewAtHeadForApplicationProtocol(ctx, readonly, prefix, 1, bootstrap, published.CapturedHead(), policy, window, protocol, false)
		if err != nil {
			t.Fatal(err)
		}
		restored, err := PrepareReadOnlyRestoreForPolicy(ctx, fixed, filepath.Join(t.TempDir(), "restore"), policy, window)
		if err != nil {
			t.Fatal(err)
		}
		if restored.Tip != published.Tip() || restored.HeadHash != published.HeadHash() || restored.PrefixHash != published.PrefixHash() {
			t.Fatal("restore did not preserve the exact latest published cut")
		}
		// Inspect only the isolated materializer; do not open a voter/runtime.
		m, err := materializer.OpenManagedSQLKVWithAppendOnlyOriginals(restored.SQLitePath, 1, window)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := m.Close(); err != nil {
				t.Error(err)
			}
		})
		for _, key := range []string{"suffix", "after-H", tail} {
			want := key != tail
			got, found, err := m.KVGet(ctx, key, time.Now())
			if err != nil || found != want || (want && string(got) != key) {
				t.Fatalf("restored key %q: found=%t want=%t err=%v", key, found, want, err)
			}
			original, found, err := m.RetainedRequestOriginal(ctx, types.MutationKV, key)
			if err != nil || found != want {
				t.Fatalf("restored original %q: found=%t want=%t err=%v", key, found, want, err)
			}
			if want {
				local, found, err := producer.RetainedRequestOriginal(ctx, types.MutationKV, key)
				if err != nil || !found || !reflect.DeepEqual(original, local) {
					t.Fatalf("restored original/receipt %q differs from producer: found=%t err=%v", key, found, err)
				}
			}
		}
		if after := requestViewBucketHashes(t, ctx, bucket); !reflect.DeepEqual(before, after) {
			t.Fatal("read-only restore changed published objects")
		}
	})
	t.Run("managed-generation-physical-bootstrap", func(t *testing.T) {
		// Isolate the permanent seal and target writes from the locator tests.
		store := objstore.NewInMemBucket()
		for key := range requestViewBucketHashes(t, ctx, bucket) {
			if err := store.Upload(ctx, key, bytes.NewReader(haReadOnlyObject(t, bucket, ctx, key))); err != nil {
				t.Fatal(err)
			}
		}
		registrationKey := forkKey(prefix, "voters/membership.json")
		registration := NewMembershipRecord(prefix, bootstrap.Members, "before-ack")
		if err := store.Upload(ctx, registrationKey, bytes.NewReader(mustJSON(registration)), objstore.WithIfNotExists()); err != nil {
			t.Fatal(err)
		}
		source, err := NewAppendOnlyManager(store, prefix, 1)
		if err != nil {
			t.Fatal(err)
		}
		defer source.Close()
		members := []quepaxa.Member{{ID: "restored", PublicKey: testPublicKey("restored")}}
		o := ForkOptions{SourcePrefix: prefix, SourceBootstrap: bootstrap, OperationID: "recover", ApplicationProtocol: protocol,
			TargetMembers: members, TargetPrefix: "fresh", TargetMembership: NewMembershipRecord("fresh", members, "before-ack")}
		if _, err := Fork(ctx, store, o); err == nil || err.Error() != "managed archive has no matching recovery seal" {
			t.Fatalf("unsealed fork: want missing recovery seal, got %v", err)
		}
		if err := source.SealForRecovery(ctx, o.OperationID); err != nil {
			t.Fatal(err)
		}
		before := requestViewBucketHashes(t, ctx, store)
		if _, err := Fork(ctx, &failArchiveHeadBucket{Bucket: store}, o); err == nil || err.Error() != "injected archive head upload failure" {
			t.Fatalf("interrupted fork: want injected HEAD failure, got %v", err)
		}
		if _, _, err := ReadGenerationAnchor(ctx, store, o.TargetPrefix); err != nil {
			t.Fatal("missing bootstrap anchor before interrupted installation", err)
		}
		result, err := Fork(ctx, store, o)
		if err != nil {
			t.Fatal(err)
		}
		if result.Tip != uint64(source.Tip()) {
			t.Fatal("wrong source tip")
		}
		t.Run("verify-managed-fork-target-read-only", func(t *testing.T) {
			read := &haReadOnlyRecordingBucket{Bucket: store}
			if err := VerifyManagedForkTarget(ctx, read, o, result); err != nil {
				t.Fatal(err)
			}
			wrong := result
			wrong.Tip++
			if err := VerifyManagedForkTarget(ctx, read, o, wrong); err == nil {
				t.Fatal("wrong cut accepted")
			}
			altered := o
			altered.Reconfiguration = !o.Reconfiguration
			if err := VerifyManagedForkTarget(ctx, read, altered, result); err == nil {
				t.Fatal("wrong recovery configuration accepted")
			}
			if read.mutations != 0 {
				t.Fatal("verification attempted writes")
			}
			binding := forkKey(o.SourcePrefix, "archive/managed-recovery-target.json")
			intent := forkIntentKey(o.TargetPrefix)
			keys := []string{registrationKey, binding, intent, forkResultKey(o.TargetPrefix)}
			for _, key := range []string{binding, intent} {
				for _, missing := range []bool{true, false} {
					copyStore := objstore.NewInMemBucket()
					for _, name := range keys {
						data := haReadOnlyObject(t, store, ctx, name)
						if key == name {
							if missing {
								continue
							}
							var changed forkIntent
							if err := json.Unmarshal(data, &changed); err != nil {
								t.Fatal(err)
							}
							changed.OperationID = "other"
							data = mustJSON(changed)
						}
						if err := copyStore.Upload(ctx, name, bytes.NewReader(data)); err != nil {
							t.Fatal(err)
						}
					}
					observer := &haReadOnlyRecordingBucket{Bucket: copyStore}
					if err := VerifyManagedForkTarget(ctx, observer, o, result); err == nil || observer.mutations != 0 {
						t.Fatalf("key %s missing=%t: err=%v mutations=%d", key, missing, err, observer.mutations)
					}
				}
			}
		})
		after := requestViewBucketHashes(t, ctx, store)
		for key, hash := range before {
			if hash != after[key] {
				t.Fatal("source changed during bootstrap")
			}
		}
		if got, err := Fork(ctx, store, o); err != nil || got != result {
			t.Fatalf("resume: %+v %v", got, err)
		}
		foreign := o
		foreign.OperationID = "other"
		if _, err := Fork(ctx, store, foreign); err == nil {
			t.Fatal("foreign recovery accepted")
		}
		second := o
		second.TargetPrefix = "second"
		second.TargetMembers = []quepaxa.Member{{ID: "another", PublicKey: testPublicKey("another")}}
		second.TargetMembership = NewMembershipRecord("second", second.TargetMembers, "before-ack")
		if _, err := Fork(ctx, store, second); err == nil {
			t.Fatal("same operation reused to fork a second cluster")
		}
		if err := ensureForkTargetEmpty(ctx, store, second.TargetPrefix); err != nil {
			t.Fatal("rejected target received writes", err)
		}
		second.TargetPrefix = o.TargetPrefix
		if _, err := Fork(ctx, store, second); err == nil {
			t.Fatal("same operation reused with a different target roster")
		}
		_, hash, err := ReadGenerationAnchor(ctx, store, o.TargetPrefix)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyGenerationAnchor(ctx, store, o.TargetPrefix, o.TargetMembership, hash); err == nil {
			t.Fatal("legacy verifier accepted managed anchor")
		}
		if _, err := OpenReadOnlyViewForApplicationProtocol(ctx, store, o.TargetPrefix, 1, quepaxa.Cluster{ConfigID: 1, Members: members}, policy, window, protocol, true); err == nil {
			t.Fatal("wrong bootstrap reconfiguration mode accepted")
		}
		targetView, err := OpenReadOnlyViewForApplicationProtocol(ctx, store, o.TargetPrefix, 1, quepaxa.Cluster{ConfigID: 1, Members: members}, policy, window, protocol, false)
		if err != nil {
			t.Fatal(err)
		}
		if targetView.Base() != source.Tip() || targetView.Tip() != source.Tip() || len(targetView.Decisions()) != 0 {
			t.Fatal("source decisions replayed on new cluster")
		}
		restore, err := PrepareReadOnlyRestoreForPolicy(ctx, targetView, filepath.Join(t.TempDir(), "restored"), policy, window)
		if err != nil {
			t.Fatal(err)
		}
		mat, err := materializer.OpenManagedSQLKVWithAppendOnlyOriginals(restore.SQLitePath, 1, window)
		if err != nil {
			t.Fatal(err)
		}
		defer mat.Close()
		sqlOriginal, found, err := producer.RetainedRequestOriginal(ctx, types.MutationSQL, "managed-ddl")
		if err != nil || !found || sqlOriginal.Receipt.Status != types.MutationCommitted {
			t.Fatal("source DDL did not commit", err)
		}
		if got, found, err := mat.RetainedRequestOriginal(ctx, types.MutationSQL, "managed-ddl"); err != nil || !found || !reflect.DeepEqual(sqlOriginal, got) {
			t.Fatal("managed SQL original or receipt changed", err)
		}
		for _, id := range []string{"before-checkpoint", "suffix", "after-H"} {
			want, found, err := producer.RetainedRequestOriginal(ctx, types.MutationKV, id)
			if err != nil || !found {
				t.Fatal("source original", err)
			}
			got, found, err := mat.RetainedRequestOriginal(ctx, types.MutationKV, id)
			if err != nil || !found || !reflect.DeepEqual(want, got) {
				t.Fatalf("retained original and receipt %s: %v", id, err)
			}
		}
		if _, found, err := mat.RetainedRequestOriginal(ctx, types.MutationKV, "unpublished-tail"); err != nil || found {
			t.Fatal("unpublished tail exposed", err)
		}
	})
	for _, tc := range []struct {
		name   string
		change func(*checkpoint.ManagedAppendOnlyLocator)
	}{
		{"wrong-policy", func(l *checkpoint.ManagedAppendOnlyLocator) { l.Policy = 10 }},
		{"wrong-seal-hash", func(l *checkpoint.ManagedAppendOnlyLocator) { l.SealDecisionHash[0] ^= 1 }},
		{"wrong-certified-root", func(l *checkpoint.ManagedAppendOnlyLocator) { l.RootHash[0] ^= 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := latest
			tc.change(&bad)
			data, err := json.Marshal(bad)
			if err != nil {
				t.Fatal(err)
			}
			if err := bucket.Upload(ctx, prefix+"/checkpoint/CURRENT", bytes.NewReader(data)); err != nil {
				t.Fatal(err)
			}
			before := requestViewBucketHashes(t, ctx, bucket)
			if _, err := OpenReadOnlyViewForApplicationProtocol(ctx, readonly, prefix, 1, bootstrap, policy, window, protocol, false); err == nil {
				t.Fatal("untrusted CURRENT accepted without exact policy/seal/root authentication")
			}
			if after := requestViewBucketHashes(t, ctx, bucket); !reflect.DeepEqual(before, after) {
				t.Fatal("failed read-only verification mutated source")
			}
		})
	}
}

func requestViewBucketHashes(t *testing.T, ctx context.Context, bucket objstore.Bucket) map[string][32]byte {
	t.Helper()
	objects := make(map[string][32]byte)
	if err := bucket.Iter(ctx, "", func(name string) error {
		r, err := bucket.Get(ctx, name)
		if err != nil {
			return err
		}
		data, readErr := io.ReadAll(r)
		closeErr := r.Close()
		if readErr != nil {
			return readErr
		}
		if closeErr != nil {
			return closeErr
		}
		objects[name] = sha256.Sum256(data)
		return nil
	}, objstore.WithRecursiveIter()); err != nil {
		t.Fatal(err)
	}
	return objects
}
