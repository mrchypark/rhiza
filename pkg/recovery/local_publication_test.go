package recovery

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/ncruces/go-sqlite3/driver"
	"github.com/thanos-io/objstore"
)

type localPublicationBucket struct {
	objstore.Bucket
	changeHeadDuringRead atomic.Bool
	writes               atomic.Int64
	heads                atomic.Int64
	extents              atomic.Int64
}

func (b *localPublicationBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	b.writes.Add(1)
	if strings.HasSuffix(name, "/HEAD") {
		b.heads.Add(1)
	}
	err := b.Bucket.Upload(ctx, name, r, opts...)
	return err
}
func (b *localPublicationBucket) Delete(ctx context.Context, name string) error {
	b.writes.Add(1)
	return b.Bucket.Delete(ctx, name)
}
func (b *localPublicationBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	return b.Bucket.Attributes(ctx, name)
}
func (b *localPublicationBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	if strings.Contains(name, "/extents/") || strings.Contains(name, "/tail/") {
		b.extents.Add(1)
	}
	r, err := b.Bucket.Get(ctx, name)
	if err == nil && strings.HasSuffix(name, "/HEAD") && b.changeHeadDuringRead.Swap(false) {
		if err := b.Bucket.Upload(ctx, name, strings.NewReader("changed during read")); err != nil {
			_ = r.Close()
			return nil, err
		}
	}
	return r, err
}

func TestLocalFreshnessRequiresStableHeadVersion(t *testing.T) {
	ctx := context.Background()
	bucket := &localPublicationBucket{Bucket: objstore.NewInMemBucket()}
	a, err := CreateLocalArchive(ctx, bucket, "local", localTestBinding(), nil)
	if err != nil {
		t.Fatal(err)
	}
	bucket.changeHeadDuringRead.Store(true)
	if err := a.checkLocalHead(ctx); err == nil || !strings.Contains(err.Error(), "head changed during read") {
		t.Fatalf("unstable HEAD not rejected: %v", err)
	}
}

func TestLocalFreshnessRejectsMetadataCorruption(t *testing.T) {
	for _, object := range []string{"HEAD", "BINDING", "local-gc-control"} {
		t.Run(object, func(t *testing.T) {
			ctx := context.Background()
			bucket := objstore.NewInMemBucket()
			a, err := CreateLocalArchive(ctx, bucket, "local", localTestBinding(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := a.GarbageCollect(ctx, 1, 0); err != nil {
				t.Fatal(err)
			}
			if err := bucket.Upload(ctx, "local/"+object, strings.NewReader(`{"corrupt":true}`)); err != nil {
				t.Fatal(err)
			}
			if err := a.checkLocalHead(ctx); err == nil {
				t.Fatal("freshness accepted corrupt metadata")
			}
			if _, err := OpenLocalArchive(ctx, bucket, "local"); err == nil {
				t.Fatal("Open accepted corrupt metadata")
			}
		})
	}
}

func TestLocalPublicationExtentReadsScaleLinearly(t *testing.T) {
	for _, count := range []int{8, 64} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			ctx := context.Background()
			bucket := &localPublicationBucket{Bucket: objstore.NewInMemBucket()}
			a, err := CreateLocalArchive(ctx, bucket, "local", localTestBinding(), nil)
			if err != nil {
				t.Fatal(err)
			}
			source := localArchiveSuffix{prefixes: map[quepaxa.Slot][32]byte{0: {}}}
			bucket.extents.Store(0)
			for i := 1; i <= count; i++ {
				slot := quepaxa.Slot(i)
				value := []byte(fmt.Sprintf("value-%d", i))
				decision := quepaxa.DecidedValue{Slot: slot, Value: value, Hash: sha256.Sum256(value), Certificate: json.RawMessage(`{}`)}
				source.values = append(source.values, decision)
				source.prefixes[slot] = quepaxa.AdvancePrefixHash(source.prefixes[slot-1], slot, decision.Hash)
				source.tip = slot
				if err := a.SyncThrough(ctx, source, slot); err != nil {
					t.Fatal(err)
				}
			}
			if got := bucket.extents.Load(); got != 0 {
				t.Fatalf("%d writes read %d extents; want 0 readbacks on 1-PUT tail path", count, got)
			}
			bucket.extents.Store(0)
			if err := a.SyncThrough(ctx, source, source.tip); err != nil {
				t.Fatal(err)
			}
			if got := bucket.extents.Load(); got != 0 {
				t.Fatalf("no-op reread %d extents", got)
			}
			if _, err := OpenLocalArchive(ctx, bucket, "local"); err != nil {
				t.Fatal(err)
			}
			if got := bucket.extents.Load(); got != int64(count) {
				t.Fatalf("Open read %d tail extents; want full reconstruction of %d", got, count)
			}
			key := fmt.Sprintf("local/tail/%020d", a.tailSeq)
			if err := bucket.Upload(ctx, key, strings.NewReader("corrupt")); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenLocalArchive(ctx, bucket, "local"); err == nil {
				t.Fatal("Open accepted corrupted extent")
			}
		})
	}
}

// Cancel exactly after the backing store acknowledges HEAD, before Get admission.
type localHeadACKBucket struct {
	objstore.Bucket
	cancel context.CancelFunc
	fault  string
	active bool
}

func (b *localHeadACKBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	err := b.Bucket.Upload(ctx, name, r, opts...)
	if err == nil && strings.HasSuffix(name, "/HEAD") && b.cancel != nil {
		b.cancel()
		b.cancel = nil
		b.active = true
	}
	return err
}

func (b *localHeadACKBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	if strings.HasSuffix(name, "/HEAD") && b.active {
		switch b.fault {
		case "slow":
			time.Sleep(3 * time.Second)
		case "corrupt":
			return io.NopCloser(strings.NewReader("corrupt")), nil
		case "timeout":
			<-ctx.Done()
			return nil, ctx.Err()
		}
	}
	return b.Bucket.Get(ctx, name)
}

func TestLocalHeadACKCancellationReadback(t *testing.T) {
	for _, fault := range []string{"", "slow", "corrupt", "timeout"} {
		t.Run(fault, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				bucket := &localHeadACKBucket{Bucket: objstore.NewInMemBucket()}
				a, err := CreateLocalArchive(ctx, bucket, "local", localTestBinding(), nil)
				if err != nil {
					t.Fatal(err)
				}
				old := a.headHash
				oldVersion := a.version
				head := a.head
				request, cancel := context.WithCancel(ctx)
				defer cancel()
				bucket.cancel, bucket.fault = cancel, fault
				err = a.localManager().WithLocalMaintenanceContext(request, func(work context.Context) error {
					return a.publish(work, head)
				})
				if fault == "" || fault == "slow" {
					if !errors.Is(err, context.Canceled) || a.failure != nil || a.head.Version != localArchiveFormatVersion || sameObjectVersion(oldVersion, a.version) {
						t.Fatalf("acknowledged HEAD not retained: err=%v failure=%v head=%+v", err, a.failure, a.head)
					}
					if a.headHash != old {
						t.Fatal("idempotent HEAD publication changed its contents")
					}
					fresh, err := OpenLocalArchive(ctx, bucket, "local")
					if err != nil || fresh.headHash != a.headHash || !sameObjectVersion(fresh.version, a.version) {
						t.Fatalf("verified cache differs from reopened HEAD: %v", err)
					}
				} else {
					if err == nil || a.failure == nil || a.headHash != old {
						t.Fatalf("failed readback accepted: %v failure=%v", err, a.failure)
					}
					if fault == "timeout" && !errors.Is(err, context.DeadlineExceeded) {
						t.Fatal(err)
					}
				}
				if err := a.localManager().WithLocalMaintenanceContext(ctx, func(context.Context) error { return nil }); err != nil {
					t.Fatal("gate not free after acknowledged mutations", err)
				}
				if fault == "" || fault == "slow" {
					// Final flush on the same handle must remain usable; publish seals the intent.
					if err := a.GarbageCollect(ctx, 1, 0); err != nil {
						t.Fatal("final flush", err)
					}
					if _, err := OpenLocalArchive(ctx, bucket, "local"); err != nil {
						t.Fatal("reopen", err)
					}
				}
				synctest.Wait()
			})
		})
	}
}

type localMetadataGetCountingBucket struct {
	objstore.Bucket
	metadataGets atomic.Int64
	totalPuts    atomic.Int64
}

func (b *localMetadataGetCountingBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	if strings.HasSuffix(name, "/HEAD") || strings.HasSuffix(name, "/BINDING") || strings.HasSuffix(name, "/local-gc-control") {
		b.metadataGets.Add(1)
	}
	return b.Bucket.Get(ctx, name)
}

func (b *localMetadataGetCountingBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	b.totalPuts.Add(1)
	return b.Bucket.Upload(ctx, name, r, opts...)
}

func TestLocalSyncThroughSkipsRedundantMetadataReads(t *testing.T) {
	ctx := context.Background()
	bucket := &localMetadataGetCountingBucket{Bucket: objstore.NewInMemBucket()}
	a, err := CreateLocalArchive(ctx, bucket, "local", localTestBinding(), nil)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenLocalArchive(ctx, bucket, "local")
	if err != nil {
		t.Fatal(err)
	}
	src := localArchiveSuffix{prefixes: map[quepaxa.Slot][32]byte{0: {}}}
	add := func(slot quepaxa.Slot, val []byte) {
		dec := quepaxa.DecidedValue{Slot: slot, Value: val, Hash: sha256.Sum256(val), Certificate: json.RawMessage(`{}`)}
		src.values = append(src.values, dec)
		src.prefixes[slot] = quepaxa.AdvancePrefixHash(src.prefixes[slot-1], slot, dec.Hash)
		src.tip = slot
	}
	// Propose 1 decision and sync: true 1-PUT tail path performs 1 PUT and 0 metadata GETs.
	add(1, []byte("d1"))
	before := bucket.metadataGets.Load()
	beforePuts := bucket.totalPuts.Load()
	if err := reopened.SyncThrough(ctx, src, 1); err != nil {
		t.Fatal(err)
	}
	firstDelta := bucket.metadataGets.Load() - before
	putDelta := bucket.totalPuts.Load() - beforePuts
	if firstDelta != 0 || putDelta != 1 {
		t.Fatalf("expected 0 metadata GETs and 1 PUT on true 1-PUT SyncThrough, got gets=%d puts=%d", firstDelta, putDelta)
	}
	// If external metadata changes (version mismatch), fast-path must fall back to full check.
	if err := bucket.Bucket.Upload(ctx, "local/local-gc-control", strings.NewReader(`{"corrupt":true}`)); err != nil {
		t.Fatal(err)
	}
	add(2, []byte("d2"))
	if err := reopened.SyncThrough(ctx, src, 2); err == nil {
		t.Fatal("expected SyncThrough to reject corrupt local-gc-control after version change")
	}
	_ = a
}

type localTailFaultBucket struct {
	objstore.Bucket
	failHeadAttrs    atomic.Int32
	failAfterTailPut atomic.Bool
}

func (b *localTailFaultBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	if strings.HasSuffix(name, "/HEAD") {
		for n := b.failHeadAttrs.Load(); n > 0; n = b.failHeadAttrs.Load() {
			if b.failHeadAttrs.CompareAndSwap(n, n-1) {
				return objstore.ObjectAttributes{}, errors.New("injected HEAD attributes failure")
			}
		}
	}
	return b.Bucket.Attributes(ctx, name)
}

func (b *localTailFaultBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	if err := b.Bucket.Upload(ctx, name, r, opts...); err != nil {
		return err
	}
	if strings.Contains(name, "/tail/") && b.failAfterTailPut.Swap(false) {
		return errors.New("injected post-commit tail upload failure")
	}
	return nil
}

func TestLocalSyncThroughDeterministicFaults(t *testing.T) {
	addDecision := func(src *localArchiveSuffix, slot quepaxa.Slot, val string) {
		dec := quepaxa.DecidedValue{Slot: slot, Value: []byte(val), Hash: sha256.Sum256([]byte(val)), Certificate: json.RawMessage(`{}`)}
		src.values = append(src.values, dec)
		src.prefixes[slot] = quepaxa.AdvancePrefixHash(src.prefixes[slot-1], slot, dec.Hash)
		src.tip = slot
	}

	t.Run("head_check_failure_before_tail_upload_allows_retry", func(t *testing.T) {
		ctx := context.Background()
		base := objstore.NewInMemBucket()
		bucket := &localTailFaultBucket{Bucket: base}
		a, err := CreateLocalArchive(ctx, bucket, "local", localTestBinding(), nil)
		if err != nil {
			t.Fatal(err)
		}
		src := localArchiveSuffix{prefixes: map[quepaxa.Slot][32]byte{0: {}}}
		addDecision(&src, 1, "d1")
		bucket.failHeadAttrs.Store(2)
		if err := a.SyncThrough(ctx, src, 1); err == nil {
			t.Fatal("expected SyncThrough error when HEAD attributes fails")
		}
		if a.Failure() != nil {
			t.Fatalf("unexpected sticky Failure() before tail upload dispatch: %v", a.Failure())
		}
		if err := a.SyncThrough(ctx, src, 1); err != nil {
			t.Fatalf("retry SyncThrough after transient HEAD check failure: %v", err)
		}
		reopened, err := OpenLocalArchive(ctx, base, "local")
		if err != nil {
			t.Fatalf("reopen after retry tail: %v", err)
		}
		if reopened.Tip() != 1 {
			t.Fatalf("reopened tip=%d, want 1", reopened.Tip())
		}
	})

	t.Run("ambiguous_tail_upload_sets_sticky_failure_and_recovers", func(t *testing.T) {
		ctx := context.Background()
		base := objstore.NewInMemBucket()
		bucket := &localTailFaultBucket{Bucket: base}
		a, err := CreateLocalArchive(ctx, bucket, "local", localTestBinding(), nil)
		if err != nil {
			t.Fatal(err)
		}
		src := localArchiveSuffix{prefixes: map[quepaxa.Slot][32]byte{0: {}}}
		addDecision(&src, 1, "d1")
		bucket.failAfterTailPut.Store(true)
		if err := a.SyncThrough(ctx, src, 1); err == nil {
			t.Fatal("expected SyncThrough error on ambiguous tail upload")
		}
		if a.Failure() == nil {
			t.Fatal("expected sticky Failure() after ambiguous tail upload")
		}
		reopened, err := OpenLocalArchive(ctx, base, "local")
		if err != nil {
			t.Fatalf("reopen after ambiguous tail upload: %v", err)
		}
		if reopened.Tip() != 1 {
			t.Fatalf("reopened tip=%d, want 1", reopened.Tip())
		}
	})

	t.Run("stale_tail_after_publish_snapshot_does_not_brick_reopen", func(t *testing.T) {
		ctx := context.Background()
		bucket := objstore.NewInMemBucket()
		a, err := CreateLocalArchive(ctx, bucket, "local", localTestBinding(), nil)
		if err != nil {
			t.Fatal(err)
		}
		manager := a.localManager()
		dbPath := filepath.Join(t.TempDir(), "state.db")
		db, err := driver.Open(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		_, err = db.Exec(`CREATE TABLE _rhiza_meta(key TEXT PRIMARY KEY, value TEXT); INSERT INTO _rhiza_meta VALUES ('sql_execution_policy','` + sqlpolicy.Marker() + `'); CREATE TABLE t(v INT); INSERT INTO t VALUES (1)`)
		closeErr := db.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("sqlite setup err=%v close=%v", err, closeErr)
		}
		root, err := manager.CreateLocalFiles(ctx, []checkpoint.Source{{Role: checkpoint.RoleSQLite, Path: dbPath}}, 1)
		if err != nil {
			t.Fatal(err)
		}
		src := localArchiveSuffix{prefixes: map[quepaxa.Slot][32]byte{0: {}}}
		addDecision(&src, 1, "d1")
		if err := a.SyncThrough(ctx, src, 1); err != nil {
			t.Fatal(err)
		}
		p1, ok := a.PrefixHash(1)
		if !ok {
			t.Fatal("missing prefix at slot 1")
		}
		seal := quepaxa.CheckpointSeal{ConfigID: 1, Index: 1, RootHash: root.RootHash, StateHash: root.Hash, PrefixHash: p1, NextLeaderOrder: []quepaxa.NodeID{"local"}}
		encodedSeal, err := quepaxa.EncodeCheckpointSeal(seal)
		if err != nil {
			t.Fatal(err)
		}
		snap := LocalSnapshot{Seal: seal, PortableRoot: root.RootHash, Descriptor: json.RawMessage(`{}`), Decision: quepaxa.DecidedValue{Slot: 2, Value: encodedSeal, Hash: sha256.Sum256(encodedSeal), Certificate: json.RawMessage(`{}`)}}
		if err := StoreLocalSnapshot(ctx, bucket, "local", snap); err != nil {
			t.Fatal(err)
		}
		src.values = append(src.values, snap.Decision)
		src.prefixes[2] = quepaxa.AdvancePrefixHash(src.prefixes[1], 2, snap.Decision.Hash)
		src.tip = 2
		if err := a.SyncThrough(ctx, src, 2); err != nil {
			t.Fatal(err)
		}
		// Simulate a stale writer that raced with PublishSnapshot by writing tail/00000000000000000003
		// with an obsolete PreviousHash before PublishSnapshot reserves TailSeq=3.
		staleTailSeq := a.tailSeq + 1
		if err := a.PublishSnapshot(ctx, snap); err != nil {
			t.Fatal(err)
		}
		if err := bucket.Upload(ctx, fmt.Sprintf("local/tail/%020d", staleTailSeq), strings.NewReader("stale-corrupt-tail")); err != nil {
			t.Fatal(err)
		}
		reopened, err := OpenLocalArchive(ctx, bucket, "local")
		if err != nil {
			t.Fatalf("OpenLocalArchive failed on stale pre-snapshot tail: %v", err)
		}
		if reopened.Tip() != 2 {
			t.Fatalf("reopened tip=%d, want 2", reopened.Tip())
		}
	})
}

func TestLocalArchivePropertyModelAndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	for seed := uint64(1); seed <= 3; seed++ {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, seed*31+7))
			bucket := objstore.NewInMemBucket()
			a, err := CreateLocalArchive(ctx, bucket, "local", localTestBinding(), nil)
			if err != nil {
				t.Fatal(err)
			}
			ckptMgr := a.localManager()
			src := localArchiveSuffix{prefixes: map[quepaxa.Slot][32]byte{0: {}}}
			var nextSlot quepaxa.Slot = 1
			var modelDurableTip quepaxa.Slot
			var latestSnap *LocalSnapshot

			verifyModel := func(view *LocalArchive) {
				t.Helper()
				if view.Tip() != modelDurableTip {
					t.Fatalf("tip=%d, model=%d", view.Tip(), modelDurableTip)
				}
				gotPrefix, ok := view.PrefixHash(modelDurableTip)
				wantPrefix, wantOK := src.PrefixHash(modelDurableTip)
				if !ok || !wantOK || gotPrefix != wantPrefix {
					t.Fatalf("prefix mismatch at tip %d: ok=%t wantOK=%t", modelDurableTip, ok, wantOK)
				}
				start := quepaxa.Slot(1)
				if view.head.Origin != nil {
					start = view.head.Origin.Seal.Index + 1
				}
				if start <= modelDurableTip {
					gotVals := view.DecisionsFrom(start, int(modelDurableTip-start+1))
					wantVals := src.values[start-1 : modelDurableTip]
					if len(gotVals) != len(wantVals) {
						t.Fatalf("decisions len=%d, want %d (start=%d tip=%d)", len(gotVals), len(wantVals), start, modelDurableTip)
					}
					for i := range wantVals {
						if gotVals[i].Slot != wantVals[i].Slot || gotVals[i].Hash != wantVals[i].Hash {
							t.Fatalf("decision %d mismatch: got=(%d,%x) want=(%d,%x)", i, gotVals[i].Slot, gotVals[i].Hash, wantVals[i].Slot, wantVals[i].Hash)
						}
					}
				}
			}

			for step := 0; step < 30; step++ {
				op := rng.IntN(5)
				switch op {
				case 0, 1: // SyncThrough 1..3 new decisions
					count := 1 + rng.IntN(3)
					for k := 0; k < count; k++ {
						val := []byte(fmt.Sprintf("seed-%d-slot-%d", seed, nextSlot))
						dec := quepaxa.DecidedValue{Slot: nextSlot, Value: val, Hash: sha256.Sum256(val), Certificate: json.RawMessage(`{}`)}
						src.values = append(src.values, dec)
						src.prefixes[nextSlot] = quepaxa.AdvancePrefixHash(src.prefixes[nextSlot-1], nextSlot, dec.Hash)
						src.tip = nextSlot
						nextSlot++
					}
					if err := a.SyncThrough(ctx, src, src.tip); err != nil {
						t.Fatalf("step %d SyncThrough: %v", step, err)
					}
					modelDurableTip = src.tip
				case 2: // PublishSnapshot at current durable tip
					if modelDurableTip == 0 || (latestSnap != nil && latestSnap.Seal.Index >= modelDurableTip) {
						continue
					}
					dbPath := filepath.Join(t.TempDir(), fmt.Sprintf("s_%d_%d.db", seed, step))
					db, err := driver.Open(dbPath)
					if err != nil {
						t.Fatal(err)
					}
					_, err = db.Exec(`CREATE TABLE _rhiza_meta(key TEXT PRIMARY KEY, value TEXT); INSERT INTO _rhiza_meta VALUES ('sql_execution_policy','` + sqlpolicy.Marker() + `'); CREATE TABLE payload(v INT)`)
					if err == nil {
						_, err = db.Exec(`INSERT INTO payload VALUES (?)`, int(modelDurableTip))
					}
					closeErr := db.Close()
					if err != nil || closeErr != nil {
						t.Fatalf("sqlite err=%v close=%v", err, closeErr)
					}
					root, err := ckptMgr.CreateLocalFiles(ctx, []checkpoint.Source{{Role: checkpoint.RoleSQLite, Path: dbPath}}, uint64(modelDurableTip))
					if err != nil {
						t.Fatal(err)
					}
					p, ok := a.PrefixHash(modelDurableTip)
					if !ok {
						t.Fatalf("missing prefix at %d", modelDurableTip)
					}
					seal := quepaxa.CheckpointSeal{ConfigID: 1, Index: modelDurableTip, RootHash: root.RootHash, StateHash: root.Hash, PrefixHash: p, NextLeaderOrder: []quepaxa.NodeID{"local"}}
					encoded, err := quepaxa.EncodeCheckpointSeal(seal)
					if err != nil {
						t.Fatal(err)
					}
					sealSlot := nextSlot
					nextSlot++
					sealDec := quepaxa.DecidedValue{Slot: sealSlot, Value: encoded, Hash: sha256.Sum256(encoded), Certificate: json.RawMessage(`{}`)}
					src.values = append(src.values, sealDec)
					src.prefixes[sealSlot] = quepaxa.AdvancePrefixHash(src.prefixes[sealSlot-1], sealSlot, sealDec.Hash)
					src.tip = sealSlot
					snap := LocalSnapshot{Seal: seal, PortableRoot: root.RootHash, Descriptor: json.RawMessage(`{}`), Decision: sealDec}
					if err := StoreLocalSnapshot(ctx, bucket, "local", snap); err != nil {
						t.Fatal(err)
					}
					if err := a.SyncThrough(ctx, src, sealSlot); err != nil {
						t.Fatal(err)
					}
					modelDurableTip = sealSlot
					if err := a.PublishSnapshot(ctx, snap); err != nil {
						t.Fatalf("step %d PublishSnapshot: %v", step, err)
					}
					latestSnap = &snap
				case 3: // GarbageCollect(keep=2, grace=0) with optional PinView
					var pin *LocalRestorePin
					if rng.IntN(2) == 0 {
						pin, err = a.PinView(ctx, fmt.Sprintf("pin-%d-%d", seed, step), time.Minute)
						if err != nil {
							t.Fatalf("PinView: %v", err)
						}
					}
					if err := a.GarbageCollect(ctx, 2, 0); err != nil {
						t.Fatalf("step %d GarbageCollect: %v", step, err)
					}
					if pin != nil {
						if err := pin.Close(ctx); err != nil {
							t.Fatalf("pin.Close: %v", err)
						}
					}
				case 4: // Simulate crash/reopen
					reopened, err := OpenLocalArchive(ctx, bucket, "local")
					if err != nil {
						t.Fatalf("step %d OpenLocalArchive: %v", step, err)
					}
					verifyModel(reopened)
					a = reopened
				}
				verifyModel(a)
			}
		})
	}
}
