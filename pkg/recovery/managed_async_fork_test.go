package recovery

import (
	"bytes"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

func TestManagedAsyncForkRestoresOnlyPublishedPrefix(t *testing.T) {
	testManagedPublishedPrefix(t, nil)
}

// Measure one incremental publication after an identical warm-up. Exclude
// registration, cold start and cleanup from both time and object counts.
func BenchmarkManagedArchiveFormats(b *testing.B) {
	src, err := newArchiveMemorySource(2, 512)
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct{ name, codec string }{
		{"default", ""}, {"S2", ArchiveCodecS2}, {"inline", ArchiveCodecInlineS2},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var puts, gets, attrs, uploaded uint64
			b.StopTimer()
			for range b.N {
				counter := &archiveMemoryMetricsBucket{Bucket: objstore.NewInMemBucket()}
				m, err := NewAppendOnlyManager(counter, "bench", 1)
				if err != nil {
					b.Fatal(err)
				}
				registerArchiveCodec(b, m, []quepaxa.Member{{ID: "bench", PublicKey: testPublicKey("bench")}}, "before-ack", tc.codec)
				if err := m.syncNow(b.Context(), src, 1); err != nil {
					b.Fatal(err)
				}
				counter.puts.Store(0)
				counter.gets.Store(0)
				counter.attributes.Store(0)
				counter.uploadedBytes.Store(0)
				b.StartTimer()
				err = m.syncNow(b.Context(), src, 2)
				b.StopTimer()
				m.Close()
				if err != nil {
					b.Fatal(err)
				}
				if err := counter.Close(); err != nil {
					b.Fatal(err)
				}
				puts += counter.puts.Load()
				gets += counter.gets.Load()
				attrs += counter.attributes.Load()
				uploaded += counter.uploadedBytes.Load()
			}
			b.ReportMetric(float64(puts)/float64(b.N), "PUT/op")
			b.ReportMetric(float64(gets)/float64(b.N), "GET/op")
			b.ReportMetric(float64(attrs)/float64(b.N), "ATTR/op")
			b.ReportMetric(float64(uploaded)/float64(b.N), "uploaded-B/op")
		})
	}
}

func TestManagedGuardOnlyIndexedForkAndReadOnlyRestore(t *testing.T) {
	testManagedPublishedPrefix(t, []types.GraphNodePropertyIndex{{Label: "Item", Property: "id"}})
}

func testManagedPublishedPrefix(t *testing.T, indexes []types.GraphNodePropertyIndex) {
	for _, codec := range []string{"", ArchiveCodecS2, ArchiveCodecInlineS2} {
		t.Run("codec="+codec, func(t *testing.T) { testManagedCodecPrefix(t, indexes, codec) })
	}
}

func testManagedCodecPrefix(t *testing.T, indexes []types.GraphNodePropertyIndex, codec string) {
	t.Helper()
	ctx := t.Context()
	const policy = sqlpolicy.ManagedGraphRequestMaterializationPolicy
	for _, mode := range []string{"async", "before-ack"} {
		t.Run(mode, func(t *testing.T) {
			f := newGraphArchiveFixture(t, false, mode, codec, indexes...)
			target := quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{{ID: "fresh", PublicKey: testPublicKey("fresh")}}}
			o := ForkOptions{SourcePrefix: "mixed", TargetPrefix: "fresh", SourceBootstrap: f.bootstrap,
				LocalGraphNodePropertyIndexes: indexes,
				TargetMembers:                 target.Members, TargetMembership: NewMembershipRecord("fresh", target.Members, mode),
				OperationID: "published-cut", ApplicationProtocol: preparedGraphApplicationProtocol}
			if err := VerifyManagedForkSource(ctx, f.bucket, o); err == nil {
				t.Fatal("accepted absent or mismatched source registration")
			}
			o.TargetMembership.ArchiveCodec = codec
			if codec == "" {
				registerArchiveCodec(t, f.archive, f.bootstrap.Members, mode, codec)
			}
			published := f.archive.Tip()
			if published != f.core.Tip() {
				t.Fatal("published fixture tip mismatch")
			}
			original, found, err := f.state.RetainedRequestOriginal(ctx, types.MutationGraph, "suffix")
			if err != nil || !found || original.Receipt.Slot != uint64(published) || original.Receipt.Status != types.MutationCommitted {
				t.Fatalf("published original: %v", err)
			}
			if mode == "async" {
				value, err := types.EncodeManagedGraphExecution(types.GraphCommand{RequestID: "local-only", Cypher: "CREATE (:Item {id: 'local-only'})"})
				if err != nil {
					t.Fatal(err)
				}
				f.propose(t, value)
				if err := f.core.EnsureDurable(published + 1); err != nil {
					t.Fatal(err)
				}
				local, found, err := f.state.RetainedRequestOriginal(ctx, types.MutationGraph, "local-only")
				if err != nil || !found || local.Receipt.Slot != uint64(published+1) || local.Receipt.Status != types.MutationCommitted || f.archive.Tip() != published {
					t.Fatalf("expected locally durable unpublished N+1: %v", err)
				}
				if rows, err := f.state.GraphQuery(ctx, "MATCH (n:Item) RETURN n.id", nil); err != nil || len(rows.Rows) != 3 {
					t.Fatalf("local graph missing N+1: %v", err)
				}
			}
			wrong := o
			if mode == "async" {
				wrong.TargetMembership.Durability = "before-ack"
			} else {
				wrong.TargetMembership.Durability = "async"
			}
			if err := VerifyManagedForkSource(ctx, f.bucket, wrong); err == nil {
				t.Fatal("mixed durability passed preflight")
			}
			if err := VerifyManagedForkSource(ctx, f.bucket, o); err != nil {
				t.Fatalf("matching source failed preflight: %v", err)
			}
			if err := f.archive.CheckUnsealed(ctx); err != nil {
				t.Fatalf("preflight changed source seal: %v", err)
			}
			if len(indexes) != 0 {
				// GuardOnly must discover a policy mismatch in rehearsal, before
				// irreversible sealing. Keep a private copy in the captured view.
				policyCopy := append([]types.GraphNodePropertyIndex(nil), indexes...)
				source, err := OpenReadOnlyViewForApplicationProtocol(ctx, f.bucket, o.SourcePrefix, 1, f.bootstrap, policy, f.window, o.ApplicationProtocol, false, policyCopy...)
				if err != nil {
					t.Fatal(err)
				}
				policyCopy[0].Property = "other"
				if _, err := PrepareReadOnlyRestoreForPolicy(ctx, source, filepath.Join(t.TempDir(), "rehearsal"), policy, f.window); err != nil {
					t.Fatal(err)
				}
				wrongView, err := OpenReadOnlyViewForApplicationProtocol(ctx, f.bucket, o.SourcePrefix, 1, f.bootstrap, policy, f.window, o.ApplicationProtocol, false, policyCopy...)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := PrepareReadOnlyRestoreForPolicy(ctx, wrongView, filepath.Join(t.TempDir(), "mismatch"), policy, f.window); err == nil {
					t.Fatal("rehearsal accepted a changed index policy")
				}
				if err := f.archive.CheckUnsealed(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.archive.SealForRecovery(ctx, o.OperationID); err != nil {
				t.Fatal(err)
			}
			if err := f.archive.VerifyRecoverySeal(ctx, o.OperationID); err != nil {
				t.Fatal(err)
			}
			if _, err := Fork(ctx, f.bucket, wrong); err == nil {
				t.Fatal("mixed durability fork accepted")
			}
			if len(indexes) != 0 {
				bad := o
				bad.LocalGraphNodePropertyIndexes = []types.GraphNodePropertyIndex{{Label: "Item", Property: "wrong"}}
				if _, err := Fork(ctx, f.bucket, bad); err == nil {
					t.Fatal("first fork accepted a different graph index policy")
				}
				if bound, err := f.bucket.Exists(ctx, forkKey(o.SourcePrefix, "archive/managed-recovery-target.json")); err != nil || bound {
					t.Errorf("wrong policy reserved source: bound=%v err=%v", bound, err)
				}
				if err := ensureForkTargetEmpty(ctx, f.bucket, o.TargetPrefix); err != nil {
					t.Errorf("wrong policy reserved target: %v", err)
				}
			}
			cut, err := Fork(ctx, f.bucket, o)
			if err != nil || cut.Tip != uint64(published) {
				t.Fatalf("fork cut %d want %d: %v", cut.Tip, published, err)
			}
			if err := VerifyManagedForkTarget(ctx, f.bucket, o, cut); err != nil {
				t.Fatal(err)
			}
			if _, err := Fork(ctx, f.bucket, wrong); err == nil {
				t.Fatal("mixed durability resumed an existing target")
			}
			if retry, err := Fork(ctx, f.bucket, o); err != nil || retry != cut {
				t.Fatalf("resume: %+v want %+v: %v", retry, cut, err)
			}
			_, pin, err := ReadGenerationAnchor(ctx, f.bucket, o.TargetPrefix)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := VerifyGenerationAnchorForPolicy(ctx, f.bucket, o.TargetPrefix, wrong.TargetMembership, pin, policy); err == nil {
				t.Fatal("anchor accepted under different durability")
			}
			if len(indexes) > 0 {
				missing := o
				missing.LocalGraphNodePropertyIndexes = nil
				if _, err := Fork(ctx, f.bucket, missing); err == nil {
					t.Fatal("resumed indexed fork without policy")
				}
				if _, err := VerifyGenerationAnchorForPolicy(ctx, f.bucket, o.TargetPrefix, o.TargetMembership, pin, policy); err == nil {
					t.Fatal("verified indexed generation without policy")
				}
			}
			if _, err := VerifyGenerationAnchorForPolicy(ctx, f.bucket, o.TargetPrefix, o.TargetMembership, pin, policy, indexes...); err != nil {
				t.Fatal(err)
			}
			view, err := OpenReadOnlyViewForApplicationProtocol(ctx, f.bucket, o.TargetPrefix, 1, target, policy, f.window, o.ApplicationProtocol, false, indexes...)
			if err != nil || view.Tip() != published || view.Base() != published {
				t.Fatalf("invalid restored view: %v", err)
			}
			head, err := decodeHead(view.CapturedHead())
			if err != nil || head.InlineFormat != (codec == ArchiveCodecInlineS2) {
				t.Fatalf("wrong successor envelope: %v", err)
			}
			restored, err := PrepareReadOnlyRestoreForPolicy(ctx, view, filepath.Join(t.TempDir(), "restored"), policy, f.window)
			if err != nil {
				t.Fatal(err)
			}
			m, err := materializer.OpenManagedSQLKVGraphWithAppendOnlyOriginals(restored.SQLitePath, 1, f.window)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			if err := m.ConfigureLocalGraphNodePropertyIndexes(indexes); err != nil {
				t.Fatal(err)
			}
			if got, found, err := m.RetainedRequestOriginal(ctx, types.MutationGraph, "suffix"); err != nil || !found || !reflect.DeepEqual(got, original) {
				t.Fatalf("published original or receipt changed: %v", err)
			}
			if _, found, err := m.RetainedRequestOriginal(ctx, types.MutationGraph, "local-only"); err != nil || found {
				t.Fatalf("unpublished original survived: %v", err)
			}
			if _, found, err := m.GraphMutationReceipt(ctx, "local-only"); err != nil || found {
				t.Fatalf("unpublished receipt survived: %v", err)
			}
			rows, err := m.GraphQuery(ctx, "MATCH (n:Item) RETURN n.id ORDER BY n.id", nil)
			if err != nil || len(rows.Rows) != 2 || rows.Rows[0][0] != "base" || rows.Rows[1][0] != "suffix" {
				t.Fatalf("restored wrong graph: %+v %v", rows, err)
			}
		})
	}
}

func registerArchiveCodec(t testing.TB, m *Manager, members []quepaxa.Member, mode, codec string) {
	t.Helper()
	reg := NewMembershipRecord(m.prefix, members, mode)
	reg.ArchiveCodec = codec
	if err := m.bucket.Upload(t.Context(), m.key("voters/membership.json"), bytes.NewReader(mustJSON(reg)), objstore.WithIfNotExists()); err != nil {
		t.Fatal(err)
	}
	if codec != "" {
		if err := m.enableArchiveCodec(t.Context(), codec); err != nil {
			t.Fatal(err)
		}
	}
}

func TestManagedReadOnlySealedSourceFork(t *testing.T) {
	ctx := t.Context()
	f := newGraphArchiveFixture(t, false, "before-ack", "")
	registerArchiveCodec(t, f.archive, f.bootstrap.Members, "before-ack", "")
	t1Members := []quepaxa.Member{{ID: "seed-a", PublicKey: testPublicKey("seed-a")}}
	o1 := ForkOptions{
		SourcePrefix:         "mixed",
		TargetPrefix:         "seed-a",
		SourceBootstrap:      f.bootstrap,
		TargetMembers:        t1Members,
		TargetMembership:     NewMembershipRecord("seed-a", t1Members, "before-ack"),
		OperationID:          "seed-op-1",
		ApplicationProtocol:  preparedGraphApplicationProtocol,
		ReadOnlySealedSource: true,
	}
	// 1. Unsealed source must be rejected (ReadOnlySealedSource never seals source).
	if _, err := Fork(ctx, f.bucket, o1); err == nil {
		t.Fatal("ReadOnlySealedSource must reject unsealed source archive")
	}
	// 2. Seal source under an unrelated prior DR operation.
	if err := f.archive.SealForRecovery(ctx, "prior-dr-op"); err != nil {
		t.Fatalf("SealForRecovery(prior-dr-op): %v", err)
	}
	// 2b. Empty or whitespace OperationID must fail closed before writing anything to targetPrefix.
	for _, badOp := range []string{"", "   "} {
		bad := o1
		bad.TargetPrefix = "seed-bad-op"
		bad.OperationID = badOp
		if _, err := Fork(ctx, f.bucket, bad); err == nil {
			t.Fatalf("ReadOnlySealedSource must reject OperationID=%q", badOp)
		}
		if exists, err := f.bucket.Exists(ctx, "seed-bad-op/fork/intent.json"); err != nil || exists {
			t.Fatalf("rejected empty OperationID polluted targetPrefix: exists=%v err=%v", exists, err)
		}
	}
	// 2c. Non-managed Fork with ReadOnlySealedSource must fail closed.
	if _, err := Fork(ctx, f.bucket, ForkOptions{
		SourcePrefix:         "mixed",
		TargetPrefix:         "seed-non-managed",
		OperationID:          "non-managed-op",
		ReadOnlySealedSource: true,
	}); err == nil {
		t.Fatal("non-managed Fork with ReadOnlySealedSource must fail closed")
	}
	// 3. ReadOnlySealedSource succeeds from the foreign-sealed source without mutating sourcePrefix.
	res1, err := Fork(ctx, f.bucket, o1)
	if err != nil {
		t.Fatalf("Fork(ReadOnlySealedSource #1): %v", err)
	}
	if exists, err := f.bucket.Exists(ctx, "mixed/archive/managed-recovery-target.json"); err != nil || exists {
		t.Fatalf("ReadOnlySealedSource must not write managed-recovery-target.json on source: exists=%v err=%v", exists, err)
	}
	// 4. Idempotent retry of the same seed operation succeeds with identical result.
	res1Retry, err := Fork(ctx, f.bucket, o1)
	if err != nil || res1Retry != res1 {
		t.Fatalf("idempotent retry mismatch: got=%+v want=%+v err=%v", res1Retry, res1, err)
	}
	// 5. A second independent target can also seed from the same sealed source.
	t2Members := []quepaxa.Member{{ID: "seed-b", PublicKey: testPublicKey("seed-b")}}
	o2 := ForkOptions{
		SourcePrefix:         "mixed",
		TargetPrefix:         "seed-b",
		SourceBootstrap:      f.bootstrap,
		TargetMembers:        t2Members,
		TargetMembership:     NewMembershipRecord("seed-b", t2Members, "before-ack"),
		OperationID:          "seed-op-2",
		ApplicationProtocol:  preparedGraphApplicationProtocol,
		ReadOnlySealedSource: true,
	}
	res2, err := Fork(ctx, f.bucket, o2)
	if err != nil || res2.Tip != res1.Tip || res2.PrefixHash != res1.PrefixHash {
		t.Fatalf("second independent seed failed: res2=%+v res1=%+v err=%v", res2, res1, err)
	}
}
