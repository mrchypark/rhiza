package node

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

type guardCostBucket struct {
	objstore.Bucket
	heads atomic.Int64
}

func (b *guardCostBucket) Attributes(ctx context.Context, key string) (objstore.ObjectAttributes, error) {
	if key == "reads/archive/head.bin" {
		b.heads.Add(1)
	}
	return b.Bucket.Attributes(ctx, key)
}

// Mirror TestReadGuardLiveQuorumHeadOutage with a published seed.
func guardCostServer(b *testing.B, mode types.ObjectStoreDurability) (*network.Server, *guardCostBucket) {
	n := New(&types.ExecutionConfig{ObjStoreDurability: mode})
	n.core = managedAppendOnlyMembershipCores(b)["n1"]
	bucket := &guardCostBucket{Bucket: objstore.NewInMemBucket()}
	b.Cleanup(func() { _ = bucket.Close() })
	archive, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, "reads", 1, types.ValidateManagedGraphExecutionPolicy)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(archive.Close)
	n.archive = archive
	mat, err := materializer.OpenManagedSQLKVGraphWithAppendOnlyOriginals(filepath.Join(b.TempDir(), "sqlite.db"), 1, types.DefaultIdempotencyWindowSlots)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { mat.Close() })
	s, err := network.NewServerForPolicy(n.core, mat, "reads", true, nil, sqlpolicy.ManagedGraphRequestMaterializationPolicy, func() bool { return true })
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { s.Close() })
	ack, err := s.Execute(b.Context(), network.ExecuteRequest{RequestID: "seed", SQL: "CREATE TABLE guarded(id INTEGER PRIMARY KEY)"})
	if err != nil || ack.Slot != 1 {
		b.Fatalf("seed: %+v %v", ack, err)
	}
	if err := archive.SyncThrough(b.Context(), n.core, 1); err != nil {
		b.Fatal(err)
	}
	n.managedStartup = &ManagedStartupConfig{ExperimentalGenerationGuard: true, BootstrapMember: true,
		Identity: ManagedStartupIdentity{Fresh: true, ApplicationProtocol: sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol}}
	n.installManagedGenerationGuard(s)
	if mode == types.ObjectStoreDurabilityBeforeAck {
		s.SetDurabilityBarrier(func(ctx context.Context, slot quepaxa.Slot) error {
			if err := n.core.EnsureDurable(slot); err != nil {
				return err
			}
			return archive.SyncThrough(ctx, n.core, slot)
		})
	}
	return s, bucket
}

func BenchmarkGuardedRead(b *testing.B) {
	for _, mode := range []types.ObjectStoreDurability{types.ObjectStoreDurabilityBeforeAck, types.ObjectStoreDurabilityAsync} {
		for _, kind := range []string{"SQL", "KV", "Graph"} {
			b.Run(string(mode)+"/"+kind, func(b *testing.B) {
				s, bucket := guardCostServer(b, mode)
				ctx := b.Context()
				b.ReportAllocs()
				bucket.heads.Store(0)
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						var err error
						switch kind {
						case "SQL":
							_, err = s.Query(ctx, network.QueryRequest{SQL: "SELECT 1", Consistency: "linearizable"})
						case "KV":
							_, err = s.KVGet(ctx, network.KVGetRequest{Key: "missing", Consistency: "linearizable"})
						case "Graph":
							_, err = s.GraphQuery(ctx, network.GraphQueryRequest{Cypher: "RETURN 1 AS n", Consistency: "linearizable"})
						}
						if err != nil {
							b.Error(err)
							return
						}
					}
				})
				b.StopTimer()
				if count := bucket.heads.Load(); count > 0 {
					b.ReportMetric(float64(count)/float64(b.N), "head-attrs/op")
				} else {
					b.Fatal("no archive HEAD observations")
				}
			})
		}
	}
}
