package node

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

type readGuardBucket struct {
	objstore.Bucket
	offline atomic.Bool
	probes  atomic.Int64
}

func (b *readGuardBucket) Attributes(ctx context.Context, key string) (objstore.ObjectAttributes, error) {
	if b.offline.Load() && key == "reads/archive/head.bin" {
		b.probes.Add(1)
		return objstore.ObjectAttributes{}, errors.New("test HEAD unavailable")
	}
	return b.Bucket.Attributes(ctx, key)
}

func TestReadGuardLiveQuorumHeadOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	n := New(&types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityAsync})
	n.core = managedAppendOnlyMembershipCores(t)["n1"]
	bucket := &readGuardBucket{Bucket: objstore.NewInMemBucket()}
	defer bucket.Close()
	archive, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, "reads", 1, types.ValidateManagedGraphExecutionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	n.archive = archive
	mat, err := materializer.OpenManagedSQLKVGraphWithAppendOnlyOriginals(filepath.Join(t.TempDir(), "sqlite.db"), 1, types.DefaultIdempotencyWindowSlots)
	if err != nil {
		t.Fatal(err)
	}
	defer mat.Close()
	s, err := network.NewServerForPolicy(n.core, mat, "reads", true, nil, sqlpolicy.ManagedGraphRequestMaterializationPolicy, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ack, err := s.Execute(ctx, network.ExecuteRequest{RequestID: "seed", SQL: "CREATE TABLE guarded(id INTEGER PRIMARY KEY)"})
	if err != nil || ack.Slot != 1 {
		t.Fatalf("seed: %+v %v", ack, err)
	}
	if err := archive.SyncThrough(ctx, n.core, 1); err != nil {
		t.Fatal(err)
	}
	// Compare identical applied snapshots with a live quorum and a cached,
	// unsealed HEAD. Only cross-generation reads require live remote authority.
	read := func(consistency string, want error, probes int64) {
		t.Helper()
		before := bucket.probes.Load()
		sql, sqlErr := s.Query(ctx, network.QueryRequest{SQL: "SELECT 1", Consistency: consistency})
		kv, kvErr := s.KVGet(ctx, network.KVGetRequest{Key: "missing", Consistency: consistency})
		graph, graphErr := s.GraphQuery(ctx, network.GraphQueryRequest{Cypher: "RETURN 1 AS n", Consistency: consistency})
		for _, got := range []error{sqlErr, kvErr, graphErr} {
			if !errors.Is(got, want) {
				t.Fatalf("%s: SQL=%v KV=%v Graph=%v, want %v", consistency, sqlErr, kvErr, graphErr, want)
			}
		}
		var slot uint64 = 1
		if want != nil {
			slot = 0
		}
		if sql.AppliedSlot != slot || kv.AppliedSlot != slot || graph.AppliedSlot != slot {
			t.Fatalf("%s: applied SQL=%d KV=%d Graph=%d, want %d", consistency, sql.AppliedSlot, kv.AppliedSlot, graph.AppliedSlot, slot)
		}
		if got := bucket.probes.Load() - before; got != probes {
			t.Fatalf("%s: HEAD probes=%d, want %d", consistency, got, probes)
		}
	}
	bucket.offline.Store(true)
	read("linearizable", nil, 0)
	n.managedStartup = &ManagedStartupConfig{ExperimentalGenerationGuard: true, BootstrapMember: true,
		Identity: ManagedStartupIdentity{Fresh: true, ApplicationProtocol: sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol}}
	n.installManagedGenerationGuard(s)
	read("local", nil, 0)
	read("linearizable", network.ErrDurabilityUnavailable, 3)
	bucket.offline.Store(false)
	read("linearizable", nil, 0)
}
