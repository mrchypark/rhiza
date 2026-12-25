package node

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	thanosobjstore "github.com/thanos-io/objstore"
)

type m5HeadCountingBucket struct {
	thanosobjstore.Bucket
	clusterPrefix string
	heads         atomic.Int64
}

func (b *m5HeadCountingBucket) Attributes(ctx context.Context, name string) (thanosobjstore.ObjectAttributes, error) {
	if name == path.Join(b.clusterPrefix, "archive/head.bin") {
		b.heads.Add(1)
	}
	return b.Bucket.Attributes(ctx, name)
}

func (b *m5HeadCountingBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	if name == path.Join(b.clusterPrefix, "archive/head.bin") {
		b.heads.Add(1)
	}
	return b.Bucket.Get(ctx, name)
}

func setupGuardedAsyncManagedSQLNode(t *testing.T, clusterName string, leaseTTL time.Duration) (*Node, *m5HeadCountingBucket) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := newManagedAdmissionPrefix(
		t,
		clusterName,
		sqlpolicy.ManagedRequestMaterializationPolicy,
		sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol,
		types.ValidateManagedKVExecutionPolicy,
		0,
		true,
	)
	f.transport.releaseAll()
	n := f.node
	n.config.GenerationGuardLeaseTTL = leaseTTL
	n.config.AdmissionLeaseTTL = -1 // isolate generation-guard behavior in this helper

	probe := &m5HeadCountingBucket{Bucket: thanosobjstore.NewInMemBucket(), clusterPrefix: clusterName}
	t.Cleanup(func() { _ = probe.Close() })
	archive, err := recovery.NewAppendOnlyManagerWithValueValidator(probe, clusterName, 1, types.ValidateManagedKVExecutionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(archive.Close)
	n.archive = archive
	n.guardArchiveBootstrap()

	bucket, err := objectstore.NewBucket(objectstore.Config{Provider: objectstore.ProviderFilesystem, FilesystemDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bucket.Close() })
	n.bucket = bucket

	want, prefix, err := n.managedSQLScope(n.managedStartup.Identity)
	if err != nil {
		t.Fatal(err)
	}
	if err := matchVoterRegistration(ctx, bucket, path.Join(prefix, "voters/managed-sql-initialization.json"), want, nil); err != nil {
		t.Fatal(err)
	}
	// Seed initial barrier and HEAD so steady-state writes start with an observed HEAD.
	n.managedGraphInitialRootDone = make(chan struct{})
	if err := n.publishManagedAppendOnlyCheckpoint(ctx); err != nil {
		t.Fatalf("seed initial archive HEAD: %v", err)
	}
	return n, probe
}

func TestGuardedAsyncWriteGenerationLeaseAndLiveBypasses(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("lease-enabled", func(t *testing.T) {
		n, probe := setupGuardedAsyncManagedSQLNode(t, "m5-gen-lease-on", 2*time.Second)

		// First application write records application start and establishes/observes HEAD.
		ack, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "create-tbl",
			SQL:       "CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT)",
		})
		if err != nil || ack.Status != types.MutationCommitted {
			t.Fatalf("first write: ack=%+v err=%v", ack, err)
		}
		if !n.managedArchiveHeadObserved.Load() || !n.managedApplicationStartDone.Load() {
			t.Fatalf("expected observed HEAD and app start: headObserved=%t appStart=%t",
				n.managedArchiveHeadObserved.Load(), n.managedApplicationStartDone.Load())
		}

		// Prime the lease after application start, then measure steady-state writes.
		if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "prime-lease",
			SQL:       "INSERT INTO items VALUES (0, 'prime')",
		}); err != nil {
			t.Fatalf("prime write: %v", err)
		}

		probe.heads.Store(0)
		beforeSyncs := n.wal.SyncCount()
		for i := 1; i <= 5; i++ {
			id := fmt.Sprintf("async-%d", i)
			resp, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
				RequestID: id,
				SQL:       fmt.Sprintf("INSERT INTO items VALUES (%d, '%s')", i, id),
			})
			if err != nil || resp.Status != types.MutationCommitted {
				t.Fatalf("async write %d: resp=%+v err=%v", i, resp, err)
			}
		}
		if heads := probe.heads.Load(); heads != 0 {
			t.Fatalf("steady-state async writes performed %d HEAD checks, want 0 within 250ms lease", heads)
		}
		// EnsureLoggedThrough must not perform fsync #2 on the proposer WAL.
		// Each Propose performs at most 2 WAL syncs (stageValue + Record);
		// EnsureDurableThrough would add a 3rd sync per write.
		if syncDelta := n.wal.SyncCount() - beforeSyncs; syncDelta > 10 {
			t.Fatalf("async writes performed %d WAL syncs for 5 writes, want <= 10 (no fsync #2)", syncDelta)
		}

		// Linearizable read MUST always run live CheckUnsealedTip.
		beforeHeads := probe.heads.Load()
		qResp, err := n.QueryManagedSQL(ctx, network.QueryRequest{SQL: "SELECT COUNT(*) FROM items", Consistency: "linearizable"})
		if err != nil || len(qResp.Rows) != 1 {
			t.Fatalf("linearizable query: resp=%+v err=%v", qResp, err)
		}
		if probe.heads.Load() <= beforeHeads {
			t.Fatalf("linearizable query bypassed live HEAD check: before=%d after=%d", beforeHeads, probe.heads.Load())
		}

		// ResolveManagedSQL MUST always run live CheckUnsealedTip.
		beforeHeads = probe.heads.Load()
		res, err := n.ResolveManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "async-5",
			SQL:       "INSERT INTO items VALUES (5, 'async-5')",
		})
		if err != nil || res.State != network.ResolveExecuteRetained {
			t.Fatalf("ResolveManagedSQL: res=%+v err=%v", res, err)
		}
		if probe.heads.Load() <= beforeHeads {
			t.Fatalf("ResolveManagedSQL bypassed live HEAD check: before=%d after=%d", beforeHeads, probe.heads.Load())
		}

		// RequestStatusManaged MUST always run live CheckUnsealedTip.
		beforeHeads = probe.heads.Load()
		st, err := n.RequestStatusManaged(ctx, network.RequestStatusRequest{Kind: "sql", RequestID: "async-5"})
		if err != nil || st.Receipt == nil {
			t.Fatalf("RequestStatusManaged: st=%+v err=%v", st, err)
		}
		if probe.heads.Load() <= beforeHeads {
			t.Fatalf("RequestStatusManaged bypassed live HEAD check: before=%d after=%d", beforeHeads, probe.heads.Load())
		}

		// WithBeforeAckWrite MUST always run live CheckUnsealedTip and archive through the slot.
		beforeHeads = probe.heads.Load()
		baAck, err := n.ExecuteManagedSQL(network.WithBeforeAckWrite(ctx), network.ExecuteRequest{
			RequestID: "before-ack-1",
			SQL:       "INSERT INTO items VALUES (100, 'ba')",
		})
		if err != nil || baAck.Status != types.MutationCommitted {
			t.Fatalf("WithBeforeAckWrite: ack=%+v err=%v", baAck, err)
		}
		if probe.heads.Load() <= beforeHeads || uint64(n.archive.Tip()) < baAck.Slot {
			t.Fatalf("WithBeforeAckWrite did not run live HEAD/archive: heads %d->%d archiveTip=%d slot=%d",
				beforeHeads, probe.heads.Load(), n.archive.Tip(), baAck.Slot)
		}

		// Seal externally; next live read detects seal, invalidates lease, and subsequent async write fails closed.
		sealer, err := recovery.NewAppendOnlyManagerWithValueValidator(probe, "m5-gen-lease-on", 1, types.ValidateManagedKVExecutionPolicy)
		if err != nil {
			t.Fatal(err)
		}
		defer sealer.Close()
		if err := sealer.SealForRecovery(ctx, "sealed-for-test"); err != nil {
			t.Fatal(err)
		}
		if _, err := n.QueryManagedSQL(ctx, network.QueryRequest{SQL: "SELECT 1", Consistency: "linearizable"}); !errors.Is(err, network.ErrDurabilityUnavailable) {
			t.Fatalf("sealed linearizable query err=%v, want ErrDurabilityUnavailable", err)
		}
		if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "after-seal",
			SQL:       "INSERT INTO items VALUES (101, 'nope')",
		}); !errors.Is(err, network.ErrDurabilityUnavailable) {
			t.Fatalf("async write after seal err=%v, want ErrDurabilityUnavailable", err)
		}
	})

	t.Run("lease-disabled-negative-ttl", func(t *testing.T) {
		n, probe := setupGuardedAsyncManagedSQLNode(t, "m5-gen-lease-off", -1)
		if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "create-tbl-off",
			SQL:       "CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT)",
		}); err != nil {
			t.Fatal(err)
		}
		probe.heads.Store(0)
		for i := 1; i <= 3; i++ {
			id := fmt.Sprintf("off-%d", i)
			if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
				RequestID: id,
				SQL:       fmt.Sprintf("INSERT INTO items VALUES (%d, '%s')", i, id),
			}); err != nil {
				t.Fatal(err)
			}
		}
		// Duplicate pre-write HEAD in recordManagedApplicationStart is skipped, leaving 1 live HEAD per write.
		if heads := probe.heads.Load(); heads != 3 {
			t.Fatalf("disabled-lease async writes performed %d HEAD checks for 3 writes, want 3", heads)
		}
	})
}

type m5CountingTransport struct {
	graphReviewTransport
	readTips atomic.Int64
	gateMu   sync.Mutex
	gate     chan struct{}
	entered  chan struct{}
}

func (t *m5CountingTransport) ReadTip(ctx context.Context, to quepaxa.NodeID) (quepaxa.Slot, error) {
	t.readTips.Add(1)
	t.gateMu.Lock()
	gate := t.gate
	entered := t.entered
	t.gateMu.Unlock()
	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return t.graphReviewTransport.ReadTip(ctx, to)
}

func setupCoalescedAdmissionNode(t *testing.T, clusterName string, admissionTTL time.Duration) (*Node, *m5CountingTransport) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	transport := &m5CountingTransport{graphReviewTransport: graphReviewTransport{}}
	clusterID := types.ClusterID(clusterName)
	cluster := quepaxa.Cluster{ConfigID: 1}
	wals := make(map[quepaxa.NodeID]*qlog.WAL, 3)
	for i, id := range []quepaxa.NodeID{"n1", "n2", "n3"} {
		identity := bytes.Repeat([]byte{byte('a' + i)}, 32)
		wal, err := qlog.Open(filepath.Join(t.TempDir(), "wal-"+string(id)))
		if err != nil {
			t.Fatal(err)
		}
		if err := wal.BindIdentity(identity); err != nil {
			_ = wal.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wal.Close() })
		wals[id] = wal
		member := peerMember(string(clusterID), id, string(id)+"-token")
		member.PeerURL = "quic://" + string(id) + ":9090"
		member.WALIdentity = hex.EncodeToString(identity)
		cluster.Members = append(cluster.Members, member)
	}
	memBucket := thanosobjstore.NewInMemBucket()
	t.Cleanup(func() { _ = memBucket.Close() })
	fsBucket, err := objectstore.NewBucket(objectstore.Config{Provider: objectstore.ProviderFilesystem, FilesystemDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fsBucket.Close() })

	var node1 *Node
	for _, member := range cluster.Members {
		config := &types.ExecutionConfig{
			NodeID:                  member.ID,
			ClusterID:               clusterID,
			Members:                 cluster.Members,
			DataDir:                 t.TempDir(),
			ObjStorePrefix:          clusterName,
			ObjStoreProvider:        "filesystem",
			ObjStoreDir:             t.TempDir(),
			ObjStoreDurability:      types.ObjectStoreDurabilityAsync,
			GenerationGuardLeaseTTL: 250 * time.Millisecond,
			AdmissionLeaseTTL:       admissionTTL,
		}
		n := New(config)
		n.managedStartup = &ManagedStartupConfig{
			expectedPolicy:              sqlpolicy.ManagedRequestMaterializationPolicy,
			ExperimentalGenerationGuard: true,
			BootstrapMember:             true,
			Identity: ManagedStartupIdentity{
				ApplicationProtocol: sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol,
				EvidenceFormat:      sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol,
				Fresh:               true,
				Member:              recovery.PreparedStartupIdentity{ClusterUID: string(clusterID), NodeID: string(member.ID)},
			},
		}
		source, memberDigest, err := n.preparedBindingDigestsForProtocol(sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol)
		if err != nil {
			t.Fatal(err)
		}
		planDigest, err := n.ManagedBootstrapPlanDigestForProtocol(source, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol)
		if err != nil {
			t.Fatal(err)
		}
		n.managedStartup.Identity.PhysicalBinding = source
		n.managedStartup.Identity.BootstrapPlanDigest = planDigest
		n.managedStartup.Identity.Member.SourceBinding = source
		n.managedStartup.Identity.Member.ConfigDigest = memberDigest
		manager, err := checkpoint.NewAppendOnlyManagerForPolicy(memBucket, string(clusterID), t.TempDir(), sqlpolicy.ManagedRequestMaterializationPolicy, 1)
		if err != nil {
			t.Fatal(err)
		}
		archive, err := recovery.NewAppendOnlyManagerWithValueValidator(memBucket, string(clusterID), 1, types.ValidateManagedKVExecutionPolicy)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(archive.Close)
		n.checkpoints, n.archive = manager, archive
		walIdentity, err := hex.DecodeString(member.WALIdentity)
		if err != nil {
			t.Fatal(err)
		}
		var identity [32]byte
		copy(identity[:], walIdentity)
		core, err := quepaxa.New(quepaxa.Config{
			NodeID:        member.ID,
			Cluster:       cluster,
			WAL:           wals[member.ID],
			Transport:     transport,
			ValidateValue: types.ValidateManagedKVExecutionPolicy,
			ManagedAppendOnly: &quepaxa.ManagedAppendOnlyConfig{
				Binding: quepaxa.ManagedAppendOnlyBinding{
					ApplicationProtocol: sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol,
					BootstrapPlanDigest: planDigest,
					MemberConfigDigest:  memberDigest,
					Generation:          0,
					WALIdentity:         identity,
				},
				Verify: n.verifyManagedAppendOnlyCandidate,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		core.SetCheckpointValidator(func(ctx context.Context, seal quepaxa.CheckpointSeal) error {
			return manager.Verify(ctx, uint64(seal.Index), seal.RootHash, seal.StateHash)
		})
		n.core, n.wal = core, wals[member.ID]
		transport.graphReviewTransport[member.ID] = core
		if member.ID == "n1" {
			node1 = n
		}
	}
	node1.bucket = fsBucket
	mat, err := node1.openMaterializer(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	node1.material = mat
	t.Cleanup(func() { _ = mat.Close() })
	node1.opened.Store(true)
	node1.managedPeerVerified.Store(true)
	node1.managedInitiallyAdmitted.Store(true)
	node1.managedGraphInitialRootDone = make(chan struct{})
	if err := node1.installInternalApplicationBinding(ctx); err != nil {
		t.Fatal(err)
	}
	profile := network.ManagedPeerProfile{
		ApplicationProtocol: sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol,
		BootstrapPlanDigest: node1.managedStartup.Identity.BootstrapPlanDigest,
		Generation:          0,
	}
	server, err := network.NewServerForManagedProfile(node1.core, mat, clusterID, true, nil, profile)
	if err != nil {
		t.Fatal(err)
	}
	node1.server = server
	t.Cleanup(server.Close)
	node1.installManagedGenerationGuard(server)

	want, prefix, err := node1.managedSQLScope(node1.managedStartup.Identity)
	if err != nil {
		t.Fatal(err)
	}
	if err := matchVoterRegistration(ctx, fsBucket, path.Join(prefix, "voters/managed-sql-initialization.json"), want, nil); err != nil {
		t.Fatal(err)
	}
	// Seed initial barrier and HEAD so steady-state writes start with an observed HEAD.
	if err := node1.publishManagedAppendOnlyCheckpoint(ctx); err != nil {
		t.Fatal(err)
	}
	return node1, transport
}

func TestCoalescedAdmissionAndLeaseInvalidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("coalesce-lease-bypass-invalidate", func(t *testing.T) {
		n, transport := setupCoalescedAdmissionNode(t, "m5-adm-lease-on", 2*time.Second)

		// First write records application start and primes the admission lease.
		if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "adm-init",
			SQL:       "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)",
		}); err != nil {
			t.Fatal(err)
		}

		// Gate ReadTip so 8 concurrent writers coalesce inside admissionChecks.
		gate := make(chan struct{})
		entered := make(chan struct{}, 4)
		transport.gateMu.Lock()
		transport.gate = gate
		transport.entered = entered
		transport.gateMu.Unlock()
		n.invalidateAdmissionLease()
		transport.readTips.Store(0)

		const workers = 8
		errs := make(chan error, workers)
		var wg sync.WaitGroup
		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
					RequestID: fmt.Sprintf("coal-%d", idx),
					SQL:       fmt.Sprintf("INSERT INTO t VALUES (%d, 'c%d')", idx, idx),
				})
				errs <- err
			}(i)
		}
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		// Allow other goroutines to queue in admissionChecks.next before releasing gate.
		time.Sleep(20 * time.Millisecond)
		transport.gateMu.Lock()
		transport.gate = nil
		transport.entered = nil
		transport.gateMu.Unlock()
		close(gate)
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("coalesced write failed: %v", err)
			}
		}
		// Each ReadIndex issues 2 ReadTip calls (to n2, n3). Coalesced batch must use far fewer than 8*2=16.
		if got := transport.readTips.Load(); got >= int64(workers*2) {
			t.Fatalf("expected coalesced ReadIndex across %d concurrent writers, got %d ReadTip calls", workers, got)
		}

		// Steady-state sequential SQL & KV writes within 250ms lease: 0 ReadIndex calls.
		transport.readTips.Store(0)
		for i := 10; i < 13; i++ {
			if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
				RequestID: fmt.Sprintf("seq-sql-%d", i),
				SQL:       fmt.Sprintf("INSERT INTO t VALUES (%d, 's%d')", i, i),
			}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := n.ExecuteManagedKV(ctx, "put", network.KVMutationRequest{
			RequestID: "seq-kv-1", Key: "k1", Value: []byte("v1"),
		}); err != nil {
			t.Fatal(err)
		}
		if got := transport.readTips.Load(); got != 0 {
			t.Fatalf("steady-state async writes performed %d ReadTip calls within lease, want 0", got)
		}

		// WithBeforeAckWrite MUST bypass admission lease and run live ReadIndex.
		if _, err := n.ExecuteManagedSQL(network.WithBeforeAckWrite(ctx), network.ExecuteRequest{
			RequestID: "ba-bypass",
			SQL:       "INSERT INTO t VALUES (99, 'ba')",
		}); err != nil {
			t.Fatal(err)
		}
		if got := transport.readTips.Load(); got == 0 {
			t.Fatal("WithBeforeAckWrite bypassed live ReadIndex")
		}

		// Linearizable Query and ResolveManagedSQL MUST bypass admission lease.
		transport.readTips.Store(0)
		if _, err := n.QueryManagedSQL(ctx, network.QueryRequest{SQL: "SELECT COUNT(*) FROM t", Consistency: "linearizable"}); err != nil {
			t.Fatal(err)
		}
		if transport.readTips.Load() == 0 {
			t.Fatal("linearizable QueryManagedSQL bypassed live ReadIndex")
		}
		transport.readTips.Store(0)
		if _, err := n.ResolveManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "ba-bypass",
			SQL:       "INSERT INTO t VALUES (99, 'ba')",
		}); err != nil {
			t.Fatal(err)
		}
		if transport.readTips.Load() == 0 {
			t.Fatal("ResolveManagedSQL bypassed live ReadIndex")
		}

		// Explicit invalidation forces fresh ReadIndex on next write.
		n.invalidateAdmissionLease()
		transport.readTips.Store(0)
		if _, err := n.ExecuteManagedKV(ctx, "put", network.KVMutationRequest{
			RequestID: "after-inv", Key: "k2", Value: []byte("v2"),
		}); err != nil {
			t.Fatal(err)
		}
		if transport.readTips.Load() == 0 {
			t.Fatal("expected live ReadIndex after admission lease invalidation")
		}

		// Caller cancellation while admission is in flight must leave admissionLease invalidated.
		gate2 := make(chan struct{})
		entered2 := make(chan struct{}, 2)
		transport.gateMu.Lock()
		transport.gate = gate2
		transport.entered = entered2
		transport.gateMu.Unlock()
		cancelCtx, cancelWrite := context.WithCancel(ctx)
		cancelErr := make(chan error, 1)
		go func() {
			_, err := n.ExecuteManagedKV(network.WithBeforeAckWrite(cancelCtx), "put", network.KVMutationRequest{
				RequestID: "cancel-inflight", Key: "k-cancel", Value: []byte("vc"),
			})
			cancelErr <- err
		}()
		select {
		case <-entered2:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		cancelWrite()
		if err := <-cancelErr; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled inflight admission err=%v, want context.Canceled", err)
		}
		transport.gateMu.Lock()
		transport.gate = nil
		transport.entered = nil
		transport.gateMu.Unlock()
		close(gate2)
		if n.admissionLease.Load() != nil {
			t.Fatal("expected admission lease to remain cleared after canceled inflight admission")
		}
		transport.readTips.Store(0)
		if _, err := n.ExecuteManagedKV(ctx, "put", network.KVMutationRequest{
			RequestID: "after-cancel", Key: "k2b", Value: []byte("v2b"),
		}); err != nil {
			t.Fatal(err)
		}
		if transport.readTips.Load() == 0 {
			t.Fatal("expected live ReadIndex after canceled admission")
		}
	})

	t.Run("lease-expiry", func(t *testing.T) {
		n, transport := setupCoalescedAdmissionNode(t, "m5-adm-lease-exp", 20*time.Millisecond)
		if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "adm-exp-init",
			SQL:       "CREATE TABLE t (id INTEGER PRIMARY KEY)",
		}); err != nil {
			t.Fatal(err)
		}
		// Prime the 20ms admission lease, then let it expire.
		if _, err := n.ExecuteManagedKV(ctx, "put", network.KVMutationRequest{
			RequestID: "exp-prime", Key: "k-exp", Value: []byte("v0"),
		}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(35 * time.Millisecond)
		transport.readTips.Store(0)
		if _, err := n.ExecuteManagedKV(ctx, "put", network.KVMutationRequest{
			RequestID: "after-exp", Key: "k3", Value: []byte("v3"),
		}); err != nil {
			t.Fatal(err)
		}
		if transport.readTips.Load() == 0 {
			t.Fatal("expected live ReadIndex after admission lease expiry")
		}
	})

	t.Run("lease-disabled-negative-ttl", func(t *testing.T) {
		n, transport := setupCoalescedAdmissionNode(t, "m5-adm-lease-off", -1)
		if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "adm-off-init",
			SQL:       "CREATE TABLE t (id INTEGER PRIMARY KEY)",
		}); err != nil {
			t.Fatal(err)
		}
		transport.readTips.Store(0)
		for i := 1; i <= 3; i++ {
			if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
				RequestID: fmt.Sprintf("off-%d", i),
				SQL:       fmt.Sprintf("INSERT INTO t VALUES (%d)", i),
			}); err != nil {
				t.Fatal(err)
			}
		}
		if got := transport.readTips.Load(); got < 3 {
			t.Fatalf("disabled admission lease ReadTip calls = %d, want >= 3 (at least 1 quorum peer * 3 writes)", got)
		}
	})
}

func TestLocalBeforeAckWithAsyncWriteImmediateACK(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	cfg := types.ExecutionConfig{
		Local:                true,
		NodeID:               "local",
		ClusterID:            "local-async-ctx",
		DataDir:              t.TempDir(),
		ObjStoreProvider:     "filesystem",
		ObjStoreDir:          t.TempDir(),
		ObjStoreDurability:   types.ObjectStoreDurabilityBeforeAck,
		ObjStoreSyncInterval: time.Hour,
		CheckpointInterval:   time.Hour,
	}
	n := New(&cfg)
	if err := n.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Shutdown() }()

	if _, err := n.server.Execute(ctx, network.ExecuteRequest{
		RequestID: "schema",
		SQL:       "CREATE TABLE local_items (id INTEGER PRIMARY KEY, v TEXT)",
	}); err != nil {
		t.Fatal(err)
	}

	// Hold localSnapshotMu so any syncLocalBackupThrough call blocks deterministically.
	n.localSnapshotMu.Lock()
	unlocked := false
	defer func() {
		if !unlocked {
			n.localSnapshotMu.Unlock()
		}
	}()

	// WithAsyncWrite on a Local BeforeAck node must ACK immediately without waiting for local backup.
	asyncAck, err := n.server.Execute(network.WithAsyncWrite(ctx), network.ExecuteRequest{
		RequestID: "fast-async",
		SQL:       "INSERT INTO local_items VALUES (2, 'async')",
	})
	if err != nil || asyncAck.Status != types.MutationCommitted {
		t.Fatalf("Local WithAsyncWrite failed: ack=%+v err=%v", asyncAck, err)
	}
	qResp, err := n.server.Query(ctx, network.QueryRequest{SQL: "SELECT v FROM local_items WHERE id = 2", Consistency: "local"})
	if err != nil || len(qResp.Rows) != 1 {
		t.Fatalf("query after Local WithAsyncWrite: resp=%+v err=%v", qResp, err)
	}
	if uint64(n.localBackup.Tip()) >= asyncAck.Slot {
		t.Fatalf("local backup unexpectedly advanced while lock held: backupTip=%d asyncSlot=%d", n.localBackup.Tip(), asyncAck.Slot)
	}

	// Normal BeforeAck write on the same Local node must block until localSnapshotMu is released.
	baDone := make(chan error, 1)
	go func() {
		_, err := n.server.Execute(ctx, network.ExecuteRequest{
			RequestID: "blocked-before-ack",
			SQL:       "INSERT INTO local_items VALUES (1, 'ba')",
		})
		baDone <- err
	}()
	select {
	case err := <-baDone:
		t.Fatalf("BeforeAck write completed unexpectedly while local backup lock held: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	n.localSnapshotMu.Unlock()
	unlocked = true
	if err := <-baDone; err != nil {
		t.Fatalf("blocked BeforeAck write failed after unlock: %v", err)
	}
	if uint64(n.localBackup.Tip()) < asyncAck.Slot {
		t.Fatalf("local backup tip=%d did not cover async slot=%d after unlock", n.localBackup.Tip(), asyncAck.Slot)
	}
}

func TestThresholdArchiveWakeSlotsAndBytes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("flush-max-slots", func(t *testing.T) {
		n := New(&types.ExecutionConfig{
			NodeID:                "n1",
			ClusterID:             "m5-wake-slots",
			DataDir:               t.TempDir(),
			BindAddr:              "127.0.0.1:0",
			PeerAddr:              "127.0.0.1:0",
			ObjStoreProvider:      "filesystem",
			ObjStoreDir:           t.TempDir(),
			ObjStoreDurability:    types.ObjectStoreDurabilityAsync,
			ObjStoreSyncInterval:  time.Hour,
			CheckpointInterval:    time.Hour,
			ObjStoreFlushMaxSlots: 4,
			ObjStoreFlushMaxBytes: -1,
		})
		if err := n.Open(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = n.Shutdown() }()

		for i := 1; i <= 4; i++ {
			id := fmt.Sprintf("slot-%d", i)
			if _, err := n.server.KVPut(ctx, network.KVMutationRequest{
				RequestID: id, Key: id, Value: []byte("v"),
			}); err != nil {
				t.Fatal(err)
			}
		}
		deadline := time.Now().Add(5 * time.Second)
		for n.archive.Tip() < 4 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if n.archive.Tip() < 4 {
			t.Fatalf("threshold wake did not flush archive on max slots: archiveTip=%d coreTip=%d", n.archive.Tip(), n.core.Tip())
		}
	})

	t.Run("flush-max-bytes", func(t *testing.T) {
		n := New(&types.ExecutionConfig{
			NodeID:                "n1",
			ClusterID:             "m5-wake-bytes",
			DataDir:               t.TempDir(),
			BindAddr:              "127.0.0.1:0",
			PeerAddr:              "127.0.0.1:0",
			ObjStoreProvider:      "filesystem",
			ObjStoreDir:           t.TempDir(),
			ObjStoreDurability:    types.ObjectStoreDurabilityAsync,
			ObjStoreSyncInterval:  time.Hour,
			CheckpointInterval:    time.Hour,
			ObjStoreFlushMaxSlots: -1,
			ObjStoreFlushMaxBytes: 64 << 10,
		})
		if err := n.Open(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = n.Shutdown() }()

		payload := bytes.Repeat([]byte("x"), 36<<10)
		for i := 1; i <= 2; i++ {
			id := fmt.Sprintf("bytes-%d", i)
			if _, err := n.server.KVPut(ctx, network.KVMutationRequest{
				RequestID: id, Key: id, Value: payload,
			}); err != nil {
				t.Fatal(err)
			}
		}
		deadline := time.Now().Add(5 * time.Second)
		for n.archive.Tip() < 2 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if n.archive.Tip() < 2 {
			t.Fatalf("threshold wake did not flush archive on max bytes: archiveTip=%d coreTip=%d unarchived=%d",
				n.archive.Tip(), n.core.Tip(), n.core.UnarchivedBytes(n.archive.Tip()))
		}
	})

	t.Run("thresholds-disabled", func(t *testing.T) {
		n := New(&types.ExecutionConfig{
			NodeID:                "n1",
			ClusterID:             "m5-wake-disabled",
			DataDir:               t.TempDir(),
			BindAddr:              "127.0.0.1:0",
			PeerAddr:              "127.0.0.1:0",
			ObjStoreProvider:      "filesystem",
			ObjStoreDir:           t.TempDir(),
			ObjStoreDurability:    types.ObjectStoreDurabilityAsync,
			ObjStoreSyncInterval:  time.Hour,
			CheckpointInterval:    time.Hour,
			ObjStoreFlushMaxSlots: -1,
			ObjStoreFlushMaxBytes: -1,
		})
		if err := n.Open(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = n.Shutdown() }()

		for i := 1; i <= 5; i++ {
			id := fmt.Sprintf("dis-%d", i)
			if _, err := n.server.KVPut(ctx, network.KVMutationRequest{
				RequestID: id, Key: id, Value: []byte("v"),
			}); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(40 * time.Millisecond)
		if n.archive.Tip() != 0 {
			t.Fatalf("disabled thresholds unexpectedly flushed archive: tip=%d", n.archive.Tip())
		}
	})
}

func readObjectStoreMetrics(t *testing.T, h http.Handler) map[string]uint64 {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/metrics/object-store", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics/object-store status=%d body=%s", rec.Code, rec.Body.String())
	}
	var out map[string]uint64
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestUnarchivedWALBytesMetricAndDrainedSignal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	n := New(&types.ExecutionConfig{
		NodeID:                "n1",
		ClusterID:             "m5-metrics",
		DataDir:               t.TempDir(),
		BindAddr:              "127.0.0.1:0",
		PeerAddr:              "127.0.0.1:0",
		AdminToken:            "adm-tok",
		ObjStoreProvider:      "filesystem",
		ObjStoreDir:           t.TempDir(),
		ObjStoreDurability:    types.ObjectStoreDurabilityAsync,
		ObjStoreSyncInterval:  time.Hour,
		CheckpointInterval:    time.Hour,
		ObjStoreFlushMaxSlots: -1,
		ObjStoreFlushMaxBytes: -1,
		MaxUnflushedWALBytes:  64 << 10,
	})
	if err := n.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Shutdown() }()

	m0 := readObjectStoreMetrics(t, n.server)
	if m0["unarchived_wal_bytes"] != 0 || m0["unarchived_slots"] != 0 ||
		m0["archive_backlog_soft_limit_bytes"] != 64<<10 ||
		m0["archive_backlog_throttled"] != 0 || m0["archive_backlog_throttle_count"] != 0 {
		t.Fatalf("unexpected initial metrics: %+v", m0)
	}

	// Write enough bytes to exceed 64 KiB backlog while background sync is paused.
	payload := bytes.Repeat([]byte("a"), 20<<10)
	for i := 1; n.core.UnarchivedBytes(n.archive.Tip()) < 64<<10; i++ {
		id := fmt.Sprintf("m-%d", i)
		if _, err := n.server.KVPut(ctx, network.KVMutationRequest{
			RequestID: id, Key: id, Value: payload,
		}); err != nil {
			t.Fatal(err)
		}
	}
	m1 := readObjectStoreMetrics(t, n.server)
	if m1["unarchived_wal_bytes"] < 64<<10 || m1["unarchived_slots"] == 0 || m1["archive_backlog_throttled"] != 1 {
		t.Fatalf("expected backlog metrics >= 64KiB and throttled=1: %+v", m1)
	}

	// Next async write invokes checkArchiveBacklog -> wakes archiver -> archiveDrained unblocks it.
	if _, err := n.server.KVPut(ctx, network.KVMutationRequest{
		RequestID: "m-3", Key: "m-3", Value: []byte("ok"),
	}); err != nil {
		t.Fatalf("expected backlog check to wake archiver and drain: %v", err)
	}
	if n.archive.Tip() < 2 {
		t.Fatalf("expected archiver to flush backlog, archiveTip=%d", n.archive.Tip())
	}

	// Explicit WithBeforeAckWrite advances archive and clears unarchived metrics to 0.
	ack, err := n.server.KVPut(network.WithBeforeAckWrite(ctx), network.KVMutationRequest{
		RequestID: "m-ba", Key: "m-ba", Value: []byte("ba"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if uint64(n.archive.Tip()) < ack.Slot {
		t.Fatalf("archiveTip=%d < ack.Slot=%d", n.archive.Tip(), ack.Slot)
	}
	m2 := readObjectStoreMetrics(t, n.server)
	if m2["unarchived_wal_bytes"] != 0 || m2["unarchived_slots"] != 0 || m2["archive_backlog_throttled"] != 0 {
		t.Fatalf("expected drained metrics to be 0: %+v", m2)
	}
}
