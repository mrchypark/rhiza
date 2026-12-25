package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func TestChallenger1GuardedAsyncMidLeaseExternalSeal(t *testing.T) {
	// Helper creates a Guarded Async node with a long 5s lease, primes the lease,
	// verifies steady-state async write hits 0 HEADs, then seals head.bin externally
	// MID-LEASE while generationLeaseUntil is still active and generationSealed is false.
	setupSealedMidLease := func(t *testing.T, ctx context.Context, name string) (*Node, *m5HeadCountingBucket) {
		t.Helper()
		n, probe := setupGuardedAsyncManagedSQLNode(t, name, 5*time.Second)
		if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "ddl",
			SQL:       "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)",
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := n.ExecuteManagedKV(ctx, "put", network.KVMutationRequest{
			RequestID: "kv-seed",
			Key:       "k-seed",
			Value:     []byte("v-seed"),
		}); err != nil {
			t.Fatal(err)
		}
		// Prime the lease on steady-state async write.
		probe.heads.Store(0)
		if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "prime-1",
			SQL:       "INSERT INTO t VALUES (1, 'one')",
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "prime-2",
			SQL:       "INSERT INTO t VALUES (2, 'two')",
		}); err != nil {
			t.Fatal(err)
		}
		if n.generationLeaseUntil.Load() <= time.Now().UnixNano() {
			t.Fatal("expected active generation lease")
		}
		if n.generationSealed.Load() {
			t.Fatal("unexpected generationSealed before external seal")
		}

		// Externally seal archive/head.bin mid-lease!
		sealer, err := recovery.NewAppendOnlyManagerWithValueValidator(probe, name, 1, types.ValidateManagedKVExecutionPolicy)
		if err != nil {
			t.Fatal(err)
		}
		defer sealer.Close()
		if err := sealer.SealForRecovery(ctx, "mid-lease-seal"); err != nil {
			t.Fatal(err)
		}
		return n, probe
	}

	assertSealedAndLeaseCleared := func(t *testing.T, ctx context.Context, n *Node, op string, err error) {
		t.Helper()
		if !errors.Is(err, recovery.ErrArchiveSealed) || !errors.Is(err, network.ErrDurabilityUnavailable) {
			t.Fatalf("%s: expected ErrArchiveSealed + ErrDurabilityUnavailable, got %v", op, err)
		}
		if got := n.generationLeaseUntil.Load(); got != 0 {
			t.Fatalf("%s: generationLeaseUntil=%d, want 0 (cleared)", op, got)
		}
		if !n.generationSealed.Load() {
			t.Fatalf("%s: expected generationSealed=true", op)
		}
		// Subsequent async write must fail closed immediately even though original 5s lease window hasn't elapsed.
		if _, wErr := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "post-seal-async-" + op,
			SQL:       "INSERT INTO t VALUES (99, 'blocked')",
		}); !errors.Is(wErr, recovery.ErrArchiveSealed) {
			t.Fatalf("%s: subsequent async write err=%v, want ErrArchiveSealed", op, wErr)
		}
	}

	t.Run("QueryManagedSQL-linearizable", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		n, _ := setupSealedMidLease(t, ctx, "c1-seal-query")
		_, err := n.QueryManagedSQL(ctx, network.QueryRequest{SQL: "SELECT COUNT(*) FROM t", Consistency: "linearizable"})
		assertSealedAndLeaseCleared(t, ctx, n, "QueryManagedSQL", err)
	})

	t.Run("KVGetManaged-linearizable", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		n, _ := setupSealedMidLease(t, ctx, "c1-seal-kvget")
		_, err := n.KVGetManaged(ctx, network.KVGetRequest{Key: "k-seed", Consistency: "linearizable"})
		assertSealedAndLeaseCleared(t, ctx, n, "KVGetManaged", err)
	})

	t.Run("ResolveManagedSQL", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		n, _ := setupSealedMidLease(t, ctx, "c1-seal-ressql")
		_, err := n.ResolveManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "prime-2",
			SQL:       "INSERT INTO t VALUES (2, 'two')",
		})
		assertSealedAndLeaseCleared(t, ctx, n, "ResolveManagedSQL", err)
	})

	t.Run("ResolveManagedKV", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		n, _ := setupSealedMidLease(t, ctx, "c1-seal-reskv")
		_, err := n.ResolveManagedKV(ctx, "put", network.KVMutationRequest{
			RequestID: "kv-seed",
			Key:       "k-seed",
			Value:     []byte("v-seed"),
		})
		assertSealedAndLeaseCleared(t, ctx, n, "ResolveManagedKV", err)
	})

	t.Run("WithBeforeAckWrite", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		n, _ := setupSealedMidLease(t, ctx, "c1-seal-beforeack")
		_, err := n.ExecuteManagedSQL(network.WithBeforeAckWrite(ctx), network.ExecuteRequest{
			RequestID: "ba-mid-lease",
			SQL:       "INSERT INTO t VALUES (3, 'ba')",
		})
		assertSealedAndLeaseCleared(t, ctx, n, "WithBeforeAckWrite", err)
	})
}

func TestChallenger1AdmissionLeaseInvalidationBoundaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("recorder-tip-ahead-and-admission-error-and-config-change", func(t *testing.T) {
		n, transport := setupCoalescedAdmissionNode(t, "c1-adm-inv", 5*time.Second)
		if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "init",
			SQL:       "CREATE TABLE t (id INTEGER PRIMARY KEY)",
		}); err != nil {
			t.Fatal(err)
		}
		// Second write primes the admission lease (since managedApplicationStartDone became true during init).
		if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "prime-adm",
			SQL:       "INSERT INTO t VALUES (0)",
		}); err != nil {
			t.Fatal(err)
		}

		// Confirm steady-state lease works (0 ReadTips).
		transport.readTips.Store(0)
		if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "lease-hit",
			SQL:       "INSERT INTO t VALUES (1)",
		}); err != nil {
			t.Fatal(err)
		}
		if got := transport.readTips.Load(); got != 0 {
			t.Fatalf("expected 0 ReadTips on primed lease, got %d", got)
		}

		// 1. RecorderTip != Tip: Record a read barrier on slot tip+1 without deciding it.
		// canUseAdmissionLease MUST return false and force live admission!
		tip := n.core.Tip()
		barrier := types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{7})
		if _, err := n.core.Record(ctx, quepaxa.RecordRequest{
			Slot:     tip + 1,
			Step:     4,
			ConfigID: n.core.ConfigID(),
			Proposal: quepaxa.Proposal{
				ProposerID: "n2",
				Priority:   [32]byte{1},
				Hash:       sha256.Sum256(barrier),
				Value:      barrier,
			},
		}); err != nil {
			t.Fatal(err)
		}
		if n.core.RecorderTip() == n.core.Tip() {
			t.Fatalf("expected RecorderTip (%d) != Tip (%d)", n.core.RecorderTip(), n.core.Tip())
		}
		transport.readTips.Store(0)
		if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
			RequestID: "after-rec-tip",
			SQL:       "INSERT INTO t VALUES (2)",
		}); err != nil {
			t.Fatalf("ExecuteManagedSQL after RecorderTip != Tip: %v", err)
		}
		if got := transport.readTips.Load(); got == 0 {
			t.Fatal("admission lease was NOT bypassed when RecorderTip != Tip")
		}

		// 2. Config change: if cached snapshot configID != core.ConfigID(), lease invalidates immediately.
		n.refreshAdmissionLease(5*time.Second, n.core.ConfigID()+1, n.core.Tip())
		if n.canUseAdmissionLease(ctx) {
			t.Fatal("canUseAdmissionLease accepted mismatched ConfigID")
		}
		if n.admissionLease.Load() != nil {
			t.Fatal("ConfigID mismatch did not clear admissionLease")
		}

		// 3. Admission error invalidates lease: prime lease, then induce an admission error
		// on a live check (WithBeforeAckWrite) -> must clear admissionLease before returning.
		n.refreshAdmissionLease(5*time.Second, n.core.ConfigID(), n.core.Tip())
		n.managedInitiallyAdmitted.Store(false)
		err := n.admitInternalApplicationForWrite(network.WithBeforeAckWrite(ctx))
		n.managedInitiallyAdmitted.Store(true)
		if err == nil {
			t.Fatal("expected admission error when managedInitiallyAdmitted is false")
		}
		if n.admissionLease.Load() != nil {
			t.Fatal("admission error did not clear admissionLease")
		}

		// 4. Caller cancel/timeout while a live admission round is running must
		// clear admissionLease immediately before returning ctx.Err().
		n.refreshAdmissionLease(5*time.Second, n.core.ConfigID(), n.core.Tip())
		gate := make(chan struct{})
		entered := make(chan struct{}, 2)
		transport.gateMu.Lock()
		transport.gate = gate
		transport.entered = entered
		transport.gateMu.Unlock()

		timeoutCtx, timeoutCancel := context.WithTimeout(network.WithBeforeAckWrite(ctx), 60*time.Millisecond)
		err = n.admitInternalApplicationForWrite(timeoutCtx)
		timeoutCancel()

		if !errors.Is(err, context.DeadlineExceeded) {
			transport.gateMu.Lock()
			transport.gate = nil
			transport.entered = nil
			transport.gateMu.Unlock()
			close(gate)
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
		if n.admissionLease.Load() != nil {
			transport.gateMu.Lock()
			transport.gate = nil
			transport.entered = nil
			transport.gateMu.Unlock()
			close(gate)
			t.Fatal("caller timeout left stale admissionLease intact")
		}
		transport.gateMu.Lock()
		transport.gate = nil
		transport.entered = nil
		transport.gateMu.Unlock()
		close(gate)
	})

	t.Run("non-voter-invalidates-admission-lease", func(t *testing.T) {
		// Create a Learner node (IsVoter() == false -> CanParticipateReadIndex() == false)
		// and verify canUseAdmissionLease immediately returns false and clears admissionLease.
		clusterID := types.ClusterID("c1-nonvoter")
		m1 := peerMember(string(clusterID), "n1", "t1")
		m2 := peerMember(string(clusterID), "n2", "t2")
		m3 := peerMember(string(clusterID), "n3", "t3")
		learner := peerMember(string(clusterID), "l1", "tl1")
		cluster := quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{m1, m2, m3}}

		wal, err := qlog.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		defer wal.Close()
		core, err := quepaxa.NewLearner(quepaxa.Config{
			NodeID:                "l1",
			Cluster:               cluster,
			WAL:                   wal,
			Transport:             &m5CountingTransport{},
			EnableReconfiguration: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		mat, err := OpenManagedSQLKVForTest(t, filepath.Join(t.TempDir(), "sqlite.db"), 1, types.DefaultIdempotencyWindowSlots)
		if err != nil {
			t.Fatal(err)
		}
		defer mat.Close()

		n := New(&types.ExecutionConfig{
			NodeID:             "l1",
			ClusterID:          clusterID,
			Members:            cluster.Members,
			Learner:            &learner,
			ObjStoreDurability: types.ObjectStoreDurabilityAsync,
			AdmissionLeaseTTL:  5 * time.Second,
		})
		n.core = core
		n.wal = wal
		n.material = mat
		n.managedStartup = &ManagedStartupConfig{
			expectedPolicy:              sqlpolicy.ManagedRequestMaterializationPolicy,
			ExperimentalGenerationGuard: true,
		}
		n.opened.Store(true)
		n.managedInitiallyAdmitted.Store(true)
		n.managedApplicationStartDone.Store(true)
		n.refreshAdmissionLease(5*time.Second, core.ConfigID(), core.Tip())

		if n.core.CanParticipateReadIndex() {
			t.Fatal("expected learner CanParticipateReadIndex() == false")
		}
		if n.canUseAdmissionLease(ctx) {
			t.Fatal("non-voter accepted admission lease")
		}
		if n.admissionLease.Load() != nil {
			t.Fatal("non-voter did not clear admissionLease")
		}
	})
}

func OpenManagedSQLKVForTest(t *testing.T, dbPath string, nodeID int, window uint64) (*materializer.Materializer, error) {
	t.Helper()
	n := New(&types.ExecutionConfig{
		ObjStoreDurability: types.ObjectStoreDurabilityAsync,
	})
	n.managedStartup = &ManagedStartupConfig{
		expectedPolicy: sqlpolicy.ManagedRequestMaterializationPolicy,
		Identity: ManagedStartupIdentity{
			ApplicationProtocol: sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol,
		},
	}
	return n.openMaterializer(dbPath, 1)
}

func TestChallenger1LocalMixedAsyncBeforeAckAndReads(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	n := New(&types.ExecutionConfig{
		Local:                true,
		NodeID:               "local",
		ClusterID:            "c1-local-mixed",
		DataDir:              t.TempDir(),
		ObjStoreProvider:     "filesystem",
		ObjStoreDir:          t.TempDir(),
		ObjStoreDurability:   types.ObjectStoreDurabilityBeforeAck,
		ObjStoreSyncInterval: time.Hour,
		CheckpointInterval:   time.Hour,
	})
	if err := n.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Shutdown() }()

	if _, err := n.server.Execute(ctx, network.ExecuteRequest{
		RequestID: "ddl",
		SQL:       "CREATE TABLE items (id INTEGER PRIMARY KEY, lane TEXT)",
	}); err != nil {
		t.Fatal(err)
	}

	// Block local backup sync deterministically.
	n.localSnapshotMu.Lock()
	locked := true
	defer func() {
		if locked {
			n.localSnapshotMu.Unlock()
		}
	}()

	baDone := make(chan error, 1)
	go func() {
		_, err := n.server.Execute(network.WithBeforeAckWrite(ctx), network.ExecuteRequest{
			RequestID: "ba-1",
			SQL:       "INSERT INTO items VALUES (1, 'ba')",
		})
		baDone <- err
	}()
	time.Sleep(20 * time.Millisecond)

	// Sustained WithAsyncWrite stream + concurrent reads must complete while local backup is blocked.
	var asyncWG sync.WaitGroup
	var asyncErr atomic.Value
	for w := range 3 {
		asyncWG.Add(1)
		go func(worker int) {
			defer asyncWG.Done()
			for i := range 10 {
				id := worker*100 + i + 10
				if _, err := n.server.Execute(network.WithAsyncWrite(ctx), network.ExecuteRequest{
					RequestID: fmt.Sprintf("a-%d-%d", worker, i),
					SQL:       fmt.Sprintf("INSERT INTO items VALUES (%d, 'async')", id),
				}); err != nil {
					asyncErr.CompareAndSwap(nil, err)
					return
				}
			}
		}(w)
	}
	var readWG sync.WaitGroup
	var readErr atomic.Value
	for r := range 2 {
		readWG.Add(1)
		go func(idx int) {
			defer readWG.Done()
			consistency := "local"
			if idx == 1 {
				consistency = "linearizable"
			}
			for range 10 {
				if _, err := n.server.Query(ctx, network.QueryRequest{
					SQL:         "SELECT COUNT(*) FROM items",
					Consistency: consistency,
				}); err != nil {
					readErr.CompareAndSwap(nil, err)
					return
				}
				time.Sleep(3 * time.Millisecond)
			}
		}(r)
	}

	asyncWG.Wait()
	readWG.Wait()
	if err := asyncErr.Load(); err != nil {
		t.Fatalf("Local WithAsyncWrite blocked/failed: %v", err)
	}
	if err := readErr.Load(); err != nil {
		t.Fatalf("Local read failed: %v", err)
	}
	select {
	case err := <-baDone:
		t.Fatalf("BeforeAck bypassed blocked local backup: %v", err)
	default:
	}

	// Verify all 30 WithAsyncWrite rows are already readable before BeforeAck backup finishes.
	qAsync, err := n.server.Query(ctx, network.QueryRequest{
		SQL:         "SELECT COUNT(*) FROM items WHERE lane = 'async'",
		Consistency: "local",
	})
	if err != nil || len(qAsync.Rows) != 1 || qAsync.Rows[0][0] != int64(30) {
		t.Fatalf("unexpected async row count while BeforeAck blocked: resp=%+v err=%v", qAsync, err)
	}

	// Unblock local backup; BeforeAck completes and covers all prior slots.
	n.localSnapshotMu.Unlock()
	locked = false
	if err := <-baDone; err != nil {
		t.Fatalf("BeforeAck after unlock: %v", err)
	}
	if n.localBackup.Tip() < n.core.Tip()-1 {
		t.Fatalf("expected localBackup tip (%d) to cover BeforeAck slot (coreTip=%d)", n.localBackup.Tip(), n.core.Tip())
	}

	// Verify full read/write consistency across both local and linearizable queries.
	for _, consistency := range []string{"local", "linearizable"} {
		qAll, err := n.server.Query(ctx, network.QueryRequest{
			SQL:         "SELECT COUNT(*) FROM items",
			Consistency: consistency,
		})
		if err != nil || len(qAll.Rows) != 1 || qAll.Rows[0][0] != int64(31) {
			t.Fatalf("%s total count after unblock: resp=%+v err=%v, want 31", consistency, qAll, err)
		}
	}
}
