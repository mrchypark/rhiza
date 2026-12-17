package node

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

func TestGuardedAsyncOriginalAndPinnedRestore(t *testing.T) {
	c := &types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityAsync}
	cfg := ManagedStartupConfig{ExperimentalGenerationGuard: true, BootstrapMember: true,
		Identity: ManagedStartupIdentity{ApplicationProtocol: sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol}}
	if err := validateManagedGenerationGuard(c, cfg); err != nil {
		t.Fatal(err)
	}
	cfg.RecoveryAnchorHash[0] = 1
	if err := validateManagedGenerationGuard(c, cfg); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*ManagedStartupConfig){
		func(s *ManagedStartupConfig) { s.Identity.Fresh = true },
		func(s *ManagedStartupConfig) { s.BootstrapMember = false },
		func(s *ManagedStartupConfig) { s.RepairOrigin = []byte("repair") },
		func(s *ManagedStartupConfig) {
			s.Identity.ApplicationProtocol = sqlpolicy.ManagedRequestApplicationProtocol
		},
	} {
		bad := cfg
		change(&bad)
		if validateManagedGenerationGuard(c, bad) == nil {
			t.Fatal("accepted invalid Async restore")
		}
	}
}

func TestGuardedAsyncAcceptsOnlyVerifiedScaleEnrollment(t *testing.T) {
	c := &types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityAsync, EnableReconfiguration: true, Learner: &quepaxa.Member{ID: "scale-member"}}
	cfg := ManagedStartupConfig{ExperimentalGenerationGuard: true, GuardedScaleMember: true,
		RepairOrigin: []byte("exact repair origin"),
		Identity:     ManagedStartupIdentity{ApplicationProtocol: sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol}}
	if err := validateManagedGenerationGuard(c, cfg); err != nil {
		t.Fatalf("verified scale member rejected: %v", err)
	}
	for name, mutate := range map[string]func(*types.ExecutionConfig, *ManagedStartupConfig){
		"protocol": func(_ *types.ExecutionConfig, s *ManagedStartupConfig) {
			s.Identity.ApplicationProtocol = sqlpolicy.ManagedRequestApplicationProtocol
		},
		"reconfiguration": func(c *types.ExecutionConfig, _ *ManagedStartupConfig) { c.EnableReconfiguration = false },
		"learner":         func(c *types.ExecutionConfig, _ *ManagedStartupConfig) { c.Learner = nil },
		"repair-origin":   func(_ *types.ExecutionConfig, s *ManagedStartupConfig) { s.RepairOrigin = nil },
		"fresh":           func(_ *types.ExecutionConfig, s *ManagedStartupConfig) { s.Identity.Fresh = true },
	} {
		t.Run(name, func(t *testing.T) {
			copyConfig := *c
			copyStartup := cfg
			mutate(&copyConfig, &copyStartup)
			if validateManagedGenerationGuard(&copyConfig, copyStartup) == nil {
				t.Fatal("invalid guarded Async scale member accepted")
			}
		})
	}
}

func TestGuardedAsyncWALRestart(t *testing.T) {
	testGuardedWALRestart(t, types.ObjectStoreDurabilityAsync)
}

func TestGuardedBeforeAckWALRestart(t *testing.T) {
	testGuardedWALRestart(t, types.ObjectStoreDurabilityBeforeAck)
}

func testGuardedWALRestart(t *testing.T, durability types.ObjectStoreDurability) {
	ctx := t.Context()
	peers := managedAppendOnlyMembershipCores(t)
	core := peers["n1"]
	for i := byte(1); i <= 2; i++ {
		if _, _, err := core.Propose(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{i})); err != nil {
			t.Fatal(err)
		}
	}
	values, _, err := core.DecisionsFrom(1, 2)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	open := func(t *testing.T) *Node {
		t.Helper()
		n := New(&types.ExecutionConfig{ObjStoreDurability: durability})
		n.managedStartup = &ManagedStartupConfig{BootstrapMember: true, PeerRecovery: true, existingRegisteredWAL: true, ExperimentalGenerationGuard: true,
			Identity: ManagedStartupIdentity{ApplicationProtocol: sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol}}
		wal, err := qlog.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		n.wal = wal
		t.Cleanup(func() {
			if n.wal != nil {
				n.wal.Close()
			}
			if n.archive != nil {
				n.archive.Close()
			}
		})
		n.core, err = quepaxa.New(quepaxa.Config{NodeID: "n1", Cluster: core.CurrentCluster(), WAL: wal, Transport: peers, EnableReconfiguration: true, ValidateValue: types.ValidateManagedGraphExecutionPolicy})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	first := open(t)
	if err := first.core.AcceptCertifiedValues(values); err != nil {
		t.Fatal(err)
	}
	if err := first.Shutdown(); err != nil {
		t.Fatal(err)
	}
	modes := []string{"periodic", "shutdown", "sealed"}
	if durability == types.ObjectStoreDurabilityBeforeAck {
		modes = append(modes, "barrier")
	}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			bucket := objstore.NewInMemBucket()
			t.Cleanup(func() { bucket.Close() })
			manager := func() *recovery.Manager {
				m, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, "async", 1, types.ValidateManagedGraphExecutionPolicy)
				if err != nil {
					t.Fatal(err)
				}
				return m
			}
			old := manager()
			defer old.Close()
			if err := old.SyncThrough(ctx, core, 1); err != nil {
				t.Fatal(err)
			}
			if err := old.SealForRecovery(ctx, "restart"); err != nil {
				t.Fatal(err)
			}
			const key = "async/archive/head.bin"
			want := recovery.ErrArchiveSealed
			if mode != "sealed" {
				want = recovery.ErrArchiveHeadMissing
				if err := bucket.Delete(ctx, key); err != nil {
					t.Fatal(err)
				}
			}
			n := open(t)
			if n.core.Tip() != 2 {
				t.Fatalf("WAL tip %d", n.core.Tip())
			}
			n.archive = manager()
			// Neither a stale Fresh flag on registered WAL nor lack of a
			// registration on a non-fresh peer confers genesis authority.
			n.managedStartup.Identity.Fresh = mode == "shutdown"
			n.managedStartup.existingRegisteredWAL = mode != "periodic"
			n.guardArchiveBootstrap()
			through := quepaxa.Slot(2)
			if durability == types.ObjectStoreDurabilityBeforeAck && mode != "sealed" {
				// A positive slot would fail coverage before checking the HEAD.
				through = 0
			}
			if err := n.checkManagedGeneration(ctx, through); !errors.Is(err, want) {
				t.Fatalf("restart approval: %v, want %v", err, want)
			}
			// Shutdown may run before the first foreground authority check.
			n.archive.Close()
			n.archive = manager()
			n.guardArchiveBootstrap()
			mat, err := materializer.OpenManagedSQLKVGraphWithAppendOnlyOriginals(filepath.Join(t.TempDir(), "sqlite.db"), 1, types.DefaultIdempotencyWindowSlots)
			if err != nil {
				t.Fatal(err)
			}
			n.material = mat
			t.Cleanup(func() {
				if n.material != nil {
					mat.Close()
				}
			})
			var syncErr error
			switch mode {
			case "periodic":
				syncErr = n.syncArchiveRound(ctx, 2)
			case "barrier":
				if err := n.core.EnsureDurable(2); err != nil {
					t.Fatal(err)
				}
				syncErr = n.archive.SyncThrough(ctx, n.core, 2)
			default:
				syncErr = n.Shutdown()
			}
			exists, err := bucket.Exists(ctx, key)
			if err != nil || exists != (mode == "sealed") || !errors.Is(syncErr, want) {
				t.Fatalf("sync=%v exists=%t err=%v", syncErr, exists, err)
			}
		})
	}
}

func TestGuardedAsyncLiveQuorum(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	peers := managedAppendOnlyMembershipCores(t)
	n := New(&types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityAsync})
	n.core = peers["n1"]
	n.managedStartup = &ManagedStartupConfig{BootstrapMember: true, ExperimentalGenerationGuard: true,
		Identity: ManagedStartupIdentity{Fresh: true, ApplicationProtocol: sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol}}
	bucket := objstore.NewInMemBucket()
	defer bucket.Close()
	archive, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, "async", 1, types.ValidateManagedGraphExecutionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	n.archive = archive
	n.guardArchiveBootstrap()
	mat, err := materializer.OpenManagedSQLKVGraphWithAppendOnlyOriginals(filepath.Join(t.TempDir(), "sqlite.db"), 1, types.DefaultIdempotencyWindowSlots)
	if err != nil {
		t.Fatal(err)
	}
	defer mat.Close()
	server, err := network.NewServerForPolicy(n.core, mat, "async", true, nil, sqlpolicy.ManagedGraphRequestMaterializationPolicy, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	n.installManagedGenerationGuard(server)
	if err := n.checkManagedGeneration(ctx, 0); !errors.Is(err, recovery.ErrArchiveHeadMissing) {
		t.Fatal("missing HEAD accepted", err)
	}
	if err := n.ensureGuardedAsyncDurability(ctx, 1); err == nil {
		t.Fatal("uncertified slot accepted")
	}
	first := network.ExecuteRequest{RequestID: "first", SQL: "CREATE TABLE guarded(id INTEGER PRIMARY KEY)"}
	// Drive the private network boundary without startup authority. Even an
	// applied, certified slot must not yield an ACK against a missing HEAD.
	if got, err := server.Execute(ctx, first); !errors.Is(err, network.ErrDurabilityUnavailable) || got.Slot != 0 || mat.Tip() != 1 || archive.Tip() != 0 {
		t.Fatalf("missing HEAD: %+v %v applied=%d head=%d", got, err, mat.Tip(), archive.Tip())
	}
	if err := n.checkManagedGeneration(ctx, 1); !errors.Is(err, recovery.ErrArchiveHeadMissing) {
		t.Fatal("certified slot bypassed missing HEAD", err)
	}
	// Model completed original-voter registration. No background publisher
	// runs: only the first receipt may establish HEAD.
	n.managedApplicationStartDone.Store(true)
	ack, err := server.Execute(ctx, first)
	if err != nil || ack.Status != types.MutationCommitted || ack.Slot != 1 || archive.Tip() != 1 {
		t.Fatalf("initial ACK: %+v %v tip=%d", ack, err, archive.Tip())
	}
	next := network.ExecuteRequest{RequestID: "second", SQL: "INSERT INTO guarded VALUES (2)"}
	tail, err := server.Execute(ctx, next)
	if err != nil || tail.Status != types.MutationCommitted || tail.Slot != 2 || archive.Tip() != 1 {
		t.Fatalf("Async ACK: %+v %v tip=%d", tail, err, archive.Tip())
	}
	resolved, err := server.ResolveExecute(ctx, next)
	if err != nil || resolved.Durability != network.ResolveExecuteDurabilityConfirmed || archive.Tip() != 1 {
		t.Fatalf("unpublished receipt: %+v %v", resolved, err)
	}
	sealer, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, "async", 1, types.ValidateManagedGraphExecutionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	defer sealer.Close()
	if err := sealer.SealForRecovery(ctx, "async-cut"); err != nil {
		t.Fatal(err)
	}
	if got, err := server.ResolveExecute(ctx, next); !errors.Is(err, network.ErrDurabilityUnavailable) || got.Durability == network.ResolveExecuteDurabilityConfirmed {
		t.Fatalf("sealed resolution: %+v %v", got, err)
	}
	for _, req := range []network.ExecuteRequest{first, next, {RequestID: "third", SQL: "INSERT INTO guarded VALUES (3)"}} {
		if got, err := server.Execute(ctx, req); !errors.Is(err, network.ErrDurabilityUnavailable) || got.Slot != 0 {
			t.Fatalf("sealed ACK: %+v %v", got, err)
		}
		if got, err := server.RequestStatus(ctx, network.RequestStatusRequest{Kind: "sql", RequestID: req.RequestID}); !errors.Is(err, network.ErrDurabilityUnavailable) || got.Receipt != nil {
			t.Fatalf("sealed status: %+v %v", got, err)
		}
	}
	if _, err := server.Query(ctx, network.QueryRequest{SQL: "SELECT * FROM guarded", Consistency: "linearizable"}); !errors.Is(err, network.ErrDurabilityUnavailable) {
		t.Fatal("sealed read", err)
	}
	if err := sealer.VerifyRecoverySeal(ctx, "async-cut"); err != nil || sealer.Tip() != 1 {
		t.Fatal("sealed cut changed", err)
	}
}
