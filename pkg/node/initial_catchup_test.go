package node

import (
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestInitialCatchUpLatchRejectsFailureAndSurvivesLaterNotReady(t *testing.T) {
	n := New(&types.ExecutionConfig{NodeID: "initial-latch"})
	for _, err := range []error{errors.New("quorum unavailable"), errors.New("corrupt history")} {
		n.observeCatchUp(err)
		select {
		case <-n.initialCatchUpDone:
			t.Fatal("failed catch-up published initial success")
		default:
		}
	}
	n.observeCatchUp(nil)
	select {
	case <-n.initialCatchUpDone:
	default:
		t.Fatal("successful catch-up did not publish initial completion")
	}
	n.observeCatchUp(nil) // Publishing is idempotent.
	n.wakeCatchUp()
	if n.StartupCaughtUp() {
		t.Fatal("current readiness meaning changed after compacted wake")
	}
	select {
	case <-n.initialCatchUpDone:
	default:
		t.Fatal("later unready incorrectly erased initial completion")
	}
}

func TestInitialCatchUpLatchSingletonOpen(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n := New(&types.ExecutionConfig{Local: true, NodeID: "singleton-latch", DataDir: t.TempDir()})
	if err := n.Open(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Shutdown() })
	select {
	case <-n.initialCatchUpDone:
	default:
		t.Fatal("non-network singleton open omitted initial completion")
	}
	if !n.StartupCaughtUp() {
		t.Fatal("singleton did not retain current readiness")
	}
	n.wakeCatchUp()
	request := network.ExecuteRequest{RequestID: "later-unready", SQL: "CREATE TABLE must_not_submit(id INTEGER)"}
	for _, execute := range []func(context.Context, network.ExecuteRequest) (network.ExecuteResponse, error){n.server.Execute, n.server.ExecuteReturning, n.server.ExecuteReturningOne} {
		if _, err := execute(ctx, request); err != network.ErrNotReady {
			t.Fatalf("later readiness loss changed the raw Execute contract: %v", err)
		}
	}
}

// This fixture has real Core/WAL/SQLite objects. These negatives test only
// rejection; no fixture permission is used to claim application admission.
func TestManagedInitialCatchUpCompletedSignalDoesNotBypassRuntimeErrors(t *testing.T) {
	for _, failure := range []string{"identity", "materializer", "lifetime"} {
		t.Run(failure, func(t *testing.T) {
			fixture := newManagedAppendOnlyAdmissionFixture(t, "initial-latch-negative", sqlpolicy.ManagedRequestMaterializationPolicy, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, types.ValidateManagedKVExecutionPolicy)
			n := fixture.node
			n.managedStartup.Checker = &managedTestChecker{}
			n.observeCatchUp(nil)
			switch failure {
			case "identity":
				n.managedStartup.Identity.StorageID = "changed"
			case "materializer":
				if err := n.material.Close(); err != nil {
					t.Fatal(err)
				}
			case "lifetime":
				n.internalApplication.Load().cancel()
			}
			if err := n.WaitForManagedInitialCatchUp(context.Background()); err == nil {
				t.Fatal("completed latch bypassed an actual runtime failure")
			}
		})
	}
}
