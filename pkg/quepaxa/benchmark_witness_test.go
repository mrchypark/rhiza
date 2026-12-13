package quepaxa_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// The HTTP request covers the signal, not necessarily the voting round. Report
// preference at its certified slot, separately from the accepted proposal.
func benchmarkWitness(core *quepaxa.Core, slot quepaxa.Slot, request string, failed quepaxa.NodeID) (map[string]any, error) {
	value, ok := core.CertifiedValue(slot)
	if !ok || slot == 0 || slot > core.Tip() {
		return nil, errors.New("missing contiguous witness decision")
	}
	decision, err := core.BenchmarkCertifiedDecision(value)
	if err != nil {
		return nil, err
	}
	commands, batch, err := types.DecodeSQLBatch(value.Value)
	if err != nil || !batch || !slices.ContainsFunc(commands, func(c types.SQLCommand) bool { return c.RequestID == request }) {
		return nil, errors.New("witness request absent from receipt slot")
	}
	order, err := core.LeaderOrder(slot)
	if err != nil || len(order) != 3 || !slices.Contains(order, failed) || !slices.Contains(order, decision.Proposal.ProposerID) {
		return nil, errors.New("invalid witness voter set")
	}
	return map[string]any{
		"scope":      "receipt slot of a logical request spanning SIGKILL; not proof of voting at signal time",
		"request_id": request, "slot": slot, "preferred": order[0], "failed": failed,
		"failed_preferred": order[0] == failed, "accepted_proposer": decision.Proposal.ProposerID,
		"step": decision.Step, "recorders": len(decision.Summaries),
	}, nil
}

// TestInspectBenchmarkWitness is a test-only offline reader for a stopped
// benchmark voter. Use the same WAL replay and leader schedule as the engine.
func TestInspectBenchmarkWitness(t *testing.T) {
	dir := os.Getenv("RHIZA_WITNESS_WAL")
	if dir == "" {
		t.Skip("no stopped benchmark voter")
	}
	var members []quepaxa.Member
	if err := json.Unmarshal([]byte(os.Getenv("RHIZA_WITNESS_MEMBERS")), &members); err != nil {
		t.Fatal(err)
	}
	slot, err := strconv.ParseUint(os.Getenv("RHIZA_WITNESS_SLOT"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	wal, err := qlog.OpenReadOnly(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := wal.Close(); err != nil {
			t.Error(err)
		}
	}()
	core, err := quepaxa.NewObserver(quepaxa.Config{NodeID: "bench-observer", Cluster: quepaxa.Cluster{ConfigID: 1, Members: members}, WAL: wal})
	if err != nil {
		t.Fatal(err)
	}
	proof, err := benchmarkWitness(core, quepaxa.Slot(slot), os.Getenv("RHIZA_WITNESS_REQUEST"), quepaxa.NodeID(os.Getenv("RHIZA_WITNESS_FAILED")))
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("RHIZA_WITNESS_RESULT"), data, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestBenchmarkWitnessUsesReceiptSlot(t *testing.T) {
	core := quepaxa.NewBenchmarkWitnessFixture(t)
	for i := 1; i <= 17; i++ {
		id := fmt.Sprintf("bench-%d", i)
		value, err := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: id, SQL: "SELECT 1"}})
		if err != nil {
			t.Fatal(err)
		}
		slot, _, err := core.Propose(t.Context(), value)
		if err != nil {
			t.Fatal(err)
		}
		proof, err := benchmarkWitness(core, slot, id, "n1")
		if err != nil || proof["failed_preferred"] != (i <= 16) {
			t.Fatalf("request %s: proof=%v err=%v", id, proof, err)
		}
		if _, err := benchmarkWitness(core, slot, "wrong", "n1"); err == nil {
			t.Fatal("unrelated receipt slot accepted")
		}
	}

	// Exercise the actual offline reader against a closed, persisted history.
	dir := t.TempDir()
	wal, err := qlog.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	cluster := core.CurrentCluster()
	replica, err := quepaxa.NewObserver(quepaxa.Config{NodeID: "observer", Cluster: cluster, WAL: wal})
	if err != nil {
		t.Fatal(err)
	}
	history, _, err := core.DecisionsFrom(1, 32)
	if err != nil {
		t.Fatal(err)
	}
	if err := replica.AcceptCertifiedValues(history); err != nil {
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	members, err := json.Marshal(cluster.Members)
	if err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(t.TempDir(), "proof.json")
	t.Setenv("RHIZA_WITNESS_WAL", dir)
	t.Setenv("RHIZA_WITNESS_MEMBERS", string(members))
	t.Setenv("RHIZA_WITNESS_SLOT", "17")
	t.Setenv("RHIZA_WITNESS_REQUEST", "bench-17")
	t.Setenv("RHIZA_WITNESS_FAILED", "n2")
	t.Setenv("RHIZA_WITNESS_RESULT", output)
	t.Run("offline", TestInspectBenchmarkWitness)
	data, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	var proof map[string]any
	if err := json.Unmarshal(data, &proof); err != nil || proof["failed_preferred"] != true || proof["preferred"] != "n2" {
		t.Fatalf("bad offline witness: %s err=%v", data, err)
	}
}
