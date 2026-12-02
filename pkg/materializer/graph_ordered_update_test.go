package materializer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
	"github.com/mrchypark/rhiza/internal/types"
)

func TestGraphOrderedIndexedDependentCommands(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	if err := m.ConfigureLocalGraphNodePropertyIndexes([]types.GraphNodePropertyIndex{{Label: "Item", Property: "id"}}); err != nil {
		t.Fatal(err)
	}
	commands := []types.GraphCommand{
		{RequestID: "a", Cypher: `CREATE (:Item {id: 'a', value: 1})`},
		{RequestID: "b", Cypher: `MATCH (n:Item {id: 'a'}) SET n.value = 2`},
	}
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatal(err)
	}
	result, err := m.GraphQuery(context.Background(), `MATCH (n:Item {id: 'a'}) RETURN n.value`, nil)
	if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(2) {
		t.Fatalf("rows=%v err=%v", result.Rows, err)
	}
	for _, command := range commands {
		receipt, found, err := m.GraphMutationReceipt(context.Background(), command.RequestID)
		if err != nil || !found || receipt.Status != types.MutationCommitted {
			t.Fatalf("receipt=%+v found=%v err=%v", receipt, found, err)
		}
	}
}

func TestGraphOrderedChunks64(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	commands := make([]types.GraphCommand, 64)
	for i := range commands {
		commands[i] = types.GraphCommand{RequestID: fmt.Sprintf("request-%d", i), Cypher: `CREATE (:Item {id: $id})`, Args: map[string]any{"id": i}}
	}
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	commits := 0
	m.graph.afterCommitError = func() error { commits++; return nil }
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatal(err)
	}
	if commits != 2 {
		t.Fatalf("commits=%d, want 2", commits)
	}
	for _, command := range commands {
		_, found, err := m.GraphMutationReceipt(context.Background(), command.RequestID)
		if err != nil || !found {
			t.Fatalf("receipt %s found=%v err=%v", command.RequestID, found, err)
		}
	}
}

func TestGraphOrderedRejectionBeforeDependentCommand(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	commands := []types.GraphCommand{
		{RequestID: "first", Cypher: `CREATE (:Item {id: 'a'})`},
		{RequestID: "bad", Cypher: `THIS IS NOT CYPHER`},
		{RequestID: "last", Cypher: `MATCH (n:Item {id: 'a'}) SET n.value = 2`},
	}
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatal(err)
	}
	receipt, found, err := m.GraphMutationReceipt(context.Background(), "bad")
	if err != nil || !found || receipt.Status != types.MutationRejected {
		t.Fatalf("receipt=%+v found=%v err=%v", receipt, found, err)
	}
	result, err := m.GraphQuery(context.Background(), `MATCH (n:Item {id: 'a'}) RETURN n.value`, nil)
	if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(2) {
		t.Fatalf("rows=%v err=%v", result.Rows, err)
	}
}

func orderedBoundaryCommands(count int) []types.GraphCommand {
	commands := make([]types.GraphCommand, count)
	for i := range commands {
		commands[i] = types.GraphCommand{RequestID: fmt.Sprintf("request-%d", i), Cypher: `CREATE (:Item {id: $id})`, Args: map[string]any{"id": i}}
	}
	return commands
}

func TestGraphOrderedChunks33(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	value, err := types.EncodeGraphBatch(orderedBoundaryCommands(33))
	if err != nil {
		t.Fatal(err)
	}
	commits := 0
	m.graph.afterCommitError = func() error { commits++; return nil }
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatal(err)
	}
	if commits != 2 {
		t.Fatalf("commits=%d, want 2", commits)
	}
	for _, id := range []string{"request-31", "request-32"} {
		_, found, err := m.GraphMutationReceipt(context.Background(), id)
		if err != nil || !found {
			t.Fatalf("receipt %s found=%v err=%v", id, found, err)
		}
	}
}

func TestGraphSequentialCancellationAllowsCleanCheckpointRestore(t *testing.T) {
	ctx := context.Background()
	source, err := Open(filepath.Join(t.TempDir(), "source.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = source.Close() })
	files, _, cleanup, err := source.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	target, err := Open(filepath.Join(t.TempDir(), "target.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = target.Close() })
	value, err := types.EncodeGraphBatch(orderedBoundaryCommands(33))
	if err != nil {
		t.Fatal(err)
	}
	applyCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	commits := 0
	target.graph.afterCommitError = func() error {
		commits++
		cancel()
		return nil
	}
	if err := target.Apply(applyCtx, 1, value); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted Apply error=%v, want cancellation", err)
	}
	if commits != 1 {
		t.Fatalf("commits=%d, want one committed chunk", commits)
	}
	if _, err := target.GraphQuery(ctx, `MATCH (n:Item) RETURN n.id`, nil); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("GraphQuery error=%v, want pending publication", err)
	}
	if err := target.RestoreCheckpoint(ctx, files); err != nil {
		t.Fatalf("restore clean checkpoint over pending target: %v", err)
	}
	result, err := target.GraphQuery(ctx, `MATCH (n:Item) RETURN n.id`, nil)
	if err != nil || result.AppliedSlot != 0 || len(result.Rows) != 0 {
		t.Fatalf("restored graph slot=%d rows=%v err=%v, want clean slot 0", result.AppliedSlot, result.Rows, err)
	}
}

func TestGraphOrderedCrashChild(t *testing.T) {
	path := os.Getenv("RHIZA_ORDERED_CRASH_DB")
	if path == "" {
		t.Skip("subprocess helper")
	}
	m, err := Open(path, 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	m.graph.afterCommitError = func() error { os.Exit(77); return nil }
	value, err := types.EncodeGraphBatch(orderedBoundaryCommands(64))
	if err != nil {
		t.Fatal(err)
	}
	_ = m.Apply(context.Background(), 1, value)
	t.Fatal("expected exit after first durable group")
}

func TestGraphOrderedCrashAfterFirstChunkReplays(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	cmd := exec.Command(os.Args[0], "-test.run=^TestGraphOrderedCrashChild$")
	cmd.Env = append(os.Environ(), "RHIZA_ORDERED_CRASH_DB="+path)
	err := cmd.Run()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 77 {
		t.Fatalf("crash helper: %v", err)
	}
	m, err := Open(path, 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	if _, _, err := m.GraphMutationReceipt(context.Background(), "request-0"); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("receipt while pending: %v", err)
	}
	value, err := types.EncodeGraphBatch(orderedBoundaryCommands(64))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatalf("replay: %v", err)
	}
	result, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN count(n)`, nil)
	if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(64) {
		t.Fatalf("rows=%v err=%v", result.Rows, err)
	}
	for _, id := range []string{"request-0", "request-31", "request-32", "request-63"} {
		_, found, err := m.GraphMutationReceipt(context.Background(), id)
		if err != nil || !found {
			t.Fatalf("receipt %s found=%v err=%v", id, found, err)
		}
	}
}

func TestGraphOrderedCommitUnknownAfterFirstChunk(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	m, err := Open(path, 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	cause := errors.New("lost acknowledgment")
	m.graph.afterCommitError = func() error { return cause }
	value, err := types.EncodeGraphBatch(orderedBoundaryCommands(64))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(context.Background(), 1, value); !errors.Is(err, ErrGraphCommitUnknown) || !errors.Is(err, cause) {
		t.Fatalf("apply=%v", err)
	}
	if _, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN count(n)`, nil); !errors.Is(err, ErrGraphCommitUnknown) {
		t.Fatalf("query=%v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path, 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if err := reopened.Apply(context.Background(), 1, value); err != nil {
		t.Fatal(err)
	}
	result, err := reopened.GraphQuery(context.Background(), `MATCH (n:Item) RETURN count(n)`, nil)
	if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(64) {
		t.Fatalf("rows=%v err=%v", result.Rows, err)
	}
}

func TestGraphOrderedRecoveryRequiredFailsClosed(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	calls := 0
	m.graph.queryError = func() error { calls++; return latticedb.ErrRecoveryRequired }
	value, err := types.EncodeGraphBatch(orderedBoundaryCommands(2))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(context.Background(), 1, value); !errors.Is(err, ErrGraphCommitUnknown) || !errors.Is(err, latticedb.ErrRecoveryRequired) {
		t.Fatalf("apply=%v", err)
	}
	if calls != 1 {
		t.Fatalf("query callbacks=%d, expected 1 without fallback", calls)
	}
	if _, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN count(n)`, nil); !errors.Is(err, ErrGraphCommitUnknown) {
		t.Fatalf("query=%v", err)
	}
}

func TestGraphOrderedUnclassifiedFailurePreservesCause(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	cause := errors.New("ordered query infrastructure sentinel")
	calls := 0
	m.graph.queryError = func() error { calls++; return cause }
	value, err := types.EncodeGraphBatch(orderedBoundaryCommands(2))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(context.Background(), 1, value); !errors.Is(err, cause) {
		t.Fatalf("apply=%v, want cause preserved", err)
	}
	if calls != 1 {
		t.Fatalf("query callbacks=%d, expected 1 without fallback", calls)
	}
}

func TestGraphOrderedRejectedSentinelDoesNotTriggerFallback(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	calls := 0
	m.graph.queryError = func() error { calls++; return latticedb.ErrOrderedUpdateRejected }
	value, err := types.EncodeGraphBatch(orderedBoundaryCommands(2))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(context.Background(), 1, value); !errors.Is(err, latticedb.ErrOrderedUpdateRejected) {
		t.Fatalf("apply=%v, want original cause", err)
	}
	if calls != 1 {
		t.Fatalf("query callbacks=%d, expected no fallback", calls)
	}
}

func TestGraphOrderedResourceAbortFallsBackWithoutDuplicate(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	calls := 0
	m.graph.queryError = func() error {
		calls++
		if calls == 2 {
			return latticedb.ErrResourceLimit
		}
		return nil
	}
	value, err := types.EncodeGraphBatch(orderedBoundaryCommands(3))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatal(err)
	}
	result, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN count(n)`, nil)
	if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(3) {
		t.Fatalf("rows=%v err=%v", result.Rows, err)
	}
	if calls != 5 {
		t.Fatalf("query calls=%d, want two aborted then three sequential", calls)
	}
}

func TestGraphOrderedRollbackNodeIDsAcrossReplicas(t *testing.T) {
	commands := orderedBoundaryCommands(3)
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	var ids [2][]uint64
	var publicRows [2]string
	for replica := range ids {
		path := filepath.Join(t.TempDir(), "db")
		m, err := Open(path, 1, 1024)
		if err != nil {
			t.Fatal(err)
		}
		if err := m.ConfigureLocalGraphNodePropertyIndexes([]types.GraphNodePropertyIndex{{Label: "Item", Property: "id"}}); err != nil {
			t.Fatal(err)
		}
		if replica == 1 {
			calls := 0
			m.graph.queryError = func() error {
				calls++
				if calls == 2 {
					return latticedb.ErrResourceLimit
				}
				return nil
			}
		}
		if err := m.Apply(context.Background(), 1, value); err != nil {
			t.Fatal(err)
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		m, err = Open(path, 1, 1024)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		result, queryErr := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN id(n), n.id ORDER BY n.id`, nil)
		t.Logf("replica %d public id query: rows=%v err=%v", replica, result.Rows, queryErr)
		if queryErr != nil || len(result.Rows) != len(commands) {
			t.Fatalf("replica %d public rows=%v err=%v", replica, result.Rows, queryErr)
		}
		publicRows[replica] = fmt.Sprint(result.Rows)
		err = m.graph.db.View(func(tx *latticedb.Tx) error {
			for i := range commands {
				found, err := tx.FindNodesByLabelProperty("Item", "id", int64(i), 2)
				if err != nil {
					return err
				}
				if len(found) != 1 {
					return fmt.Errorf("replica %d id %d: found %v", replica, i, found)
				}
				ids[replica] = append(ids[replica], found[0])
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := range ids[0] {
		if ids[0][i] != ids[1][i] {
			t.Fatalf("rollback changes node IDs across replicas: clean=%v fallback=%v", ids[0], ids[1])
		}
	}
	if publicRows[0] != publicRows[1] {
		t.Fatalf("rollback changes public node IDs across replicas: clean=%s fallback=%s", publicRows[0], publicRows[1])
	}
}

func TestGraphOrderedRollbackEdgeIDsAcrossReplicas(t *testing.T) {
	seed, err := types.EncodeGraphBatch([]types.GraphCommand{
		{RequestID: "seed-a", Cypher: `CREATE (:Item {id: 1})`},
		{RequestID: "seed-b", Cypher: `CREATE (:Item {id: 2})`},
	})
	if err != nil {
		t.Fatal(err)
	}
	commands := []types.GraphCommand{
		{RequestID: "edge-a", Cypher: `MATCH (a:Item {id: 1}), (b:Item {id: 2}) CREATE (a)-[:LINK {value: 1}]->(b)`},
		{RequestID: "edge-b", Cypher: `MATCH (a:Item {id: 1}), (b:Item {id: 2}) CREATE (a)-[:LINK {value: 2}]->(b)`},
		{RequestID: "edge-c", Cypher: `MATCH (a:Item {id: 1}), (b:Item {id: 2}) CREATE (a)-[:LINK {value: 3}]->(b)`},
	}
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	var rows [2]string
	for replica := range rows {
		path := filepath.Join(t.TempDir(), "db")
		m, err := Open(path, 1, 1024)
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(context.Background(), 1, seed); err != nil {
			t.Fatal(err)
		}
		if replica == 1 {
			calls := 0
			m.graph.queryError = func() error {
				calls++
				if calls == 2 {
					return latticedb.ErrResourceLimit
				}
				return nil
			}
		}
		if err := m.Apply(context.Background(), 2, value); err != nil {
			t.Fatal(err)
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		m, err = Open(path, 1, 1024)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		result, err := m.GraphQuery(context.Background(), `MATCH (a:Item)-[r:LINK]->(b:Item) RETURN id(r), r.value ORDER BY r.value`, nil)
		if err != nil || len(result.Rows) != len(commands) {
			t.Fatalf("replica %d public rows=%v err=%v", replica, result.Rows, err)
		}
		rows[replica] = fmt.Sprint(result.Rows)
	}
	if rows[0] != rows[1] {
		t.Fatalf("rollback changes public edge IDs across replicas: clean=%s fallback=%s", rows[0], rows[1])
	}
}

func TestGraphOrderedDuplicateAcrossChunkKeepsFirstReceipt(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	commands := orderedBoundaryCommands(33)
	commands[32].RequestID = commands[0].RequestID
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatal(err)
	}
	receipt, found, err := m.GraphMutationReceipt(context.Background(), commands[0].RequestID)
	if err != nil || !found || receipt.Status != types.MutationCommitted {
		t.Fatalf("receipt=%+v found=%v err=%v", receipt, found, err)
	}
	result, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN count(n)`, nil)
	if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(32) {
		t.Fatalf("rows=%v err=%v", result.Rows, err)
	}
}

func TestGraphOrderedActualBudgetExhaustionAfterCommittedChunk(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	// Seed enough graph pages that repeated individually valid updates can fill
	// the ordered group's cumulative page-work budget.
	if err := m.graph.db.Update(func(tx *latticedb.Tx) error {
		payload := strings.Repeat("x", 32)
		for i := 0; i < 1000; i++ {
			if _, err := tx.QueryContext(context.Background(), `CREATE (:Seed {id: $id, payload: $payload, value: 0})`, map[string]any{"id": i, "payload": payload}, graphQueryOptions()); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	seed, err := m.GraphQuery(context.Background(), `MATCH (n:Seed) RETURN count(n)`, nil)
	if err != nil || len(seed.Rows) != 1 || seed.Rows[0][0] != int64(1000) {
		t.Fatalf("seed rows=%v err=%v", seed.Rows, err)
	}
	callbacks := make([]func(*latticedb.Tx) error, 32)
	attempts := 0
	for i := range callbacks {
		i := i
		callbacks[i] = func(tx *latticedb.Tx) error {
			attempts++
			_, err := tx.QueryContext(context.Background(), `MATCH (n:Seed) SET n.value = $value`, map[string]any{"value": i}, graphQueryOptions())
			return err
		}
	}
	probeResults, probeErr := m.graph.db.OrderedUpdateStopOnRejectionContext(context.Background(), callbacks)
	t.Logf("direct ordered probe attempts=%d error=%v", attempts, probeErr)
	for i, result := range probeResults {
		if result.Err != nil {
			t.Logf("direct ordered result %d error=%v", i, result.Err)
		}
	}
	if !errors.Is(probeErr, latticedb.ErrOrderedUpdateRejected) || attempts < 2 {
		t.Fatalf("expected cumulative group rejection after multiple callbacks; attempts=%d err=%v", attempts, probeErr)
	}
	commands := orderedBoundaryCommands(64)
	for i := 32; i < len(commands); i++ {
		commands[i] = types.GraphCommand{RequestID: fmt.Sprintf("request-%d", i), Cypher: `MATCH (n:Seed) SET n.value = n.value + 1`}
	}
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	m.graph.queryError = func() error { calls++; return nil }
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatal(err)
	}
	if calls <= 64 {
		t.Fatalf("cumulative budget did not trigger rollback/fallback: calls=%d", calls)
	}
	t.Logf("queries executed=%d: group rolled back and sequential replay occurred", calls)
	result, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN count(n)`, nil)
	if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(32) {
		t.Fatalf("committed-prefix rows=%v err=%v", result.Rows, err)
	}
	updated, err := m.GraphQuery(context.Background(), `MATCH (n:Seed) WHERE n.value = 32 RETURN count(n)`, nil)
	if err != nil || len(updated.Rows) != 1 || updated.Rows[0][0] != int64(1000) {
		t.Fatalf("replayed-suffix rows=%v err=%v", updated.Rows, err)
	}
	for _, command := range commands {
		receipt, found, err := m.GraphMutationReceipt(context.Background(), command.RequestID)
		if err != nil || !found || receipt.Status != types.MutationCommitted {
			t.Fatalf("receipt %s=%+v found=%v err=%v", command.RequestID, receipt, found, err)
		}
	}
}
