package materializer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	latticedb "github.com/mrchypark/latticedb-go"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

type cancelAfterGraphCommitContext struct {
	context.Context
	db   *latticedb.DB
	done chan struct{}
	once sync.Once
}

func newCancelAfterGraphCommitContext(db *latticedb.DB) *cancelAfterGraphCommitContext {
	return &cancelAfterGraphCommitContext{Context: context.Background(), db: db, done: make(chan struct{})}
}

func (ctx *cancelAfterGraphCommitContext) Done() <-chan struct{} { return ctx.done }

func (ctx *cancelAfterGraphCommitContext) Err() error {
	select {
	case <-ctx.done:
		return context.Canceled
	default:
	}
	visible := false
	err := ctx.db.View(func(tx *latticedb.Tx) error {
		result, err := tx.QueryContext(context.Background(), `MATCH (n:Item {id: 'first'}) RETURN n.id`, nil, latticedb.QueryOptions{MaxRows: 1})
		visible = err == nil && len(result.Rows) > 0
		return err
	})
	if err == nil && visible {
		ctx.once.Do(func() { close(ctx.done) })
	}
	select {
	case <-ctx.done:
		return context.Canceled
	default:
		return nil
	}
}

func TestGraphBatchDoesNotExposePartialStateAtOldSlotAfterCancellation(t *testing.T) {
	commands := []types.GraphCommand{
		{RequestID: "first", Cypher: `CREATE (:Item {id: 'first'})`, Events: []types.GraphStreamEvent{{Stream: "events", Kind: "created", Payload: "first"}}},
		{RequestID: "second", Cypher: `CREATE (:Item {id: 'second'})`},
	}
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "sqlite.db")
	m, err := Open(path, 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	longPollErr := make(chan error, 1)
	go func() {
		_, _, err := m.GraphReadStream(context.Background(), "events", 0, 10, 2*time.Second)
		longPollErr <- err
	}()
	time.Sleep(10 * time.Millisecond)
	applyErr := m.ApplyBatch(newCancelAfterGraphCommitContext(m.graph.db), []quepaxa.DecidedValue{{Slot: 1, Value: value}})
	if !errors.Is(applyErr, context.Canceled) {
		t.Fatalf("ApplyBatch error=%v, want cancellation", applyErr)
	}
	select {
	case err := <-longPollErr:
		if !errors.Is(err, ErrGraphApplyPending) {
			t.Fatalf("long-poll error=%v, want pending publication", err)
		}
	case <-time.After(time.Second):
		t.Fatal("long-poll did not wake when graph publication became pending")
	}
	if _, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n.id`, nil); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("GraphQuery error=%v, want pending publication", err)
	}
	if _, _, err := m.GraphMutationReceipt(context.Background(), "first"); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("GraphMutationReceipt error=%v, want pending publication", err)
	}
	if _, _, err := m.GraphReadStream(context.Background(), "events", 0, 10, 0); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("GraphReadStream error=%v, want pending publication", err)
	}
	if _, _, _, err := m.GraphStreamOffset(context.Background(), "events", "consumer"); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("GraphStreamOffset error=%v, want pending publication", err)
	}
	if _, err := m.GraphReachable(context.Background(), types.GraphReachableRequest{
		StartLabel: "Item", StartProperty: "id", StartValue: "first", EdgeType: "REL", ResultProperty: "id",
		MaxDepth: 1, MaxResults: 1, MaxScannedEdges: 1, MaxBytes: 128,
	}); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("GraphReachable error=%v, want pending publication", err)
	}
	if _, err := m.GraphRequestMatches(context.Background(), commands[0]); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("GraphRequestMatches error=%v, want pending publication", err)
	}
	if _, err := m.graphRequestExists("first"); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("graphRequestExists error=%v, want pending publication", err)
	}
	if err := m.Health(context.Background()); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("Health error=%v, want pending publication", err)
	}
	if _, _, _, err := m.CheckpointFilesAt(context.Background()); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("CheckpointFilesAt error=%v, want pending publication", err)
	}
	if closeErr := m.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err := ValidateLocalGraphStorage(filepath.Join(filepath.Dir(path), "latticedb", "graph.ltdb"), false); err != nil {
		t.Fatalf("read-only graph policy validation rejected recoverable publication marker: %v", err)
	}
	reopened, err := Open(path, 1, 1024)
	if err != nil {
		t.Fatalf("reopen partial graph: %v", err)
	}
	if _, err := reopened.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n.id`, nil); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("reopened GraphQuery error=%v, want pending publication", err)
	}
	for name, altered := range map[string][]types.GraphCommand{
		"order": {commands[1], commands[0]},
		"tail":  {commands[0], commands[1], {RequestID: "tail", Cypher: `CREATE (:Item {id: 'tail'})`}},
	} {
		changedValue, err := types.EncodeGraphBatch(altered)
		if err != nil {
			t.Fatal(err)
		}
		if err := reopened.Apply(context.Background(), 1, changedValue); !errors.Is(err, ErrGraphApplyPending) {
			t.Errorf("%s replay error=%v, want pending decision hash mismatch", name, err)
		}
	}
	if err := reopened.Apply(context.Background(), 1, policySQL(t, "CREATE TABLE not_graph (id INTEGER)")); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("non-graph replacement error=%v, want pending decision hash mismatch", err)
	}
	replayErr := reopened.Apply(context.Background(), 1, value)
	if replayErr != nil {
		t.Fatalf("replay interrupted graph slot: %v", replayErr)
	}
	if _, found, err := reopened.graph.getMetadataValue(graphPendingKey); err != nil || found {
		t.Fatalf("pending marker after completion found=%v err=%v", found, err)
	}
	journalBytes, err := reopened.graph.getMetadata(graphJournalKey)
	if err != nil {
		t.Fatal(err)
	}
	journal, err := decodeGraphJournal(journalBytes)
	if err != nil || len(journal) != 1 || journal[0].Slot != 1 {
		t.Fatalf("completed journal=%+v err=%v", journal, err)
	}
	replayedResult, replayedQueryErr := reopened.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n.id ORDER BY n.id`, nil)
	if replayedQueryErr != nil || replayedResult.AppliedSlot != 1 || len(replayedResult.Rows) != 2 {
		t.Fatalf("replay result slot=%d rows=%v err=%v, want both commands at slot 1", replayedResult.AppliedSlot, replayedResult.Rows, replayedQueryErr)
	}
	replayedRecords, replayedStreamSlot, replayedStreamErr := reopened.GraphReadStream(context.Background(), "events", 0, 10, 0)
	if replayedStreamErr != nil || replayedStreamSlot != 1 || len(replayedRecords) != 1 {
		t.Fatalf("replay stream slot=%d records=%v err=%v, want one event at slot 1", replayedStreamSlot, replayedRecords, replayedStreamErr)
	}
	if _, found, err := reopened.GraphMutationReceipt(context.Background(), "first"); err != nil || !found {
		t.Fatalf("first replay receipt found=%v err=%v", found, err)
	}
	if _, found, err := reopened.GraphMutationReceipt(context.Background(), "second"); err != nil || !found {
		t.Fatalf("second replay receipt found=%v err=%v", found, err)
	}
	var nonce [types.ReadBarrierNonceSize]byte
	barrier := types.EncodeReadBarrier(nonce)
	decisions := make([]quepaxa.DecidedValue, 1024)
	for i := range decisions {
		decisions[i] = quepaxa.DecidedValue{Slot: quepaxa.Slot(i + 2), Value: barrier}
	}
	if err := reopened.ApplyBatch(context.Background(), decisions); err != nil {
		t.Fatal(err)
	}
	if receipt, found, err := reopened.GraphMutationReceipt(context.Background(), "first"); err != nil || found {
		t.Fatalf("expired receipt tip=%d receipt=%+v found=%v err=%v, want outside retry window", reopened.Tip(), receipt, found, err)
	}
	if closeErr := reopened.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
}

type crashAfterGraphCommitContext struct {
	context.Context
	db *latticedb.DB
}

func (ctx crashAfterGraphCommitContext) Err() error {
	visible := false
	_ = ctx.db.View(func(tx *latticedb.Tx) error {
		result, err := tx.QueryContext(context.Background(), `MATCH (n:Item {id: 'first'}) RETURN n.id`, nil, latticedb.QueryOptions{MaxRows: 1})
		visible = err == nil && len(result.Rows) > 0
		return nil
	})
	if visible {
		os.Exit(77)
	}
	return nil
}

func TestGraphPartialApplyProcessCrashChild(t *testing.T) {
	path := os.Getenv("RHIZA_GRAPH_CRASH_DB")
	if path == "" {
		t.Skip("subprocess helper")
	}
	m, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	commands := []types.GraphCommand{
		{RequestID: "first", Cypher: `CREATE (:Item {id: 'first'})`, Events: []types.GraphStreamEvent{{Stream: "events", Kind: "created", Payload: "first"}}},
		{RequestID: "second", Cypher: `CREATE (:Item {id: 'second'})`},
	}
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	_ = m.ApplyBatch(crashAfterGraphCommitContext{Context: context.Background(), db: m.graph.db}, []quepaxa.DecidedValue{{Slot: 1, Value: value}})
	t.Fatal("expected process exit after the first graph command commit")
}

func TestGraphPartialApplyIsGatedAcrossProcessCrashAndExactReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sqlite.db")
	cmd := exec.Command(os.Args[0], "-test.run=^TestGraphPartialApplyProcessCrashChild$")
	cmd.Env = append(os.Environ(), "RHIZA_GRAPH_CRASH_DB="+path)
	err := cmd.Run()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 77 {
		t.Fatalf("crash helper error=%v, want exit code 77", err)
	}
	m, err := Open(path, 1)
	if err != nil {
		t.Fatalf("open after process crash: %v", err)
	}
	defer m.Close()
	if _, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n.id`, nil); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("GraphQuery after crash error=%v, want pending publication", err)
	}
	commands := []types.GraphCommand{
		{RequestID: "first", Cypher: `CREATE (:Item {id: 'first'})`, Events: []types.GraphStreamEvent{{Stream: "events", Kind: "created", Payload: "first"}}},
		{RequestID: "second", Cypher: `CREATE (:Item {id: 'second'})`},
	}
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatalf("exact replay after process crash: %v", err)
	}
	result, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n.id ORDER BY n.id`, nil)
	if err != nil || len(result.Rows) != 2 {
		t.Fatalf("replayed rows=%v err=%v, want both commands", result.Rows, err)
	}
	records, _, err := m.GraphReadStream(context.Background(), "events", 0, 10, 0)
	if err != nil || len(records) != 1 {
		t.Fatalf("replayed stream records=%v err=%v, want exactly one event", records, err)
	}
}

func TestGraphStoragePolicyRejectsMalformedMetadata(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  []byte
		data []byte
	}{
		{name: "pending marker", key: graphPendingKey, data: []byte{1}},
		{name: "storage policy", key: graphFormatKey, data: []byte("future-policy")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "sqlite.db")
			m, err := Open(path, 1)
			if err != nil {
				t.Fatal(err)
			}
			if err := m.graph.db.Update(func(tx *latticedb.Tx) error { return tx.PutAppMetadata(tc.key, tc.data) }); err != nil {
				t.Fatal(err)
			}
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := Open(path, 1); err == nil {
				t.Fatal("open accepted malformed or unsupported graph metadata")
			}
		})
	}
}

func TestReadonlyLocalGraphPolicyValidationPreservesGraphFiles(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sqlite.db")
	m, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	graphPath := filepath.Join(filepath.Dir(path), "latticedb", "graph.ltdb")
	if err := ValidateLocalGraphStorage(graphPath, false); err != nil {
		t.Fatalf("valid graph storage rejected: %v", err)
	}
	db, err := latticedb.Open(graphPath, latticedb.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *latticedb.Tx) error { return tx.PutAppMetadata(graphFormatKey, []byte("slot-publication-v1")) }); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	before := make(map[string][]byte)
	if err := filepath.WalkDir(graphPath, func(file string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil || entry.IsDir() {
			return walkErr
		}
		data, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		before[filepath.Base(file)] = data
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := ValidateLocalGraphStorage(graphPath, false); err == nil {
		t.Fatal("pre-policy-7 graph storage was accepted")
	}
	if _, err := Open(path, 1); err == nil {
		t.Fatal("materializer opened pre-policy-7 graph storage")
	}
	after := make(map[string][]byte)
	if err := filepath.WalkDir(graphPath, func(file string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil || entry.IsDir() {
			return walkErr
		}
		data, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		after[filepath.Base(file)] = data
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatal("read-only graph policy validation changed graph storage files")
	}
	if err := ValidateLocalGraphStorage(filepath.Join(t.TempDir(), "missing", "graph.ltdb"), true); err != nil {
		t.Fatalf("fresh absent graph storage was rejected: %v", err)
	}
}

func TestUnknownCommitPoisonsReadsAndApplyUntilReopen(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	m.graph.mu.Lock()
	m.graph.poisonCommitOutcome()
	m.graph.mu.Unlock()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := m.GraphQuery(canceled, `RETURN 1 AS value`, nil); !errors.Is(err, ErrGraphCommitUnknown) {
		t.Fatalf("GraphQuery error=%v, want commit outcome unknown", err)
	}
	if _, _, err := m.GraphMutationReceipt(context.Background(), "request"); !errors.Is(err, ErrGraphCommitUnknown) {
		t.Fatalf("GraphMutationReceipt error=%v, want commit outcome unknown", err)
	}
	if _, _, _, err := m.GraphStreamOffset(canceled, "events", "consumer"); !errors.Is(err, ErrGraphCommitUnknown) {
		t.Fatalf("GraphStreamOffset error=%v, want commit outcome unknown", err)
	}
	if err := m.Health(canceled); !errors.Is(err, ErrGraphCommitUnknown) {
		t.Fatalf("Health error=%v, want commit outcome unknown", err)
	}
	if err := m.Apply(canceled, 1, policySQL(t, "CREATE TABLE blocked (id INTEGER)")); !errors.Is(err, ErrGraphCommitUnknown) {
		t.Fatalf("Apply error=%v, want commit outcome unknown", err)
	}
}

func TestGraphCommitAcknowledgementLossPoisonsUntilReopen(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
	}{
		{name: "wrapped cancellation", cause: fmt.Errorf("commit acknowledgement: %w", context.Canceled)},
		{name: "unclassified error", cause: errors.New("simulated commit acknowledgement loss")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "sqlite.db")
			m, err := Open(path, 1)
			if err != nil {
				t.Fatal(err)
			}
			command := types.GraphCommand{
				RequestID: "committed-before-ack-loss",
				Cypher:    `CREATE (:Item {id: 'committed'})`,
				Events:    []types.GraphStreamEvent{{Stream: "events", Kind: "created", Payload: "committed"}},
			}
			value, err := types.EncodeGraphCommand(command)
			if err != nil {
				t.Fatal(err)
			}
			injected := false
			m.graph.afterCommitError = func() error {
				injected = true
				return tc.cause
			}
			applyErr := m.Apply(context.Background(), 1, value)
			if !injected || !errors.Is(applyErr, ErrGraphCommitUnknown) || !errors.Is(applyErr, tc.cause) {
				t.Fatalf("Apply error=%v injected=%v, want unknown commit and cause %v", applyErr, injected, tc.cause)
			}
			if _, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n.id`, nil); !errors.Is(err, ErrGraphCommitUnknown) {
				t.Fatalf("GraphQuery error=%v, want unknown commit", err)
			}
			if err := m.Apply(context.Background(), 1, value); !errors.Is(err, ErrGraphCommitUnknown) {
				t.Fatalf("same-instance Apply error=%v, want unknown commit", err)
			}
			committed, found, err := m.graph.request(command.RequestID)
			if err != nil || !found || committed.Receipt.Status != types.MutationCommitted {
				t.Fatalf("durable request=%+v found=%v err=%v, want original committed receipt", committed, found, err)
			}
			rows, err := m.graph.db.Query(`MATCH (n:Item {id: 'committed'}) RETURN n.id`, nil)
			if err != nil || len(rows.Rows) != 1 {
				t.Fatalf("durable graph effects rows=%v err=%v, want one committed node", rows.Rows, err)
			}
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
			m, err = Open(path, 1)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			if err := m.Apply(context.Background(), 1, value); err != nil {
				t.Fatalf("exact replay after reopen: %v", err)
			}
			result, err := m.GraphQuery(context.Background(), `MATCH (n:Item {id: 'committed'}) RETURN n.id`, nil)
			if err != nil || result.AppliedSlot != 1 || len(result.Rows) != 1 {
				t.Fatalf("replayed result slot=%d rows=%v err=%v", result.AppliedSlot, result.Rows, err)
			}
			receipt, found, err := m.GraphMutationReceipt(context.Background(), command.RequestID)
			if err != nil || !found || receipt.Status != types.MutationCommitted {
				t.Fatalf("replayed receipt=%+v found=%v err=%v", receipt, found, err)
			}
			records, _, err := m.GraphReadStream(context.Background(), "events", 0, 10, 0)
			if err != nil || len(records) != 1 {
				t.Fatalf("replayed records=%v err=%v, want one event", records, err)
			}
		})
	}
}

func TestRejectedReceiptCommitAcknowledgementLossPoisonsUntilReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sqlite.db")
	m, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	command := types.GraphCommand{RequestID: "rejected-before-ack-loss", Cypher: `MATCH (`}
	value, err := types.EncodeGraphCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	injected := false
	m.graph.afterCommitError = func() error {
		injected = true
		return errors.New("simulated rejection commit acknowledgement loss")
	}
	applyErr := m.Apply(context.Background(), 1, value)
	if !injected || !errors.Is(applyErr, ErrGraphCommitUnknown) {
		t.Fatalf("Apply error=%v injected=%v, want unknown rejection commit", applyErr, injected)
	}
	stored, found, err := m.graph.request(command.RequestID)
	if err != nil || !found || stored.Receipt.Status != types.MutationRejected {
		t.Fatalf("stored rejection=%+v found=%v err=%v", stored, found, err)
	}
	if _, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n.id`, nil); !errors.Is(err, ErrGraphCommitUnknown) {
		t.Fatalf("GraphQuery error=%v, want unknown commit", err)
	}
	if err := m.Apply(context.Background(), 1, value); !errors.Is(err, ErrGraphCommitUnknown) {
		t.Fatalf("same-instance Apply error=%v, want unknown commit", err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m, err = Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatalf("exact replay after reopen: %v", err)
	}
	if _, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n.id`, nil); err != nil {
		t.Fatal(err)
	}
	receipt, found, err := m.GraphMutationReceipt(context.Background(), command.RequestID)
	if err != nil || !found || receipt.Status != types.MutationRejected {
		t.Fatalf("replayed rejection=%+v found=%v err=%v", receipt, found, err)
	}
}

func TestFailedRejectionRecordingDoesNotPersistReceipt(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.graph.db.Update(func(tx *latticedb.Tx) error { return tx.PutAppMetadata(graphJournalKey, []byte{1}) }); err != nil {
		t.Fatal(err)
	}
	command := types.GraphCommand{RequestID: "no-rejection-on-record-failure", Cypher: `MATCH (`}
	value, err := types.EncodeGraphCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(context.Background(), 1, value); err == nil {
		t.Fatal("Apply succeeded despite failed rejection metadata transaction")
	}
	if _, found, err := m.graph.request(command.RequestID); err != nil || found {
		t.Fatalf("request after failed rejection recording found=%v err=%v, want no receipt", found, err)
	}
	rows, err := m.graph.db.Query(`MATCH (n:Item) RETURN n.id`, nil)
	if err != nil || len(rows.Rows) != 0 {
		t.Fatalf("graph effects after rejected command rows=%v err=%v", rows.Rows, err)
	}
}

func TestGraphEffectsAndPendingMarkerRollbackTogether(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	conflict := encodeGraphPending(graphJournalEntry{Slot: 99, Hash: sha256.Sum256([]byte("conflict"))})
	if err := m.graph.db.Update(func(tx *latticedb.Tx) error { return tx.PutAppMetadata(graphPendingKey, conflict) }); err != nil {
		t.Fatal(err)
	}
	command := types.GraphCommand{RequestID: "rolled-back", Cypher: `CREATE (:Item {id: 'rolled-back'})`}
	value, err := types.EncodeGraphCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(context.Background(), 1, value); err == nil {
		t.Fatal("apply succeeded despite conflicting pending marker")
	}
	result, err := m.graph.db.Query(`MATCH (n:Item {id: 'rolled-back'}) RETURN n.id`, nil)
	if err != nil || len(result.Rows) != 0 {
		t.Fatalf("graph effects after rollback rows=%v err=%v", result.Rows, err)
	}
	if _, found, err := m.graph.request("rolled-back"); err != nil || found {
		t.Fatalf("receipt after rollback found=%v err=%v", found, err)
	}
}

func TestCompletedGraphSlotRemainsHiddenUntilSQLiteBatchReplays(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sqlite.db")
	m, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	command := types.GraphCommand{RequestID: "complete-before-sql", Cypher: `CREATE (:Item {id: 'first'})`}
	value, err := types.EncodeGraphCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	ctx := newCancelAfterGraphCommitContext(m.graph.db)
	if err := m.Apply(ctx, 1, value); err == nil {
		t.Fatal("Apply succeeded despite cancellation after graph commit")
	}
	if m.Tip() != 0 || m.graphTip() != 1 {
		t.Fatalf("SQLite tip=%d graph tip=%d, want graph-ahead state", m.Tip(), m.graphTip())
	}
	if _, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n.id`, nil); err == nil {
		t.Fatal("GraphQuery exposed graph-complete/SQLite-uncommitted slot")
	}
	m.graph.mu.RLock()
	commitUnknown := m.graph.commitUnknown
	m.graph.mu.RUnlock()
	if commitUnknown {
		t.Fatal("known pre-commit rollback poisoned graph state")
	}
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatalf("same-instance replay after known rollback: %v", err)
	}
	result, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n.id`, nil)
	if err != nil || result.AppliedSlot != 1 || len(result.Rows) != 1 {
		t.Fatalf("same-instance replay slot=%d rows=%v err=%v", result.AppliedSlot, result.Rows, err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m, err = Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatalf("replay graph-complete/SQLite-uncommitted slot: %v", err)
	}
	result, err = m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n.id`, nil)
	if err != nil || result.AppliedSlot != 1 || len(result.Rows) != 1 {
		t.Fatalf("replayed graph slot=%d rows=%v err=%v", result.AppliedSlot, result.Rows, err)
	}
}

func TestSQLiteCommitAcknowledgementLossReopensAtCommittedTip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sqlite.db")
	m, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	graphCommand := types.GraphCommand{
		RequestID: "sqlite-commit-graph",
		Cypher:    `CREATE (:Item {id: 'sqlite-committed'})`,
		Events:    []types.GraphStreamEvent{{Stream: "events", Kind: "created", Payload: "sqlite-committed"}},
	}
	graphValue, err := types.EncodeGraphCommand(graphCommand)
	if err != nil {
		t.Fatal(err)
	}
	decisions := []quepaxa.DecidedValue{
		{Slot: 1, Value: graphValue},
		{Slot: 2, Value: policySQL(t, "CREATE TABLE sql_commit_effect (value INTEGER)")},
		{Slot: 3, Value: policySQL(t, "INSERT INTO sql_commit_effect VALUES (7)")},
	}
	commitCause := errors.New("simulated SQLite commit acknowledgement loss")
	injected := false
	m.afterApplyCommitError = func() error {
		injected = true
		return commitCause
	}
	applyErr := m.ApplyBatch(context.Background(), decisions)
	if !injected || !errors.Is(applyErr, ErrGraphCommitUnknown) || !errors.Is(applyErr, commitCause) {
		t.Fatalf("ApplyBatch error=%v injected=%v, want unknown commit and cause", applyErr, injected)
	}
	if m.Tip() != 0 {
		t.Fatalf("in-memory tip=%d, want old tip while outcome is unknown", m.Tip())
	}
	if _, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n.id`, nil); !errors.Is(err, ErrGraphCommitUnknown) {
		t.Fatalf("GraphQuery error=%v, want unknown commit", err)
	}
	if err := m.ApplyBatch(context.Background(), decisions); !errors.Is(err, ErrGraphCommitUnknown) {
		t.Fatalf("same-instance ApplyBatch error=%v, want unknown commit", err)
	}
	rows, err := m.Query(context.Background(), "SELECT COUNT(*) FROM sql_commit_effect")
	if err != nil {
		t.Fatal(err)
	}
	var sqlRows int
	if !rows.Next() || rows.Scan(&sqlRows) != nil || sqlRows != 1 {
		rows.Close()
		t.Fatalf("committed SQL row count=%d, want 1", sqlRows)
	}
	rows.Close()
	if request, found, err := m.graph.request(graphCommand.RequestID); err != nil || !found || request.Receipt.Status != types.MutationCommitted {
		t.Fatalf("committed graph request=%+v found=%v err=%v", request, found, err)
	}
	journalBytes, err := m.graph.getMetadata(graphJournalKey)
	if err != nil {
		t.Fatal(err)
	}
	journal, err := decodeGraphJournal(journalBytes)
	if err != nil || len(journal) != 1 || journal[0].Slot != 1 {
		t.Fatalf("graph journal before reopen=%+v err=%v, want completed slot 1", journal, err)
	}
	if _, found, err := m.graph.getMetadataValue(graphPendingKey); err != nil || found {
		t.Fatalf("pending graph marker before reopen found=%v err=%v", found, err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m, err = Open(path, 1)
	if err != nil {
		t.Fatalf("reopen committed SQLite state: %v", err)
	}
	defer m.Close()
	if m.Tip() != 3 {
		t.Fatalf("reopened tip=%d, want committed SQLite tip 3", m.Tip())
	}
	if err := m.ApplyBatch(context.Background(), decisions); err != nil {
		t.Fatalf("replay committed decision prefix: %v", err)
	}
	rows, err = m.Query(context.Background(), "SELECT COUNT(*) FROM sql_commit_effect")
	if err != nil {
		t.Fatal(err)
	}
	sqlRows = 0
	if !rows.Next() || rows.Scan(&sqlRows) != nil || sqlRows != 1 {
		rows.Close()
		t.Fatalf("SQL row count after replay=%d, want 1", sqlRows)
	}
	rows.Close()
	graphResult, err := m.GraphQuery(context.Background(), `MATCH (n:Item {id: 'sqlite-committed'}) RETURN n.id`, nil)
	if err != nil || graphResult.AppliedSlot != 3 || len(graphResult.Rows) != 1 {
		t.Fatalf("graph after replay slot=%d rows=%v err=%v", graphResult.AppliedSlot, graphResult.Rows, err)
	}
	streamRecords, _, err := m.GraphReadStream(context.Background(), "events", 0, 10, 0)
	if err != nil || len(streamRecords) != 1 {
		t.Fatalf("stream after replay records=%v err=%v, want exactly one event", streamRecords, err)
	}
}

func TestSQLReceiptLookupsFailClosedAfterSQLiteCommitAcknowledgementLoss(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sqlite.db")
	m, err := Open(path, 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	old := types.SQLCommand{RequestID: "old-receipt", SQL: "CREATE TABLE old_receipt (id INTEGER)"}
	oldValue, err := types.EncodeSQLBatch([]types.SQLCommand{old})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1, oldValue); err != nil {
		t.Fatal(err)
	}
	var nonce [types.ReadBarrierNonceSize]byte
	decisions := make([]quepaxa.DecidedValue, 0, 1023)
	for slot := uint64(2); slot <= 1024; slot++ {
		decisions = append(decisions, quepaxa.DecidedValue{Slot: quepaxa.Slot(slot), Value: types.EncodeReadBarrier(nonce)})
	}
	if err := m.ApplyBatch(ctx, decisions); err != nil {
		t.Fatalf("advance to receipt expiry boundary: %v", err)
	}
	newCommand := types.SQLCommand{RequestID: "landed-receipt", SQL: "CREATE TABLE landed_receipt (id INTEGER)"}
	newValue, err := types.EncodeSQLBatch([]types.SQLCommand{newCommand})
	if err != nil {
		t.Fatal(err)
	}
	injected := false
	m.afterApplyCommitError = func() error {
		injected = true
		return errors.New("simulated SQLite acknowledgement loss")
	}
	if err := m.Apply(ctx, 1025, newValue); !errors.Is(err, ErrGraphCommitUnknown) || !injected {
		t.Fatalf("Apply error=%v injected=%v, want unknown committed outcome", err, injected)
	}
	if m.Tip() != 1024 {
		t.Fatalf("in-memory tip=%d, want stale pre-commit tip 1024", m.Tip())
	}

	if _, found, _, err := m.SQLRequestStatus(ctx, newCommand); !errors.Is(err, ErrGraphCommitUnknown) || found {
		t.Fatalf("new receipt status found=%v err=%v, want explicit unknown outcome", found, err)
	}
	if _, found, err := m.MutationReceipt(ctx, types.MutationSQL, newCommand.RequestID); !errors.Is(err, ErrGraphCommitUnknown) || found {
		t.Fatalf("new MutationReceipt found=%v err=%v, want explicit unknown outcome", found, err)
	}
	oldFingerprint, err := types.SQLFingerprint(old)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, _, err := m.SQLRequestStatusFingerprint(ctx, old.RequestID, oldFingerprint); !errors.Is(err, ErrGraphCommitUnknown) || found {
		t.Fatalf("old receipt status found=%v err=%v, want explicit unknown outcome", found, err)
	}
	if matches, err := m.SQLRequestMatches(ctx, newCommand); !errors.Is(err, ErrGraphCommitUnknown) || matches {
		t.Fatalf("new request preflight matches=%v err=%v, want explicit unknown outcome", matches, err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m, err = Open(path, 1, 1024)
	if err != nil {
		t.Fatalf("reopen committed receipts: %v", err)
	}
	defer m.Close()
	if receipt, found, _, err := m.SQLRequestStatus(ctx, newCommand); err != nil || !found || receipt.Slot != 1025 {
		t.Fatalf("reopened new receipt=%+v found=%v err=%v", receipt, found, err)
	}
	if _, found, _, err := m.SQLRequestStatusFingerprint(ctx, old.RequestID, oldFingerprint); err != nil || found {
		t.Fatalf("reopened expired old receipt found=%v err=%v, want expired", found, err)
	}
	if _, found, err := m.MutationReceipt(ctx, types.MutationSQL, newCommand.RequestID); err != nil || !found {
		t.Fatalf("reopened new MutationReceipt found=%v err=%v", found, err)
	}
	if matches, err := m.SQLRequestMatches(ctx, newCommand); err != nil || !matches {
		t.Fatalf("reopened new request preflight matches=%v err=%v", matches, err)
	}
}

func TestEarlierCompletedGraphSlotCannotUnlockLaterPendingSlot(t *testing.T) {
	ctx := context.Background()
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	priorCommand := types.GraphCommand{RequestID: "prior", Cypher: `CREATE (:Item {id: 'prior'})`}
	priorValue, err := types.EncodeGraphCommand(priorCommand)
	if err != nil {
		t.Fatal(err)
	}
	priorCommands, priorGraph, err := types.DecodeGraphBatch(priorValue)
	if err != nil || !priorGraph {
		t.Fatalf("prior graph decode=%v err=%v", priorGraph, err)
	}
	if err := m.applyGraph(ctx, 1, priorValue, priorCommands, true, 0); err != nil {
		t.Fatal(err)
	}
	middleValue := policySQL(t, "CREATE TABLE replay_middle (id INTEGER)")
	if err := m.applyGraph(ctx, 2, middleValue, nil, false, 1); err != nil {
		t.Fatal(err)
	}
	commands := []types.GraphCommand{
		{RequestID: "later-first", Cypher: `CREATE (:Item {id: 'later-first'})`},
		{RequestID: "later-second", Cypher: `CREATE (:Item {id: 'later-second'})`},
	}
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	fingerprint, err := prepareGraphCommand(commands[0])
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(value)
	m.graph.mu.Lock()
	err = m.graph.applyCommand(ctx, 3, hash, commands[0], fingerprint, false, 2)
	if err == nil {
		m.graph.pending = &graphJournalEntry{Slot: 3, Hash: hash}
	}
	m.graph.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err := m.applyGraph(ctx, 1, priorValue, priorCommands, true, 0); err != nil {
		t.Fatalf("earlier completed slot evidence replay error=%v", err)
	}
	if _, err := m.GraphQuery(ctx, `MATCH (n:Item) RETURN n.id`, nil); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("GraphQuery error=%v, want later pending slot", err)
	}
	if err := m.Apply(ctx, 1, priorValue); err != nil {
		t.Fatalf("replay completed prefix before pending slot: %v", err)
	}
	if _, err := m.GraphQuery(ctx, `MATCH (n:Item) RETURN n.id`, nil); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("GraphQuery after committed prefix error=%v, want later pending slot", err)
	}
	if err := m.Apply(ctx, 2, middleValue); err != nil {
		t.Fatalf("replay non-graph prefix before pending slot: %v", err)
	}
	if _, err := m.GraphQuery(ctx, `MATCH (n:Item) RETURN n.id`, nil); !errors.Is(err, ErrGraphApplyPending) {
		t.Fatalf("GraphQuery after non-graph prefix error=%v, want later pending slot", err)
	}
	if err := m.Apply(ctx, 3, value); err != nil {
		t.Fatalf("exact replay of pending later slot: %v", err)
	}
	result, err := m.GraphQuery(ctx, `MATCH (n:Item) RETURN n.id`, nil)
	if err != nil || result.AppliedSlot != 3 || len(result.Rows) != 3 {
		t.Fatalf("replayed graph slot=%d rows=%v err=%v", result.AppliedSlot, result.Rows, err)
	}
}

func TestCleanCheckpointCanReplaceDirtyPendingTarget(t *testing.T) {
	ctx := context.Background()
	source, err := Open(filepath.Join(t.TempDir(), "source.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	files, _, cleanup, err := source.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	defer source.Close()

	target, err := Open(filepath.Join(t.TempDir(), "target.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	commands := []types.GraphCommand{
		{RequestID: "restore-first", Cypher: `CREATE (:Item {id: 'first'})`, Events: []types.GraphStreamEvent{{Stream: "events", Kind: "created", Payload: "first"}}},
		{RequestID: "restore-second", Cypher: `CREATE (:Item {id: 'second'})`},
	}
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	if err := target.ApplyBatch(newCancelAfterGraphCommitContext(target.graph.db), []quepaxa.DecidedValue{{Slot: 1, Value: value}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted ApplyBatch error=%v, want cancellation", err)
	}
	if err := target.RestoreCheckpoint(ctx, files); err != nil {
		t.Fatalf("restore clean checkpoint over pending target: %v", err)
	}
	result, err := target.GraphQuery(ctx, `MATCH (n:Item) RETURN n.id`, nil)
	if err != nil || result.AppliedSlot != 0 || len(result.Rows) != 0 {
		t.Fatalf("restored graph slot=%d rows=%v err=%v, want clean slot 0", result.AppliedSlot, result.Rows, err)
	}
}

func TestGraphResultUsesAggregateByteBudget(t *testing.T) {
	value := strings.Repeat("x", 1<<20-2)
	result := latticedb.QueryResult{Columns: []string{"value"}}
	for range 17 {
		result.Rows = append(result.Rows, map[string]any{"value": value})
	}
	if _, err := collectLatticeRows(result); err == nil {
		t.Fatal("aggregate graph result byte limit was not enforced")
	}
}

func TestGraphQueryRejectionRequiresParseErrorWithoutInfrastructureCause(t *testing.T) {
	parse := &latticedb.QueryError{Stage: latticedb.QueryErrorStageParse}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{name: "parse", err: parse, want: true},
		{name: "execution", err: &latticedb.QueryError{Stage: latticedb.QueryErrorStageExecution}},
		{name: "unknown", err: errors.New("unknown upstream error")},
		{name: "joined io", err: errors.Join(parse, &latticedb.Error{Code: latticedb.ErrorIO, Message: "io"})},
		{name: "io query code", err: &latticedb.QueryError{Code: latticedb.ErrorIO, Stage: latticedb.QueryErrorStageParse}},
		{name: "cancellation", err: errors.Join(parse, context.Canceled)},
		{name: "resource limit", err: errors.Join(parse, latticedb.ErrResourceLimit)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isDeterministicGraphQueryError(tc.err); got != tc.want {
				t.Fatalf("isDeterministicGraphQueryError(%v)=%v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestUnknownGraphQueryErrorsDoNotPersistRejection(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "unknown", err: errors.New("unknown upstream error")},
		{name: "wrapped io", err: fmt.Errorf("query: %w", &latticedb.Error{Code: latticedb.ErrorIO, Message: "io"})},
		{name: "joined parse and io", err: errors.Join(&latticedb.QueryError{Stage: latticedb.QueryErrorStageParse}, &latticedb.Error{Code: latticedb.ErrorIO, Message: "io"})},
		{name: "joined parse and cancel", err: errors.Join(&latticedb.QueryError{Stage: latticedb.QueryErrorStageParse}, context.Canceled)},
		{name: "joined parse and resource limit", err: errors.Join(&latticedb.QueryError{Stage: latticedb.QueryErrorStageParse}, latticedb.ErrResourceLimit)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "graph.db")
			m, err := Open(path, 1)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			command := types.GraphCommand{RequestID: "request", Cypher: `CREATE (:Item {id: 'once'})`}
			value, err := types.EncodeGraphCommand(command)
			if err != nil {
				t.Fatal(err)
			}
			m.graph.queryError = func() error { return tc.err }
			if err := m.Apply(context.Background(), 1, value); err == nil {
				t.Fatal("Apply error=nil, want infrastructure/unknown abort")
			}
			if receipt, found, err := m.GraphMutationReceipt(context.Background(), command.RequestID); err != nil || found {
				t.Fatalf("receipt after abort=%+v found=%v err=%v, want absent", receipt, found, err)
			}
			if m.Tip() != 0 {
				t.Fatalf("tip after abort=%d, want 0", m.Tip())
			}
			m.graph.queryError = nil
			if err := m.Apply(context.Background(), 1, value); err != nil {
				t.Fatalf("Apply after abort: %v", err)
			}
			rows, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n.id`, nil)
			if err != nil || len(rows.Rows) != 1 {
				t.Fatalf("rows=%v err=%v, want one applied mutation", rows.Rows, err)
			}
		})
	}
}

func TestRejectedGraphCommandReceiptWriteFailureIsNotPersisted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "graph.db")
	m, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	command := types.GraphCommand{RequestID: "invalid", Cypher: `MATCH (`}
	value, err := types.EncodeGraphCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	m.graph.failureError = func() error {
		return fmt.Errorf("record rejection: %w", &latticedb.Error{Code: latticedb.ErrorIO, Message: "injected I/O failure"})
	}
	if err := m.Apply(context.Background(), 1, value); err == nil {
		t.Fatal("Apply error=nil, want rejection receipt write failure")
	}
	if receipt, found, err := m.GraphMutationReceipt(context.Background(), command.RequestID); err != nil || found {
		t.Fatalf("receipt after write failure=%+v found=%v err=%v, want absent", receipt, found, err)
	}
	if m.Tip() != 0 {
		t.Fatalf("tip after write failure=%d, want 0", m.Tip())
	}
	m.graph.failureError = nil
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatalf("Apply retry: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.Apply(context.Background(), 1, value); err != nil {
		t.Fatalf("exact replay after reopen: %v", err)
	}
	receipt, found, err := reopened.GraphMutationReceipt(context.Background(), command.RequestID)
	if err != nil || !found || receipt.Status != types.MutationRejected || reopened.Tip() != 1 {
		t.Fatalf("reopened receipt=%+v found=%v tip=%d err=%v, want durable rejection", receipt, found, reopened.Tip(), err)
	}
}

func TestGraphSnapshotGrowthBackpressureIsRetryable(t *testing.T) {
	for _, size := range []int{2 << 20, 17 << 20} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			snapshot, err := m.graph.db.BeginSnapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snapshot.Close()
			payload := bytes.Repeat([]byte{'x'}, size)
			write := func(tx *latticedb.Tx) error {
				return tx.PutAppMetadata([]byte("backpressure-test"), payload)
			}
			if err := m.graph.db.Update(write); !errors.Is(err, latticedb.ErrResourceLimit) {
				t.Fatalf("snapshot backpressure = %v, want resource limit", err)
			}
			if err := snapshot.Close(); err != nil {
				t.Fatal(err)
			}
			if err := m.graph.db.Update(write); err != nil {
				t.Fatalf("retry after snapshot release: %v", err)
			}
		})
	}
}

func TestBeginGraphSnapshotWaitsForWriterOrContext(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	writer, err := m.graph.db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	blocked, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	defer writer.Rollback()
	if snapshot, err := m.beginGraphSnapshot(blocked); snapshot != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("snapshot while writer is active = (%v, %v), want context cancellation", snapshot, err)
	}
	if err := writer.Rollback(); err != nil {
		t.Fatal(err)
	}
	snapshot, err := m.beginGraphSnapshot(context.Background())
	if err != nil {
		t.Fatalf("snapshot after writer release: %v", err)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestValidateGraphCommandRejectsPartialStandaloneCreate(t *testing.T) {
	for _, cypher := range []string{
		`CREATE (:Item {id: $id})`,
		`CREATE (:Item {text: ")-["})`,
		`CREATE (item:Item {id: $id}) RETURN item.id`,
		`MATCH (from:Item), (to:Item) CREATE (from)-[:LINK]->(to)`,
	} {
		if err := ValidateGraphCommandAdmission(types.GraphCommand{RequestID: "valid", Cypher: cypher}); err != nil {
			t.Fatalf("valid cypher %q: %v", cypher, err)
		}
	}
	for _, cypher := range []string{
		`CREATE (:Item)-[:LINK]->(:Item)`,
		`CREATE (:Item), (:Item)`,
		`CREATE (from:Item)-[edge:LINK]->(to:Item)`,
	} {
		if err := ValidateGraphCommandAdmission(types.GraphCommand{RequestID: "invalid", Cypher: cypher}); err == nil {
			t.Fatalf("unsafe cypher %q was accepted", cypher)
		}
	}
	legacy := types.GraphCommand{RequestID: "committed", Cypher: `CREATE (:Item)-[:LINK]->(:Item)`}
	if err := ValidateGraphCommand(legacy); err != nil {
		t.Fatalf("committed-log validation changed: %v", err)
	}
}

func TestGraphCommandDeterminismUsesPinnedEngineGrammar(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sqlite.db")
	m, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.ConfigureLocalGraphNodePropertyIndexes([]types.GraphNodePropertyIndex{{Label: "Probe", Property: "v"}}); err != nil {
		t.Fatal(err)
	}
	_, err = m.GraphQuery(ctx, `MATCH (n:NoSuchProbe) RETURN random ()`, nil)
	var queryErr *latticedb.QueryError
	if !errors.As(err, &queryErr) || queryErr.Stage != latticedb.QueryErrorStageParse {
		t.Fatalf("unknown function on zero rows error=%v, want engine parse rejection", err)
	}
	commands := []types.GraphCommand{
		{RequestID: "literal", Cypher: `CREATE (:Probe {v: 'random('})`, Events: []types.GraphStreamEvent{{Stream: "determinism", Kind: "accepted", Payload: "literal"}}},
		{RequestID: "parameter", Cypher: `CREATE (:Probe {v: $payload})`, Args: map[string]any{"payload": "uuid() current_timestamp LOAD FROM"}},
		{RequestID: "quoted-identifier", Cypher: "CREATE (:Probe {`random()`: 'quoted'})"},
		{RequestID: "parameter-order-a", Cypher: `CREATE (:Probe {v: $left, w: $right})`, Args: map[string]any{"left": 1, "right": 2}},
		{RequestID: "parameter-order-b", Cypher: `CREATE (:Probe {v: $left, w: $right})`, Args: map[string]any{"right": 2, "left": 1}},
		{RequestID: "random-space", Cypher: `CREATE (:Probe {v: random ()})`},
		{RequestID: "uuid-newline", Cypher: "CREATE (:Probe {v: uuid\n('x')})"},
		{RequestID: "nested-unknown", Cypher: `CREATE (:Probe {v: coalesce('safe', toString(uuid()))})`},
		{RequestID: "comment", Cypher: `CREATE (:Probe {v: 'comment'}) /* random() */`},
		{RequestID: "external", Cypher: `LOAD FROM '/tmp/input.csv'`},
		{RequestID: "multi-statement", Cypher: `CREATE (:Probe {v: 'first'}); CREATE (:Probe {v: 'second'})`},
	}
	first, err := types.GraphFingerprint(commands[3])
	if err != nil {
		t.Fatal(err)
	}
	second, err := types.GraphFingerprint(commands[4])
	if err != nil || first != second {
		t.Fatalf("parameter map iteration changed fingerprint: equal=%v err=%v", first == second, err)
	}

	var values [][]byte
	accepted := 0
	for i, command := range commands {
		value, err := types.EncodeGraphCommand(command)
		if err != nil {
			t.Fatal(err)
		}
		values = append(values, value)
		if err := m.Apply(ctx, uint64(i+1), value); err != nil {
			t.Fatalf("apply %q: %v", command.RequestID, err)
		}
		request, found, err := m.graph.request(command.RequestID)
		if err != nil || !found {
			t.Fatalf("receipt %q found=%v err=%v", command.RequestID, found, err)
		}
		want := types.MutationCommitted
		if i >= 5 {
			want = types.MutationRejected
		} else {
			accepted++
		}
		if request.Receipt.Status != want {
			t.Fatalf("receipt %q status=%v, want %v", command.RequestID, request.Receipt.Status, want)
		}
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m, err = Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.ConfigureLocalGraphNodePropertyIndexes([]types.GraphNodePropertyIndex{{Label: "Probe", Property: "v"}}); err != nil {
		t.Fatal(err)
	}
	for i, value := range values {
		if err := m.Apply(ctx, uint64(i+1), value); err != nil {
			t.Fatalf("exact replay slot %d: %v", i+1, err)
		}
	}
	result, err := m.GraphQuery(ctx, `MATCH (n:Probe) RETURN count(n)`, nil)
	if err != nil || result.AppliedSlot != uint64(len(commands)) || len(result.Rows) != 1 || result.Rows[0][0] != int64(accepted) {
		t.Fatalf("reopened graph slot=%d rows=%v err=%v, want %d accepted nodes", result.AppliedSlot, result.Rows, err, accepted)
	}
	indexed, err := m.GraphQuery(ctx, `MATCH (n:Probe {v: 'random('}) RETURN count(n)`, nil)
	if err != nil || len(indexed.Rows) != 1 || indexed.Rows[0][0] != int64(1) {
		t.Fatalf("reopened indexed literal lookup rows=%v err=%v", indexed.Rows, err)
	}
	records, slot, err := m.GraphReadStream(ctx, "determinism", 0, 10, 0)
	if err != nil || slot != uint64(len(commands)) || len(records) != 1 || records[0].Kind != "accepted" {
		t.Fatalf("reopened stream slot=%d records=%+v err=%v", slot, records, err)
	}
	files, _, cleanup, err := m.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	checkpoint, err := Open(filepath.Join(t.TempDir(), "checkpoint.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer checkpoint.Close()
	if err := checkpoint.ConfigureLocalGraphNodePropertyIndexes([]types.GraphNodePropertyIndex{{Label: "Probe", Property: "v"}}); err != nil {
		t.Fatal(err)
	}
	if err := checkpoint.RestoreCheckpoint(ctx, files); err != nil {
		t.Fatal(err)
	}
	result, err = checkpoint.GraphQuery(ctx, `MATCH (n:Probe) RETURN count(n)`, nil)
	if err != nil || result.AppliedSlot != uint64(len(commands)) || len(result.Rows) != 1 || result.Rows[0][0] != int64(accepted) {
		t.Fatalf("checkpoint graph slot=%d rows=%v err=%v", result.AppliedSlot, result.Rows, err)
	}
	indexed, err = checkpoint.GraphQuery(ctx, `MATCH (n:Probe {v: 'random('}) RETURN count(n)`, nil)
	if err != nil || len(indexed.Rows) != 1 || indexed.Rows[0][0] != int64(1) {
		t.Fatalf("checkpoint indexed literal lookup rows=%v err=%v", indexed.Rows, err)
	}
	for i, command := range commands {
		request, found, err := checkpoint.graph.request(command.RequestID)
		if err != nil || !found {
			t.Fatalf("checkpoint receipt %q found=%v err=%v", command.RequestID, found, err)
		}
		want := types.MutationCommitted
		if i >= 5 {
			want = types.MutationRejected
		}
		if request.Receipt.Status != want {
			t.Fatalf("checkpoint receipt %q status=%v, want %v", command.RequestID, request.Receipt.Status, want)
		}
	}
	checkpointRecords, _, err := checkpoint.GraphReadStream(ctx, "determinism", 0, 10, 0)
	if err != nil || len(checkpointRecords) != 1 {
		t.Fatalf("checkpoint stream=%+v err=%v", checkpointRecords, err)
	}
}

func TestGraphResultsAreStableAcrossMaterializerIndexAndParameterOrder(t *testing.T) {
	ctx := context.Background()
	first, err := Open(filepath.Join(t.TempDir(), "first.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := Open(filepath.Join(t.TempDir(), "second.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()

	indexes := []types.GraphNodePropertyIndex{
		{Label: "Probe", Property: "v"},
		{Label: "Probe", Property: "w"},
	}
	if err := first.ConfigureLocalGraphNodePropertyIndexes(indexes); err != nil {
		t.Fatal(err)
	}
	if err := second.ConfigureLocalGraphNodePropertyIndexes([]types.GraphNodePropertyIndex{indexes[1], indexes[0]}); err != nil {
		t.Fatal(err)
	}

	forwardArgs := make(map[string]any, 2)
	forwardArgs["left"] = "alpha"
	forwardArgs["right"] = int64(7)
	reverseArgs := make(map[string]any, 2)
	reverseArgs["right"] = int64(7)
	reverseArgs["left"] = "alpha"
	forward := types.GraphCommand{
		RequestID: "same-command",
		Cypher:    `CREATE (:Probe {v: $left, w: $right})`,
		Args:      forwardArgs,
		Events:    []types.GraphStreamEvent{{Stream: "graph-events", Kind: "created", Payload: "alpha-7"}},
	}
	reverse := forward
	reverse.Args = reverseArgs
	forwardValue, err := types.EncodeGraphCommand(forward)
	if err != nil {
		t.Fatal(err)
	}
	reverseValue, err := types.EncodeGraphCommand(reverse)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(forwardValue, reverseValue) {
		t.Fatalf("equivalent argument maps changed decision bytes: forward=%s reverse=%s", forwardValue, reverseValue)
	}
	forwardFingerprint, err := types.GraphFingerprint(forward)
	if err != nil {
		t.Fatal(err)
	}
	reverseFingerprint, err := types.GraphFingerprint(reverse)
	if err != nil || forwardFingerprint != reverseFingerprint {
		t.Fatalf("equivalent argument maps changed fingerprint: equal=%v err=%v", forwardFingerprint == reverseFingerprint, err)
	}
	if err := first.Apply(ctx, 1, forwardValue); err != nil {
		t.Fatalf("apply to first materializer: %v", err)
	}
	if err := second.Apply(ctx, 1, reverseValue); err != nil {
		t.Fatalf("apply to second materializer: %v", err)
	}

	for _, query := range []struct {
		cypher   string
		args     map[string]any
		wantRows [][]any
	}{
		{cypher: `MATCH (n:Probe) RETURN n.v, n.w ORDER BY n.v, n.w`, wantRows: [][]any{{"alpha", int64(7)}}},
		{cypher: `MATCH (n:Probe {v: $value}) RETURN n.w ORDER BY n.w`, args: map[string]any{"value": "alpha"}, wantRows: [][]any{{int64(7)}}},
		{cypher: `MATCH (n:Probe {w: $value}) RETURN n.v ORDER BY n.v`, args: map[string]any{"value": int64(7)}, wantRows: [][]any{{"alpha"}}},
	} {
		firstResult, err := first.GraphQuery(ctx, query.cypher, query.args)
		if err != nil {
			t.Fatalf("first materializer query %q: %v", query.cypher, err)
		}
		secondResult, err := second.GraphQuery(ctx, query.cypher, query.args)
		if err != nil {
			t.Fatalf("second materializer query %q: %v", query.cypher, err)
		}
		if !reflect.DeepEqual(firstResult, secondResult) {
			t.Fatalf("query %q differs across materializers: first=%+v second=%+v", query.cypher, firstResult, secondResult)
		}
		if !reflect.DeepEqual(firstResult.Rows, query.wantRows) {
			t.Fatalf("query %q rows=%v, want %v", query.cypher, firstResult.Rows, query.wantRows)
		}
	}

	firstReceipt, firstFound, err := first.GraphMutationReceipt(ctx, "same-command")
	if err != nil || !firstFound {
		t.Fatalf("first receipt=%+v found=%v err=%v", firstReceipt, firstFound, err)
	}
	secondReceipt, secondFound, err := second.GraphMutationReceipt(ctx, "same-command")
	if err != nil || !secondFound {
		t.Fatalf("second receipt=%+v found=%v err=%v", secondReceipt, secondFound, err)
	}
	if firstReceipt != secondReceipt {
		t.Fatalf("receipts differ: first=%+v second=%+v", firstReceipt, secondReceipt)
	}

	firstRecords, firstStreamTip, err := first.GraphReadStream(ctx, "graph-events", 0, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	secondRecords, secondStreamTip, err := second.GraphReadStream(ctx, "graph-events", 0, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if firstStreamTip != secondStreamTip || !reflect.DeepEqual(firstRecords, secondRecords) {
		t.Fatalf("streams differ: first tip=%d records=%+v second tip=%d records=%+v", firstStreamTip, firstRecords, secondStreamTip, secondRecords)
	}
}

func TestGraphQueryWorkLimitRecordsRejectedReceiptAndAdvancesReplay(t *testing.T) {
	if options := graphQueryOptions(); options.MaxWork != uint64(MaxGraphQueryWork) {
		t.Fatalf("graph query work limit=%d, want fixed limit %d", options.MaxWork, MaxGraphQueryWork)
	}
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sqlite.db")
	m, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	// Keep a single-node public read available under the production byte cap;
	// the full-label integrity scan below is intentionally much larger.
	if err := m.graph.db.CreateNodePropertyIndex("WorkItem", "id"); err != nil {
		t.Fatal(err)
	}
	seed, err := types.EncodeGraphCommand(types.GraphCommand{RequestID: "seed-work-items", Cypher: `UNWIND range(0, 9999) AS i CREATE (:WorkItem {id: i, value: 0})`})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1, seed); err != nil {
		t.Fatal(err)
	}
	expression := strings.TrimSuffix(strings.Repeat("1 + ", 1200), " + ")
	readQuery := `MATCH (n:WorkItem) WHERE n.value = ` + expression + ` RETURN n.id`
	if _, err := m.GraphQuery(ctx, readQuery, nil); !errors.Is(err, ErrGraphResourceLimit) {
		t.Fatalf("over-budget read error=%v, want Rhiza resource limit", err)
	}
	if _, err := m.GraphQuery(ctx, readQuery, nil); !errors.Is(err, latticedb.ErrResourceLimit) {
		t.Fatalf("over-budget read error=%v, want retained LatticeDB cause", err)
	}
	command := types.GraphCommand{
		RequestID: "over-budget",
		Cypher:    `MATCH (n:WorkItem) SET n.value = ` + expression,
		Events:    []types.GraphStreamEvent{{Stream: "work-limit", Kind: "must-not-publish", Payload: "none"}},
	}
	value, err := types.EncodeGraphCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	assertRejectedReceipt := func(label string, target *Materializer) {
		t.Helper()
		if target.Tip() != 2 {
			t.Fatalf("tip after %s=%d, want 2", label, target.Tip())
		}
		receipt, found, err := target.GraphMutationReceipt(ctx, command.RequestID)
		if err != nil || !found {
			t.Fatalf("receipt after %s found=%v err=%v", label, found, err)
		}
		if receipt.Status != types.MutationRejected || receipt.ErrorCode != types.MutationErrorCodeResourceLimit || receipt.Slot != 2 || receipt.Applied {
			t.Fatalf("receipt after %s=%+v, want rejected resource_limit at slot 2", label, receipt)
		}
		matches, err := target.GraphRequestMatches(ctx, command)
		if err != nil || !matches {
			t.Fatalf("request match after %s matches=%v err=%v", label, matches, err)
		}
	}
	for _, attempt := range []string{"first", "same-instance retry"} {
		if err := m.Apply(ctx, 2, value); err != nil {
			t.Fatalf("%s apply error=%v, want nil with durable rejection receipt", attempt, err)
		}
		assertRejectedReceipt(attempt, m)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m, err = Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Apply(ctx, 2, value); err != nil {
		t.Fatalf("replay after reopen error=%v, want idempotent nil", err)
	}
	assertRejectedReceipt("reopen replay", m)
	const unchangedQuery = `MATCH (n:WorkItem {value: 0}) RETURN count(n) AS total`
	if _, err := m.GraphQuery(ctx, unchangedQuery, nil); !errors.Is(err, ErrGraphResourceLimit) {
		t.Fatalf("production-budget verification query error=%v, want Rhiza resource limit", err)
	}
	if _, err := m.GraphQuery(ctx, unchangedQuery, nil); !errors.Is(err, latticedb.ErrResourceLimit) {
		t.Fatalf("production-budget verification query error=%v, want retained LatticeDB cause", err)
	}
	boundedResult, err := m.GraphQuery(ctx, `MATCH (n:WorkItem {id: 0}) RETURN n.value`, nil)
	if err != nil || boundedResult.AppliedSlot != 2 || len(boundedResult.Rows) != 1 || boundedResult.Rows[0][0] != int64(0) {
		t.Fatalf("bounded public query slot=%d rows=%v err=%v, want original value at slot 2", boundedResult.AppliedSlot, boundedResult.Rows, err)
	}
	// A full 10,000-node scan exceeds the public 16 MiB query byte budget
	// under LatticeDB's source-read accounting. Inspect rollback state in a
	// separate, bounded test-only read; do not change graphQueryOptions.
	inspectionCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	inspection, err := m.graph.db.QueryContext(inspectionCtx, unchangedQuery, nil, latticedb.QueryOptions{
		MaxRows: uint64(MaxReturningRows), MaxWork: uint64(MaxGraphQueryWork), MaxBytes: 64 << 20,
	})
	if err != nil {
		t.Fatalf("bounded rollback inspection: %v", err)
	}
	if m.Tip() != 2 || len(inspection.Rows) != 1 || inspection.Rows[0]["total"] != int64(10_000) {
		t.Fatalf("graph after failed mutation tip=%d rows=%v, want unchanged data at slot 2", m.Tip(), inspection.Rows)
	}
	if records, _, err := m.GraphReadStream(ctx, "work-limit", 0, 10, 0); err != nil || len(records) != 0 {
		t.Fatalf("stream after failed mutation records=%+v err=%v, want no publication", records, err)
	}
	// Prove subsequent valid mutations continue cleanly past the rejected slot.
	nextCmd := types.GraphCommand{RequestID: "after-budget-limit", Cypher: `CREATE (:WorkItem {id: 10000, value: 1})`}
	nextValue, err := types.EncodeGraphCommand(nextCmd)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 3, nextValue); err != nil {
		t.Fatalf("apply after rejected slot: %v", err)
	}
	if m.Tip() != 3 {
		t.Fatalf("tip after follow-up=%d, want 3", m.Tip())
	}
	followUp, err := m.GraphQuery(ctx, `MATCH (n:WorkItem {id: 10000}) RETURN n.value`, nil)
	if err != nil || followUp.AppliedSlot != 3 || len(followUp.Rows) != 1 || followUp.Rows[0][0] != int64(1) {
		t.Fatalf("follow-up query slot=%d rows=%v err=%v", followUp.AppliedSlot, followUp.Rows, err)
	}
}

func TestGraphQueryAtChecksExactSlotBeforeQuery(t *testing.T) {
	ctx := context.Background()
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	value, err := types.EncodeGraphCommand(types.GraphCommand{RequestID: "pinned-seed", Cypher: `CREATE (:Pinned {id: '1'})`})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1, value); err != nil {
		t.Fatal(err)
	}

	exact := uint64(1)
	result, err := m.GraphQueryAt(ctx, `MATCH (n:Pinned) RETURN n.id`, nil, &exact)
	if err != nil || result.AppliedSlot != exact || !reflect.DeepEqual(result.Rows, [][]any{{"1"}}) {
		t.Fatalf("exact GraphQueryAt result=%+v error=%v", result, err)
	}

	stale := uint64(0)
	result, err = m.GraphQueryAt(ctx, `THIS IS NOT VALID CYPHER`, nil, &stale)
	if !errors.Is(err, ErrReadVersionMismatch) || result.AppliedSlot != exact {
		t.Fatalf("stale GraphQueryAt result=%+v error=%v", result, err)
	}
}

func TestGraphQueryEscapedResultLimitsAreResourceLimits(t *testing.T) {
	ctx := context.Background()
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	cell := strings.Repeat("\x01", MaxCellBytes)
	if _, err := m.GraphQuery(ctx, `RETURN $value AS value`, map[string]any{"value": cell}); !errors.Is(err, ErrGraphResourceLimit) {
		t.Fatalf("escaped cell error=%v, want ErrGraphResourceLimit", err)
	} else if errors.Is(err, latticedb.ErrResourceLimit) {
		t.Fatalf("escaped cell error=%v must not synthesize a LatticeDB cause", err)
	}

	aggregate := strings.Repeat("\x01", 100_000)
	if _, err := m.GraphQuery(ctx, `UNWIND range(0, 35) AS i RETURN $value AS value`, map[string]any{"value": aggregate}); !errors.Is(err, ErrGraphResourceLimit) {
		t.Fatalf("escaped aggregate error=%v, want ErrGraphResourceLimit", err)
	} else if errors.Is(err, latticedb.ErrResourceLimit) {
		t.Fatalf("escaped aggregate error=%v must not synthesize a LatticeDB cause", err)
	}
}

func TestGraphAheadRecoveryRequiresMatchingDecision(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sqlite.db")
	command := types.GraphCommand{RequestID: "ahead", Cypher: `CREATE (:Item {id: 'one'})`}
	value, err := types.EncodeGraphCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	commands, graph, err := types.DecodeGraphBatch(value)
	if err != nil || !graph {
		t.Fatalf("decode graph=%v err=%v", graph, err)
	}
	m, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.applyGraph(ctx, 1, value, commands, true, 0); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m, err = Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	other, err := types.EncodeGraphCommand(types.GraphCommand{RequestID: "other", Cypher: `CREATE (:Item {id: 'other'})`})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1, other); err == nil {
		t.Fatal("graph-ahead state accepted a different decision")
	}
	if err := m.Apply(ctx, 1, value); err != nil {
		t.Fatal(err)
	}
	journal, err := m.graph.getMetadata(graphJournalKey)
	if err != nil || len(journal) != 40 {
		t.Fatalf("pending recovery journal=%x err=%v", journal, err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m, err = Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	journal, err = m.graph.getMetadata(graphJournalKey)
	if err != nil || len(journal) != 0 {
		t.Fatalf("recovered journal=%x err=%v", journal, err)
	}
}

func TestGraphJournalTracksOnlyGraphSlotsAndPrunesCommittedPrefix(t *testing.T) {
	ctx := context.Background()
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	graphValue, err := types.EncodeGraphCommand(types.GraphCommand{RequestID: "batch-graph", Cypher: `CREATE (:Batch {id: '2'})`})
	if err != nil {
		t.Fatal(err)
	}
	decisions := []quepaxa.DecidedValue{{Slot: 1, Value: policySQL(t, "CREATE TABLE batch_1 (id INTEGER)")}, {Slot: 2, Value: graphValue}}
	if err := m.ApplyBatch(ctx, decisions); err != nil {
		t.Fatal(err)
	}
	journal, err := m.graph.getMetadata(graphJournalKey)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := decodeGraphJournal(journal)
	if err != nil || len(entries) != 1 || entries[0].Slot != 2 {
		t.Fatalf("sparse batch journal=%+v err=%v", entries, err)
	}
	if err := m.Apply(ctx, 3, policySQL(t, "CREATE TABLE next (id INTEGER)")); err != nil {
		t.Fatal(err)
	}
	graphValue, err = types.EncodeGraphCommand(types.GraphCommand{RequestID: "next-graph", Cypher: `CREATE (:Batch {id: '4'})`})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 4, graphValue); err != nil {
		t.Fatal(err)
	}
	journal, err = m.graph.getMetadata(graphJournalKey)
	if err != nil {
		t.Fatal(err)
	}
	entries, err = decodeGraphJournal(journal)
	if err != nil || len(entries) != 1 || entries[0].Slot != 4 {
		t.Fatalf("pruned journal=%+v err=%v", entries, err)
	}
}

func TestGraphSparseAheadRecoveryAcceptsOnlyMatchingGraphDecisions(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sqlite.db")
	m, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1, policySQL(t, "CREATE TABLE durable (id INTEGER)")); err != nil {
		t.Fatal(err)
	}
	encodedTip, err := m.graph.getMetadata(graphTipKey)
	if err != nil {
		t.Fatal(err)
	}
	durableTip, err := decodeGraphTip(encodedTip)
	if err != nil || durableTip != 0 {
		t.Fatalf("durable graph tip=%d err=%v, want 0", durableTip, err)
	}
	if err := m.applyGraph(ctx, 2, policySQL(t, "CREATE TABLE pending (id INTEGER)"), nil, false, 1); err != nil {
		t.Fatal(err)
	}
	graphValue, err := types.EncodeGraphCommand(types.GraphCommand{RequestID: "sparse-ahead", Cypher: `CREATE (:Sparse {id: '3'})`})
	if err != nil {
		t.Fatal(err)
	}
	commands, graph, err := types.DecodeGraphBatch(graphValue)
	if err != nil || !graph {
		t.Fatalf("decode graph=%v err=%v", graph, err)
	}
	if err := m.applyGraph(ctx, 3, graphValue, commands, true, 1); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m, err = Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Apply(ctx, 2, policySQL(t, "CREATE TABLE pending (id INTEGER)")); err != nil {
		t.Fatal(err)
	}
	other, err := types.EncodeGraphCommand(types.GraphCommand{RequestID: "conflict", Cypher: `CREATE (:Sparse {id: 'other'})`})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 3, other); err == nil {
		t.Fatal("sparse graph-ahead state accepted a different graph decision")
	}
	if err := m.Apply(ctx, 3, graphValue); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkGraphApply(b *testing.B) {
	m, err := Open(filepath.Join(b.TempDir(), "sqlite.db"), 1)
	if err != nil {
		b.Fatal(err)
	}
	defer m.Close()
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		command := types.GraphCommand{RequestID: fmt.Sprintf("request-%d", i), Cypher: `CREATE (:Bench {id: $id})`, Args: map[string]any{"id": float64(i)}}
		value, err := types.EncodeGraphCommand(command)
		if err != nil {
			b.Fatal(err)
		}
		if err := m.Apply(ctx, uint64(i+1), value); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGraphSnapshotFreezeByDatabaseSize(b *testing.B) {
	for _, sizeMiB := range []int{1, 16, 64} {
		b.Run(fmt.Sprintf("%dMiB", sizeMiB), func(b *testing.B) {
			m, err := Open(filepath.Join(b.TempDir(), "sqlite.db"), 1)
			if err != nil {
				b.Fatal(err)
			}
			defer m.Close()
			chunkMiB := min(sizeMiB, 8)
			payload := bytes.Repeat([]byte{'x'}, chunkMiB<<20)
			if err := m.graph.db.Update(func(tx *latticedb.Tx) error {
				for offset := 0; offset < sizeMiB; offset += chunkMiB {
					if err := tx.PutAppMetadata(fmt.Appendf(nil, "benchmark/base/%d", offset), payload); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
			payload = nil
			initial, err := m.beginGraphSnapshot(context.Background())
			if err != nil {
				b.Fatal(err)
			}
			// Measure an immutable backup: the live WAL may rotate during directory walks.
			backupPath := filepath.Join(b.TempDir(), "initial.ltdb")
			if err := initial.Backup(backupPath); err != nil {
				_ = initial.Close()
				b.Fatal(err)
			}
			if err := initial.Close(); err != nil {
				b.Fatal(err)
			}
			info, err := os.Stat(backupPath)
			if err != nil {
				b.Fatal(err)
			}
			databaseBytes := info.Size()
			if databaseBytes < int64(sizeMiB)<<20 {
				b.Fatalf("database size %d bytes is smaller than requested %d MiB", databaseBytes, sizeMiB)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				if err := m.graph.db.Update(func(tx *latticedb.Tx) error {
					return tx.PutAppMetadata([]byte("benchmark/dirty"), fmt.Appendf(nil, "%d", i))
				}); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				snapshot, err := m.beginGraphSnapshot(context.Background())
				if err != nil {
					b.Fatal(err)
				}
				if err := snapshot.Close(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(databaseBytes)/(1<<20), "db-MiB")
		})
	}
}

func TestGraphAndKVMaterializer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sqlite.db")
	m, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	applyGraph := func(slot uint64, command types.GraphCommand) {
		t.Helper()
		value, err := types.EncodeGraphCommand(command)
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, slot, value); err != nil {
			t.Fatal(err)
		}
	}
	person := types.GraphCommand{
		RequestID: "person-1", Cypher: `CREATE (p:Person {id: $id, name: $name}) RETURN p.name`, Args: map[string]any{"id": "1", "name": "Ada"},
		Events: []types.GraphStreamEvent{{Stream: "people", Kind: "person.created", Payload: map[string]any{"id": "1"}}},
	}
	applyGraph(1, person)
	applyGraph(2, person)
	applyGraph(3, types.GraphCommand{RequestID: "offset-1", StreamOffset: &types.GraphStreamOffsetMutation{Stream: "people", Consumer: "projector", Sequence: 1}})
	value, err := types.EncodeKVCommand(types.KVCommand{RequestID: "kv-1", Operation: "put", Key: "mode", Value: []byte("graph")})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 4, value); err != nil {
		t.Fatalf("apply KV: %v", err)
	}
	result, err := m.GraphQuery(ctx, `MATCH (p:Person {id: $id}) RETURN p.name`, map[string]any{"id": "1"})
	if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != "Ada" {
		t.Fatalf("query result=%+v err=%v", result, err)
	}
	got, found, err := m.KVGet(ctx, "mode", time.Now())
	if err != nil || !found || string(got) != "graph" {
		t.Fatalf("KV got=%q found=%v err=%v", got, found, err)
	}
	snapshot, _, cleanup, err := m.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	applyGraph(5, types.GraphCommand{
		RequestID: "person-2", Cypher: `CREATE (p:Person {id: '2', name: 'Grace'})`,
		Events: []types.GraphStreamEvent{{Stream: "people", Kind: "person.created", Payload: map[string]any{"id": "2"}}},
	})
	if err := m.RestoreCheckpoint(ctx, snapshot); err != nil {
		t.Fatal(err)
	}
	result, err = m.GraphQuery(ctx, `MATCH (p:Person) RETURN p.name ORDER BY p.name`, nil)
	if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != "Ada" || result.AppliedSlot != 4 || m.Tip() != 4 {
		t.Fatalf("restored graph result=%+v tip=%d err=%v", result, m.Tip(), err)
	}
	got, found, err = m.KVGet(ctx, "mode", time.Now())
	if err != nil || !found || string(got) != "graph" {
		t.Fatalf("restored KV got=%q found=%v err=%v", got, found, err)
	}
	records, streamSlot, err := m.GraphReadStream(ctx, "people", 0, 100, 0)
	if err != nil || len(records) != 1 || records[0].Kind != "person.created" || streamSlot != 4 {
		t.Fatalf("restored stream records=%#v err=%v", records, err)
	}
	offset, found, _, err := m.GraphStreamOffset(ctx, "people", "projector")
	if err != nil || !found || offset != 1 {
		t.Fatalf("restored stream offset=%d found=%v err=%v", offset, found, err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m, err = Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if m.Tip() != 4 {
		t.Fatalf("tip=%d, want 4", m.Tip())
	}
}

func TestLocalGraphIndexIsReconciledAfterRestore(t *testing.T) {
	ctx := context.Background()
	source, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	value, err := types.EncodeGraphCommand(types.GraphCommand{RequestID: "source", Cypher: "CREATE (:Concept {key: 'a'})"})
	if err != nil {
		t.Fatal(err)
	}
	if err := source.Apply(ctx, 1, value); err != nil {
		t.Fatal(err)
	}
	files, _, cleanup, err := source.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()

	target, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	if err := target.ConfigureLocalGraphNodePropertyIndexes([]types.GraphNodePropertyIndex{{Label: "Concept", Property: "key"}}); err != nil {
		t.Fatal(err)
	}
	if err := target.RestoreCheckpoint(ctx, files); err != nil {
		t.Fatal(err)
	}
	result, err := target.GraphReachable(ctx, types.GraphReachableRequest{
		StartLabel: "Concept", StartProperty: "key", StartValue: "a", EdgeType: "REL", ResultProperty: "key",
		MaxDepth: 1, MaxResults: 1, MaxScannedEdges: 1, MaxBytes: 128,
	})
	if err != nil || !result.StartFound || result.AppliedSlot != 1 {
		t.Fatalf("restored reachability=%#v error=%v", result, err)
	}
}

func TestGraphRestoreFailureReopensOriginalMaterializer(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	m, err := Open(filepath.Join(dir, "materialized.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	first, err := types.EncodeGraphCommand(types.GraphCommand{RequestID: "first", Cypher: "CREATE (:RestoreLive {value: 'ready'})"})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1, first); err != nil {
		t.Fatal(err)
	}
	files, _, cleanup, err := m.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	var sqlitePath string
	for _, file := range files {
		if file.Role == CheckpointSQLite {
			sqlitePath = file.Path
		}
	}
	if err := m.restoreParts(ctx, snapshotParts{sqlitePath: sqlitePath, graphDir: filepath.Join(dir, "missing-graph")}); err == nil {
		t.Fatal("restore with a missing graph snapshot succeeded")
	}
	if err := m.Health(ctx); err != nil {
		t.Fatalf("materializer remained closed after failed restore: %v", err)
	}
	second, err := types.EncodeGraphCommand(types.GraphCommand{RequestID: "second", Cypher: "CREATE (:RestoreLive {value: 'again'})"})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 2, second); err != nil {
		t.Fatalf("apply after failed restore: %v", err)
	}
	result, err := m.GraphQuery(ctx, "MATCH (n:RestoreLive) RETURN count(n)", nil)
	if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(2) {
		t.Fatalf("query after failed restore result=%+v err=%v", result, err)
	}
}

func TestGraphCheckpointProgressesDuringWrites(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	ctx := context.Background()
	stopWrites := make(chan struct{})
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		for slot := uint64(1); ; slot++ {
			select {
			case <-stopWrites:
				done <- nil
				return
			default:
			}
			value, encodeErr := types.EncodeKVCommand(types.KVCommand{RequestID: fmt.Sprintf("write-%d", slot), Operation: "put", Key: "active", Value: []byte("1")})
			if encodeErr != nil {
				done <- encodeErr
				return
			}
			if applyErr := m.Apply(ctx, slot, value); applyErr != nil {
				done <- applyErr
				return
			}
			if slot == 1 {
				close(started)
			}
		}
	}()
	<-started
	deadline, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	files, index, cleanup, err := m.CheckpointFilesAt(deadline)
	close(stopWrites)
	writeErr := <-done
	if err != nil {
		t.Fatal(err)
	}
	cleanup()
	if index == 0 || len(files) != 2 {
		t.Fatalf("checkpoint index=%d files=%d", index, len(files))
	}
	if writeErr != nil {
		t.Fatal(writeErr)
	}
	if final := m.Tip(); final <= index {
		t.Fatalf("writes did not progress during checkpoint: snapshot=%d final=%d", index, final)
	}
}

func TestGraphStreamWaitDoesNotBlockGraphApply(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result := make(chan []types.GraphStreamRecord, 1)
	errs := make(chan error, 1)
	go func() {
		records, _, err := m.GraphReadStream(ctx, "events", 0, 100, time.Second)
		if err != nil {
			errs <- err
			return
		}
		result <- records
	}()
	value, err := types.EncodeGraphCommand(types.GraphCommand{
		RequestID: "create", Cypher: `CREATE (:Item {id: '1'})`,
		Events: []types.GraphStreamEvent{{Stream: "events", Kind: "item.created", Payload: "1"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1, value); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errs:
		t.Fatal(err)
	case records := <-result:
		if len(records) != 1 || records[0].Kind != "item.created" {
			t.Fatalf("records=%#v", records)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestFailedGraphCommandRecordsResultAndAdvancesTip(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	ctx := context.Background()
	commands := []types.GraphCommand{
		{RequestID: "first", Cypher: `CREATE (:Item {id: '1'})`},
		{RequestID: "invalid", Cypher: `MATCH (`},
		{RequestID: "after", Cypher: `CREATE (:Item {id: '2'})`},
	}
	for i, command := range commands {
		value, err := types.EncodeGraphCommand(command)
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, uint64(i+1), value); err != nil {
			t.Fatal(err)
		}
	}
	receipt, found, err := m.GraphMutationReceipt(ctx, "invalid")
	if err != nil || !found || receipt.Status != types.MutationRejected || m.Tip() != 3 {
		t.Fatalf("receipt=%+v found=%v tip=%d err=%v", receipt, found, m.Tip(), err)
	}
	rows, err := m.GraphQuery(ctx, `MATCH (n:Item) RETURN n.id ORDER BY n.id`, nil)
	if err != nil || len(rows.Rows) != 2 {
		t.Fatalf("rows=%+v err=%v", rows, err)
	}
}

func TestGraphBatchAppliesEveryCommandAtOneSlot(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	commands := []types.GraphCommand{
		{RequestID: "first", Cypher: `CREATE (:Item {id: '1'})`},
		{RequestID: "second", Cypher: `CREATE (:Item {id: '2'})`},
	}
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatal(err)
	}
	rows, err := m.GraphQuery(context.Background(), `MATCH (n:Item) RETURN n.id ORDER BY n.id`, nil)
	if err != nil || len(rows.Rows) != 2 || m.Tip() != 1 {
		t.Fatalf("rows=%+v tip=%d err=%v", rows, m.Tip(), err)
	}
	for _, command := range commands {
		if _, found, err := m.GraphMutationReceipt(context.Background(), command.RequestID); err != nil || !found {
			t.Fatalf("request %q: found=%v err=%v", command.RequestID, found, err)
		}
	}
}

func TestGraphBatchKeepsFirstFingerprintForDuplicateRequestID(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	commands := []types.GraphCommand{
		{RequestID: "shared", Cypher: `CREATE (:Item {id: $id})`, Args: map[string]any{"id": float64(1)}},
		{RequestID: "shared", Cypher: `CREATE (:Item {id: $id})`, Args: map[string]any{"id": float64(2)}},
	}
	value, err := types.EncodeGraphBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(context.Background(), 1, value); err != nil {
		t.Fatal(err)
	}
	for i, command := range commands {
		matches, err := m.GraphRequestMatches(context.Background(), command)
		if err != nil {
			t.Fatal(err)
		}
		if matches != (i == 0) {
			t.Fatalf("command %d matches=%v", i, matches)
		}
	}
}

func TestGraphSlotsKeepFirstFingerprintForDuplicateRequestID(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	commands := []types.GraphCommand{
		{RequestID: "shared", Cypher: `CREATE (:Item {id: $id})`, Args: map[string]any{"id": float64(1)}},
		{RequestID: "shared", Cypher: `CREATE (:Item {id: $id})`, Args: map[string]any{"id": float64(2)}},
	}
	for i, command := range commands {
		value, err := types.EncodeGraphCommand(command)
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(context.Background(), uint64(i+1), value); err != nil {
			t.Fatal(err)
		}
	}
	for i, command := range commands {
		matches, err := m.GraphRequestMatches(context.Background(), command)
		if err != nil {
			t.Fatal(err)
		}
		if matches != (i == 0) {
			t.Fatalf("command %d matches=%v", i, matches)
		}
	}
}

func TestGraphRequestStatusCombinesReceiptAndMatch(t *testing.T) {
	ctx := context.Background()
	m, err := Open(t.TempDir()+"/sqlite.db", 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	first := types.GraphCommand{RequestID: "status", Cypher: `CREATE (:Item {id: '1'})`}
	if receipt, found, matches, err := m.GraphRequestStatus(ctx, first); err != nil || found || !matches || receipt != (types.MutationReceipt{}) {
		t.Fatalf("missing status receipt=%+v found=%v matches=%v err=%v", receipt, found, matches, err)
	}
	value, err := types.EncodeGraphCommand(first)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1, value); err != nil {
		t.Fatal(err)
	}
	receipt, found, matches, err := m.GraphRequestStatus(ctx, first)
	if err != nil || !found || !matches || receipt.Slot != 1 {
		t.Fatalf("exact status receipt=%+v found=%v matches=%v err=%v", receipt, found, matches, err)
	}
	conflict := first
	conflict.Cypher = `CREATE (:Item {id: '2'})`
	if got, found, matches, err := m.GraphRequestStatus(ctx, conflict); err != nil || !found || matches || got != receipt {
		t.Fatalf("conflict status receipt=%+v found=%v matches=%v err=%v", got, found, matches, err)
	}
	var nonce [types.ReadBarrierNonceSize]byte
	for slot := uint64(2); slot <= receipt.RetryThroughSlot+1; slot++ {
		nonce[0] = byte(slot)
		if err := m.Apply(ctx, slot, types.EncodeReadBarrier(nonce)); err != nil {
			t.Fatal(err)
		}
	}
	if got, found, matches, err := m.GraphRequestStatus(ctx, first); err != nil || found || !matches || got != (types.MutationReceipt{}) {
		t.Fatalf("expired status receipt=%+v found=%v matches=%v err=%v", got, found, matches, err)
	}
}

func TestGraphIdempotencyReceiptExpiresAtWindowBoundary(t *testing.T) {
	ctx := context.Background()
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	value, err := types.EncodeGraphCommand(types.GraphCommand{RequestID: "old", Cypher: `CREATE (:Item {id: '1'})`})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1, value); err != nil {
		t.Fatal(err)
	}
	var nonce [types.ReadBarrierNonceSize]byte
	for slot := uint64(2); slot <= 1025; slot++ {
		nonce[0] = byte(slot)
		if err := m.Apply(ctx, slot, types.EncodeReadBarrier(nonce)); err != nil {
			t.Fatal(err)
		}
	}
	if _, found, err := m.GraphMutationReceipt(ctx, "old"); err != nil || found {
		t.Fatalf("expired receipt found=%v err=%v", found, err)
	}
	reused, err := types.EncodeGraphCommand(types.GraphCommand{RequestID: "old", Cypher: `CREATE (:Item {id: 'reused'})`})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 1026, reused); err != nil {
		t.Fatalf("reuse expired request ID: %v", err)
	}
}

func TestGraphQueryWaitsForSQLiteApply(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	m.mu.Lock()
	m.graph.tip = 1
	done := make(chan error, 1)
	go func() {
		_, err := m.GraphQuery(context.Background(), `MATCH (n) RETURN n LIMIT 1`, nil)
		done <- err
	}()
	select {
	case err := <-done:
		m.mu.Unlock()
		t.Fatalf("query escaped apply lock: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	m.tip = 1
	m.mu.Unlock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestGraphMethodsAfterCloseReturnError(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "closed.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := m.GraphQuery(ctx, "MATCH (n) RETURN n", nil); err == nil {
		t.Fatal("GraphQuery succeeded after close")
	}
	if _, _, err := m.GraphMutationReceipt(ctx, "closed"); err == nil {
		t.Fatal("GraphMutationReceipt succeeded after close")
	}
	command := types.GraphCommand{RequestID: "closed", Cypher: "CREATE (:Closed)"}
	if _, err := m.GraphRequestMatches(ctx, command); err == nil {
		t.Fatal("GraphRequestMatches succeeded after close")
	}
	if _, err := m.graphRequestExists("closed"); err == nil {
		t.Fatal("graphRequestExists succeeded after close")
	}
}

func TestManagedGraphReachableStart(t *testing.T) {
	ctx := t.Context()
	m := graphOriginalMaterializer(t, filepath.Join(t.TempDir(), "sqlite.db"))
	const large = int64(9007199254740993)
	create := func(slot uint64, value any) {
		t.Helper()
		cmd := types.GraphCommand{RequestID: fmt.Sprint(slot), Cypher: "CREATE (:Item {key:$v})", Args: map[string]any{"v": value}}
		if err := m.Apply(ctx, slot, graphOriginalValue(t, cmd)); err != nil {
			t.Fatal(err)
		}
	}
	create(1, large)
	request := types.GraphReachableRequest{StartLabel: "Item", StartProperty: "key", StartValue: large, EdgeType: "REL", ResultProperty: "key", MaxDepth: 2, MaxResults: 2, MaxScannedEdges: 10, MaxBytes: 1024}
	result, err := m.GraphReachable(ctx, request)
	if err != nil || !result.StartFound || result.AppliedSlot != 1 {
		t.Fatalf("exact integer: %+v %v", result, err)
	}
	overflow := request
	overflow.StartValue = json.Number("9223372036854775808")
	if _, err := m.GraphReachable(ctx, overflow); err == nil {
		t.Fatal("rounded overflowing integer selector")
	}
	for _, v := range []any{"9007199254740993", "x'}) RETURN id(n) //", true} {
		missing := request
		missing.StartValue = v
		if got, err := m.GraphReachable(ctx, missing); err != nil || got.StartFound {
			t.Fatalf("unexpected match %v: %+v %v", v, got, err)
		}
	}
	for _, name := range []string{"Bad) RETURN id(n) //", "a.b", "x\n", strings.Repeat("a", 256)} {
		if _, err := managedGraphStarts(ctx, nil, name, "key", large, graphQueryOptions()); err == nil {
			t.Fatal("unsafe label")
		}
		if _, err := managedGraphStarts(ctx, nil, "Item", name, large, graphQueryOptions()); err == nil {
			t.Fatal("unsafe property")
		}
	}
	stop, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = m.GraphReachable(stop, request); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: %v", err)
	}
	tx, err := m.graph.db.BeginRead()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	options := graphQueryOptions()
	options.MaxWork = 1
	if _, err := managedGraphStarts(ctx, tx, "Item", "key", large, options); !errors.Is(err, ErrGraphResourceLimit) {
		t.Fatalf("work bound: %v", err)
	}
	create(2, large)
	if ids, err := managedGraphStarts(ctx, tx, "Item", "key", large, graphQueryOptions()); err != nil || len(ids) != 1 {
		t.Fatalf("pinned snapshot: %v %v", ids, err)
	}
	if _, err := m.GraphReachable(ctx, request); err == nil || !strings.Contains(err.Error(), "more than one node") {
		t.Fatalf("duplicate: %v", err)
	}
}

func TestGraphReachableDirectionValidationPrecedesGraphAccess(t *testing.T) {
	request := types.GraphReachableRequest{
		StartLabel: "Item", StartProperty: "id", StartValue: "start", EdgeType: "REL", ResultProperty: "id",
		MaxDepth: 1, MaxResults: 1, MaxScannedEdges: 1, MaxBytes: 128,
	}
	for _, direction := range []string{"", types.GraphReachableDirectionOutgoing, types.GraphReachableDirectionIncoming} {
		request.Direction = direction
		if err := ValidateGraphReachableRequest(request); err != nil {
			t.Fatalf("direction %q: %v", direction, err)
		}
	}

	m, err := Open(filepath.Join(t.TempDir(), "invalid-direction.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	request.Direction = "INCOMING"
	if _, err := m.GraphReachable(context.Background(), request); err == nil || !strings.Contains(err.Error(), "invalid graph reachability direction") {
		t.Fatalf("invalid direction error=%v, want validation before graph access", err)
	}
}

func TestDeterministicGraphQueryBudgetClassification(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{name: "work budget", err: fmt.Errorf("%w: query work exceeds %d", latticedb.ErrResourceLimit, MaxGraphQueryWork), want: true},
		{name: "row budget", err: fmt.Errorf("%w: query rows exceed %d", latticedb.ErrResourceLimit, MaxReturningRows), want: true},
		{name: "temporary bytes budget", err: fmt.Errorf("%w: query temporary bytes exceed %d", latticedb.ErrResourceLimit, MaxResultBytes), want: true},
		{name: "result bytes budget", err: fmt.Errorf("%w: query result bytes exceed %d", latticedb.ErrResourceLimit, MaxResultBytes), want: true},
		{name: "source byte admission", err: fmt.Errorf("%w: source byte admission", latticedb.ErrResourceLimit), want: true},
		{name: "bare resource limit", err: latticedb.ErrResourceLimit, want: false},
		{name: "snapshot generation backpressure", err: fmt.Errorf("%w: retained generation bytes would exceed 123", latticedb.ErrResourceLimit), want: false},
		{name: "derived index budget", err: fmt.Errorf("%w: derived-index budget exceeded", latticedb.ErrResourceLimit), want: false},
		{name: "wal checkpoint in progress", err: fmt.Errorf("%w: WAL checkpoint is in progress", latticedb.ErrResourceLimit), want: false},
		{name: "non-matching threshold", err: fmt.Errorf("%w: query work exceeds 50", latticedb.ErrResourceLimit), want: false},
		{name: "joined with io", err: errors.Join(fmt.Errorf("%w: query work exceeds %d", latticedb.ErrResourceLimit, MaxGraphQueryWork), &latticedb.Error{Code: latticedb.ErrorIO, Message: "io"}), want: false},
		{name: "joined with cancellation", err: errors.Join(fmt.Errorf("%w: query work exceeds %d", latticedb.ErrResourceLimit, MaxGraphQueryWork), context.Canceled), want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isDeterministicGraphQueryBudgetError(tc.err); got != tc.want {
				t.Fatalf("isDeterministicGraphQueryBudgetError(%v)=%v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestGraphRequestEncodingResourceLimitRoundTrip(t *testing.T) {
	req := graphRequest{
		Fingerprint: sha256.Sum256([]byte("fp")),
		Receipt: types.MutationReceipt{
			Slot:      42,
			Status:    types.MutationRejected,
			ErrorCode: types.MutationErrorCodeResourceLimit,
		},
	}
	encoded := encodeGraphRequest(req)
	decoded, found, err := decodeGraphRequest(encoded)
	if err != nil || !found {
		t.Fatalf("decodeGraphRequest found=%v err=%v", found, err)
	}
	if decoded.Fingerprint != req.Fingerprint || decoded.Receipt.Slot != req.Receipt.Slot ||
		decoded.Receipt.Status != types.MutationRejected || decoded.Receipt.ErrorCode != types.MutationErrorCodeResourceLimit || decoded.Receipt.Applied {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", decoded, req)
	}

	command := types.GraphCommand{RequestID: "limit-original", Cypher: "CREATE (:Item)"}
	execution, err := types.EncodeManagedGraphExecution(command)
	if err != nil {
		t.Fatal(err)
	}
	fp, err := types.ManagedGraphIntentFingerprint(command)
	if err != nil {
		t.Fatal(err)
	}
	canonicalOriginal, err := types.EncodeManagedGraphOriginal(command)
	if err != nil {
		t.Fatal(err)
	}
	origReq := graphRequest{
		Fingerprint: fp,
		Receipt:     req.Receipt,
		Original: &RequestOriginal{
			Kind:              types.MutationGraph,
			RequestID:         command.RequestID,
			Slot:              req.Receipt.Slot,
			BatchIndex:        0,
			Fingerprint:       fp,
			DecisionHash:      sha256.Sum256(execution),
			CanonicalOriginal: canonicalOriginal,
			ExecutionItem:     execution,
			Receipt:           req.Receipt,
		},
	}
	rawOrig, err := encodeGraphOriginalRequest(command.RequestID, origReq)
	if err != nil {
		t.Fatal(err)
	}
	decodedOrig, found, err := decodeGraphRequest(rawOrig)
	if err != nil || !found || decodedOrig.Original == nil {
		t.Fatalf("decodeGraphOriginalRequest found=%v orig=%v err=%v", found, decodedOrig.Original, err)
	}
	if decodedOrig.Receipt.Status != types.MutationRejected || decodedOrig.Receipt.ErrorCode != types.MutationErrorCodeResourceLimit || decodedOrig.Original.Receipt.ErrorCode != types.MutationErrorCodeResourceLimit {
		t.Fatalf("original round-trip receipt=%+v", decodedOrig.Receipt)
	}
}
