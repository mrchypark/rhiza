package materializer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	latticedb "github.com/mrchypark/latticedb-go"
	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/safeapply"
	"github.com/mrchypark/rhiza/internal/types"
)

func graphArgs(args map[string]any) (map[string]any, error) {
	result := make(map[string]any, len(args))
	for key, value := range args {
		converted, err := graphArg(value)
		if err != nil {
			return nil, err
		}
		result[key] = converted
	}
	return result, nil
}

var graphTipKey = []byte("rhiza/applied_slot")
var graphJournalKey = []byte("rhiza/recovery_journal")
var graphFormatKey = []byte("rhiza/storage_policy")
var graphPendingKey = []byte("rhiza/pending_apply")

var graphStoragePolicy = []byte("slot-publication-v2-policy-7")
var graphOriginalStoragePolicy = []byte("slot-publication-v3-policy-10")
var errGraphOrderedRetry = errors.New("ordered graph group safely rolled back")
var errGraphNotOpen = errors.New("LatticeDB is not open")

var (
	ErrGraphResourceLimit  = errors.New("graph resource limit exceeded")
	ErrReadVersionMismatch = errors.New("read version mismatch")
	ErrGraphApplyPending   = errors.New("graph slot publication is incomplete")
	ErrGraphCommitUnknown  = errors.New("graph commit outcome is unknown; reopen before use")
)

var managedGraphIndexKey = []byte("rhiza/managed_graph_indexes/v1")

func managedGraphIndexDigest(indexes []types.GraphNodePropertyIndex) ([]byte, error) {
	if len(indexes) == 0 {
		return nil, nil
	}
	encoded, err := json.Marshal(indexes)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(encoded)
	return digest[:], nil
}

// Execution budgets can affect mutation receipts. Pin the ordered policy
// before the first DDL so a partial build can only resume under the same
// declaration. This local marker is not a substitute for profile authority.
func (m *Materializer) bindManagedGraphIndexes(indexes []types.GraphNodePropertyIndex, allowGenesis bool) error {
	g := m.graph
	if g == nil || g.db == nil {
		return errGraphNotOpen
	}
	stored, found, err := g.getMetadataValue(managedGraphIndexKey)
	if err != nil {
		return err
	}
	digest, err := managedGraphIndexDigest(indexes)
	if err != nil {
		return err
	}
	if found == (len(digest) != 0) && bytes.Equal(stored, digest) {
		return nil
	}
	if found || !allowGenesis || m.tip != 0 || g.tip != 0 || g.durableTip != 0 || g.pending != nil || g.commitUnknown {
		return fmt.Errorf("managed Graph index policy mismatch")
	}
	return g.db.Update(func(tx *latticedb.Tx) error {
		return tx.PutAppMetadata(managedGraphIndexKey, digest)
	})
}

func ensureGraphNodePropertyIndexes(graph *graphState, indexes []types.GraphNodePropertyIndex) error {
	if graph == nil || graph.db == nil {
		return fmt.Errorf("LatticeDB is not open")
	}
	for _, index := range indexes {
		if index.RangeProperty != "" {
			if err := graph.db.CreateNodeCompositePropertyIndex(index.Label, index.Property, index.RangeProperty); err != nil && !errors.Is(err, latticedb.ErrAlreadyExists) {
				return fmt.Errorf("create local graph composite index %s.(%s,%s): %w", index.Label, index.Property, index.RangeProperty, err)
			}
			continue
		}
		if err := graph.db.CreateNodePropertyIndex(index.Label, index.Property); err != nil && !errors.Is(err, latticedb.ErrAlreadyExists) {
			return fmt.Errorf("create local graph index %s.%s: %w", index.Label, index.Property, err)
		}
	}
	return nil
}

type graphState struct {
	db               *latticedb.DB
	mu               sync.RWMutex
	tip              uint64
	durableTip       uint64
	pending          *graphJournalEntry
	commitUnknown    bool
	afterCommitError func() error
	// Unexported fault-injection seams.
	afterCloseError   func() error
	queryError        func() error
	failureError      func() error
	idempotencyWindow uint64
	streamWake        chan struct{}
	readPins          sync.WaitGroup
	originals         bool
	history           GraphHistory
}

type graphSnapshot struct {
	snapshot *latticedb.Snapshot
}

func (m *Materializer) beginGraphSnapshot(ctx context.Context) (*graphSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	m.graph.mu.Lock()
	defer m.graph.mu.Unlock()
	for {
		if localtesthooks.Enabled {
			localtesthooks.Hit("materializer:graph:before-snapshot-attempt")
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		snapshot, err := m.graph.db.BeginSnapshot()
		if !errors.Is(err, latticedb.ErrWriteTxActive) {
			if err != nil {
				return nil, err
			}
			return &graphSnapshot{snapshot: snapshot}, nil
		}
		timer := time.NewTimer(time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (snapshot *graphSnapshot) Backup(path string) error { return snapshot.snapshot.Backup(path) }
func (snapshot *graphSnapshot) Close() error             { return snapshot.snapshot.Close() }
func (m *Materializer) graphTip() uint64                 { return m.graph.tip }

type graphRequest struct {
	Fingerprint [32]byte
	Receipt     types.MutationReceipt
	Original    *RequestOriginal
}

type graphJournalEntry struct {
	Slot uint64
	Hash [32]byte
}

func openGraphForPolicy(path string, sqliteTip, idempotencyWindow uint64, originals bool) (*graphState, error) {
	if err := os.MkdirAll(path, 0o700); err != nil {
		return nil, err
	}
	dbPath := filepath.Join(path, "graph.ltdb")
	existing := false
	if info, err := os.Stat(dbPath); err == nil {
		existing = info.Size() > 0
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	db, err := latticedb.Open(dbPath, latticedb.OpenOptions{
		Create:     true,
		Durability: latticedb.DurabilityStandard,
	})
	if err != nil {
		return nil, fmt.Errorf("open native graph database: %w", err)
	}
	g := &graphState{db: db, idempotencyWindow: idempotencyWindow, streamWake: make(chan struct{}), originals: originals}
	format := graphStoragePolicy
	if originals {
		format = graphOriginalStoragePolicy
	}
	encodedFormat, err := g.getMetadata(graphFormatKey)
	if err != nil {
		g.close()
		return nil, fmt.Errorf("read graph storage policy: %w", err)
	}
	if encodedFormat == nil {
		if existing || sqliteTip != 0 {
			g.close()
			return nil, fmt.Errorf("existing graph state has no storage policy; rebuild from the decision log")
		}
		if err := db.Update(func(tx *latticedb.Tx) error {
			if err := tx.PutAppMetadata(graphFormatKey, format); err != nil {
				return err
			}
			if err := tx.PutAppMetadata(graphTipKey, encodeGraphTip(0)); err != nil {
				return err
			}
			if err := tx.PutAppMetadata(graphJournalKey, nil); err != nil {
				return err
			}
			if originals {
				if err := tx.PutAppMetadata(graphHistoryKey, encodeGraphHistory(GraphHistory{})); err != nil {
					return err
				}
				if err := tx.PutAppMetadata(graphOriginalBytesKey, encodeGraphTip(0)); err != nil {
					return err
				}
			}
			return tx.DeleteAppMetadata(graphPendingKey)
		}); err != nil {
			g.close()
			return nil, fmt.Errorf("initialize graph metadata: %w", err)
		}
	} else if !bytes.Equal(encodedFormat, format) {
		g.close()
		return nil, fmt.Errorf("unsupported graph storage policy %q", encodedFormat)
	}
	encodedTip, err := g.getMetadata(graphTipKey)
	if err != nil {
		g.close()
		return nil, fmt.Errorf("read graph applied slot: %w", err)
	}
	if encodedTip == nil {
		g.close()
		return nil, fmt.Errorf("graph storage policy has no applied slot; rebuild from the decision log")
	} else {
		g.durableTip, err = decodeGraphTip(encodedTip)
		if err != nil {
			g.close()
			return nil, err
		}
	}
	encodedJournal, err := g.getMetadata(graphJournalKey)
	if err != nil {
		g.close()
		return nil, fmt.Errorf("read graph journal: %w", err)
	}
	journal, err := decodeGraphJournal(encodedJournal)
	if err != nil {
		g.close()
		return nil, err
	}
	encodedPending, hasPending, err := g.getMetadataValue(graphPendingKey)
	if err != nil {
		g.close()
		return nil, fmt.Errorf("read pending graph marker: %w", err)
	}
	if hasPending && len(encodedPending) == 0 {
		g.close()
		return nil, fmt.Errorf("invalid pending graph apply marker")
	}
	pending, err := decodeGraphPending(encodedPending)
	if err != nil {
		g.close()
		return nil, err
	}
	for _, entry := range journal {
		if entry.Slot > g.durableTip {
			g.close()
			return nil, fmt.Errorf("graph recovery journal exceeds durable graph slot %d", g.durableTip)
		}
	}
	if pending != nil && (pending.Slot <= sqliteTip || pending.Slot <= g.durableTip) {
		g.close()
		return nil, fmt.Errorf("pending graph slot %d is not ahead of SQLite and completed graph tips", pending.Slot)
	}
	journal = pendingGraphJournal(journal, sqliteTip)
	if g.durableTip > sqliteTip && (len(journal) == 0 || journal[len(journal)-1].Slot != g.durableTip) {
		g.close()
		return nil, fmt.Errorf("graph recovery journal does not cover durable graph slot %d", g.durableTip)
	}
	g.pending = pending
	g.tip = max(g.durableTip, sqliteTip)
	if originals {
		encoded, err := g.getMetadata(graphHistoryKey)
		if err != nil {
			g.close()
			return nil, fmt.Errorf("read graph history: %w", err)
		}
		g.history, err = decodeGraphHistory(encoded)
		if err != nil || g.history.LastGraphSlot != g.durableTip {
			g.close()
			return nil, fmt.Errorf("invalid native graph history")
		}
	}
	if originals {
		if err := g.validateOriginalAccounting(); err != nil {
			g.close()
			return nil, fmt.Errorf("validate graph original accounting: %w", err)
		}
	}
	if err := db.Update(func(tx *latticedb.Tx) error {
		return tx.PutAppMetadata(graphJournalKey, encodeGraphJournal(journal))
	}); err != nil {
		g.close()
		return nil, fmt.Errorf("persist graph recovery journal: %w", err)
	}
	return g, nil
}

// ValidateLocalGraphStorage inspects the actual graph storage marker using a
// read-only open. It never creates the database or repairs pending graph
// publication metadata before Local WAL authority has been checked.
func ValidateLocalGraphStorage(path string, allowAbsent bool) error {
	return validateLocalGraphStorage(path, allowAbsent, false)
}

func validateLocalGraphStorage(path string, allowAbsent, disableLock bool) error {
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		if allowAbsent {
			return nil
		}
		return fmt.Errorf("Local graph storage is missing")
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("Local graph storage path is a symlink")
	}
	db, err := latticedb.Open(path, latticedb.OpenOptions{ReadOnly: true, DisableLock: disableLock})
	if err != nil {
		return fmt.Errorf("open Local graph storage read-only: %w", err)
	}
	defer db.Close()
	return db.View(func(tx *latticedb.Tx) error {
		format, found, err := tx.GetAppMetadata(graphFormatKey)
		if err != nil {
			return err
		}
		if !found || (!bytes.Equal(format, graphStoragePolicy) && !bytes.Equal(format, graphOriginalStoragePolicy)) {
			return fmt.Errorf("Local graph storage policy is missing or unsupported")
		}
		tip, found, err := tx.GetAppMetadata(graphTipKey)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("Local graph applied-slot marker is missing")
		}
		if _, err := decodeGraphTip(tip); err != nil {
			return err
		}
		journal, journalFound, err := tx.GetAppMetadata(graphJournalKey)
		if err != nil {
			return err
		}
		pending, pendingFound, err := tx.GetAppMetadata(graphPendingKey)
		if err != nil {
			return err
		}
		if journalFound {
			if _, err := decodeGraphJournal(journal); err != nil {
				return err
			}
		}
		if pendingFound {
			if _, err := decodeGraphPending(pending); err != nil {
				return err
			}
		}
		return nil
	})
}

func (g *graphState) getMetadata(key []byte) ([]byte, error) {
	value, _, err := g.getMetadataValue(key)
	return value, err
}

func (g *graphState) getMetadataValue(key []byte) ([]byte, bool, error) {
	var value []byte
	var found bool
	err := g.db.View(func(tx *latticedb.Tx) error {
		var err error
		value, found, err = tx.GetAppMetadata(key)
		return err
	})
	return value, found, err
}

func encodeGraphJournal(entries []graphJournalEntry) []byte {
	data := make([]byte, len(entries)*40)
	for i, entry := range entries {
		offset := i * 40
		binary.BigEndian.PutUint64(data[offset:offset+8], entry.Slot)
		copy(data[offset+8:offset+40], entry.Hash[:])
	}
	return data
}

func decodeGraphJournal(data []byte) ([]graphJournalEntry, error) {
	if len(data)%40 != 0 {
		return nil, fmt.Errorf("invalid graph recovery journal")
	}
	entries := make([]graphJournalEntry, len(data)/40)
	for i := range entries {
		offset := i * 40
		entries[i].Slot = binary.BigEndian.Uint64(data[offset : offset+8])
		copy(entries[i].Hash[:], data[offset+8:offset+40])
		if entries[i].Slot == 0 || i > 0 && entries[i-1].Slot >= entries[i].Slot {
			return nil, fmt.Errorf("invalid graph recovery journal")
		}
	}
	return entries, nil
}

func encodeGraphPending(entry graphJournalEntry) []byte {
	return encodeGraphJournal([]graphJournalEntry{entry})
}

func decodeGraphPending(data []byte) (*graphJournalEntry, error) {
	if len(data) == 0 {
		return nil, nil
	}
	if len(data) != 40 {
		return nil, fmt.Errorf("invalid pending graph apply marker")
	}
	entries, err := decodeGraphJournal(data)
	if err != nil || len(entries) != 1 {
		return nil, fmt.Errorf("invalid pending graph apply marker")
	}
	return &entries[0], nil
}

func pendingGraphJournal(entries []graphJournalEntry, through uint64) []graphJournalEntry {
	for len(entries) > 0 && entries[0].Slot <= through {
		entries = entries[1:]
	}
	return entries
}

func encodeGraphTip(tip uint64) []byte {
	data := make([]byte, 8)
	binary.BigEndian.PutUint64(data, tip)
	return data
}

func decodeGraphTip(data []byte) (uint64, error) {
	if len(data) != 8 {
		return 0, fmt.Errorf("invalid graph applied slot")
	}
	return binary.BigEndian.Uint64(data), nil
}

func graphRequestKey(id string) []byte { return []byte("rhiza/idem/by-id/" + id) }

func graphSlotKey(slot uint64) []byte {
	key := make([]byte, len("rhiza/idem/by-slot/")+8)
	copy(key, "rhiza/idem/by-slot/")
	binary.BigEndian.PutUint64(key[len("rhiza/idem/by-slot/"):], slot)
	return key
}

func (g *graphState) close() error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.readPins.Wait()
	if g.db != nil {
		close(g.streamWake)
		err := g.db.Close()
		g.db = nil
		if g.afterCloseError != nil {
			err = errors.Join(err, g.afterCloseError())
		}
		if err != nil {
			return fmt.Errorf("close native graph database: %w", err)
		}
	}
	return nil
}

// update is the graph transaction boundary. afterCommitError is an unexported
// test seam used to model a lost commit acknowledgement after a real commit.
func (g *graphState) update(fn func(*latticedb.Tx) error) error {
	if err := g.db.Update(fn); err != nil {
		return err
	}
	if g.afterCommitError != nil {
		return g.afterCommitError()
	}
	return nil
}

func (m *Materializer) applyGraph(ctx context.Context, slot uint64, value []byte, commands []types.GraphCommand, graph bool, confirmedThrough uint64) error {
	g := m.graph
	if g == nil || g.db == nil {
		return fmt.Errorf("LatticeDB is not open")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.commitUnknown {
		return ErrGraphCommitUnknown
	}
	valueHash := sha256.Sum256(value)
	if g.pending != nil && (slot > g.pending.Slot || slot == g.pending.Slot && (!graph || g.pending.Hash != valueHash)) {
		return fmt.Errorf("%w: expected slot %d with matching decision hash", ErrGraphApplyPending, g.pending.Slot)
	}
	if g.pending != nil && slot < g.pending.Slot && graph && slot > g.tip {
		return fmt.Errorf("%w: graph slot %d has no completed recovery evidence before pending slot %d", ErrGraphApplyPending, slot, g.pending.Slot)
	}
	if slot <= g.tip {
		encoded, err := g.getMetadata(graphJournalKey)
		if err != nil {
			return err
		}
		journal, err := decodeGraphJournal(encoded)
		if err != nil {
			return err
		}
		for _, entry := range journal {
			if entry.Slot == slot {
				if entry.Hash != valueHash {
					return fmt.Errorf("graph applied slot %d hash conflict", slot)
				}
				return nil
			}
		}
		if graph {
			return fmt.Errorf("graph applied slot %d is missing from recovery journal", slot)
		}
		known, err := g.knownNonGraphValue(value)
		if err != nil {
			return err
		}
		if !known {
			return fmt.Errorf("unrecognized replicated command")
		}
		return nil
	}
	if slot != g.tip+1 {
		return fmt.Errorf("graph apply slot gap: have %d, got %d", g.tip, slot)
	}
	if !graph {
		known, err := g.knownNonGraphValue(value)
		if err != nil {
			return err
		}
		if !known {
			return fmt.Errorf("unrecognized replicated command")
		}
		g.tip = slot
		return nil
	}

	// Read transactions and checkpoint snapshots can prevent mmap growth
	// after the write callback succeeds. Holding m.mu excludes new pins;
	// existing readers release theirs without taking m.mu or g.mu.
	if localtesthooks.Enabled {
		localtesthooks.Hit("materializer:graph:before-snapshot-wait")
	}
	g.readPins.Wait()
	// The ordered transaction invokes Context methods under the LatticeDB lock.
	// Use only standard roots or contexts made by our internal safe factory;
	// arbitrary caller contexts must retain the sequential path.
	if (ctx == context.Background() || ctx == context.TODO() || safeapply.IsTrusted(ctx)) && !g.originals && g.pending == nil && len(commands) > 1 {
		eligible := true
		for _, command := range commands {
			if len(command.Events) != 0 || command.StreamOffset != nil || command.StreamTrim != nil {
				eligible = false
				break
			}
		}
		if eligible {
			err := g.applyOrderedCommands(ctx, slot, valueHash, commands, confirmedThrough)
			if err == nil {
				return nil
			}
			if !errors.Is(err, errGraphOrderedRetry) || errors.Is(err, ErrGraphCommitUnknown) {
				return err
			}
			// A rejected group's rollback is confirmed; replay committed prefixes by receipt.
		}
	}

	for i, command := range commands {
		advance := i == len(commands)-1
		fingerprint, err := prepareGraphCommand(command)
		if g.originals {
			fingerprint, err = types.ManagedGraphIntentFingerprint(command)
			if err == nil {
				err = ValidateGraphCommand(command)
			}
		}
		if err != nil {
			err = &graphRejectedCommandError{err: err}
		}
		if err == nil {
			err = g.applyCommand(ctx, slot, valueHash, command, fingerprint, advance, confirmedThrough, uint32(i))
		}
		if err != nil {
			var rejected *graphRejectedCommandError
			if !errors.As(err, &rejected) {
				return err
			}
			if recordErr := g.recordFailure(ctx, slot, valueHash, command, fingerprint, advance, confirmedThrough, rejected.errorCode, uint32(i)); recordErr != nil {
				return recordErr
			}
		}
		if advance {
			g.pending = nil
		} else {
			g.pending = &graphJournalEntry{Slot: slot, Hash: valueHash}
		}
		g.signalPublicationChange()
	}
	g.tip, g.durableTip = slot, slot
	if g.originals {
		encoded, err := g.getMetadata(graphHistoryKey)
		if err != nil {
			return err
		}
		g.history, err = decodeGraphHistory(encoded)
		if err != nil {
			return err
		}
	}
	g.signalPublicationChange()
	return nil
}

func (g *graphState) applyOrderedCommands(ctx context.Context, slot uint64, hash [32]byte, commands []types.GraphCommand, confirmedThrough uint64) error {
	for offset := 0; offset < len(commands); offset += 32 {
		end := min(offset+32, len(commands))
		callbacks := make([]func(*latticedb.Tx) error, 0, end-offset)
		for i := offset; i < end; i++ {
			command := commands[i]
			advance := i == len(commands)-1
			fingerprint, validationErr := prepareGraphCommand(command)
			if validationErr != nil {
				validationErr = &graphRejectedCommandError{err: validationErr}
			}
			args, argsErr := graphArgs(command.Args)
			if argsErr != nil && validationErr == nil {
				validationErr = &graphRejectedCommandError{err: argsErr}
			}
			callbacks = append(callbacks, func(tx *latticedb.Tx) error {
				if localtesthooks.Enabled {
					localtesthooks.Hit("materializer:graph:ordered-callback")
				}
				if validationErr != nil {
					return validationErr
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := pruneGraphRequestsForApply(tx, slot, g.durableTip, g.idempotencyWindow); err != nil {
					return err
				}
				existing, found, err := requestInTx(tx, command.RequestID)
				if err != nil {
					return err
				}
				if found {
					if existing.Fingerprint != fingerprint {
						return &graphRejectedCommandError{err: fmt.Errorf("request_id was already used for a different graph command")}
					}
				} else {
					if g.queryError != nil {
						err = g.queryError()
					}
					if err == nil {
						_, err = tx.QueryContext(ctx, command.Cypher, args, graphQueryOptions())
					}
					if isDeterministicGraphQueryError(err) {
						return &graphRejectedCommandError{err: err, errorCode: types.MutationErrorCodeExecutionFailed}
					}
					if isDeterministicGraphQueryBudgetError(err) {
						return &graphRejectedCommandError{err: err, errorCode: types.MutationErrorCodeResourceLimit}
					}
					if err != nil {
						return err
					}
					receipt := types.MutationReceipt{Slot: slot, Status: types.MutationCommitted, Applied: true, RetryThroughSlot: slot + g.idempotencyWindow - 1}
					request, err := g.originalRequest(command, fingerprint, receipt, hash, []uint32{uint32(i)})
					if err != nil {
						return err
					}
					if err := putRequest(tx, command.RequestID, request); err != nil {
						return err
					}
				}
				if advance {
					return g.advanceMetadata(tx, slot, hash, confirmedThrough)
				}
				return setPendingGraphApply(tx, slot, hash)
			})
		}
		if localtesthooks.Enabled {
			localtesthooks.Hit("materializer:graph:ordered-group")
		}
		results, err := g.db.OrderedUpdateStopOnRejectionContext(ctx, callbacks)
		if err == nil && g.afterCommitError != nil {
			err = g.afterCommitError()
			if err != nil {
				g.poisonCommitOutcome()
				return fmt.Errorf("%w: %w", ErrGraphCommitUnknown, err)
			}
		}
		if errors.Is(err, latticedb.ErrCommitOutcomeUnknown) || errors.Is(err, latticedb.ErrRecoveryRequired) {
			g.poisonCommitOutcome()
			return fmt.Errorf("%w: %w", ErrGraphCommitUnknown, err)
		}
		if errors.Is(err, latticedb.ErrOrderedUpdateRejected) {
			var causes []error
			for _, result := range results {
				if errors.Is(result.Err, latticedb.ErrCommitOutcomeUnknown) || errors.Is(result.Err, latticedb.ErrRecoveryRequired) {
					g.poisonCommitOutcome()
					return fmt.Errorf("%w: %w", ErrGraphCommitUnknown, result.Err)
				}
				if result.Err != nil {
					causes = append(causes, result.Err)
				}
			}
			for _, result := range results {
				var rejected *graphRejectedCommandError
				if errors.As(result.Err, &rejected) || (errors.Is(result.Err, latticedb.ErrResourceLimit) && !isNonBudgetInfrastructureGraphError(result.Err)) {
					return fmt.Errorf("%w: %v", errGraphOrderedRetry, err)
				}
			}
			if len(causes) != 0 {
				return fmt.Errorf("ordered group rejected without safe retry classification: %w", errors.Join(causes...))
			}
			return fmt.Errorf("ordered group rejected without safe retry classification: %v", err)
		}
		if err != nil {
			return err
		}
		if end == len(commands) {
			g.pending = nil
			g.tip, g.durableTip = slot, slot
		} else {
			g.pending = &graphJournalEntry{Slot: slot, Hash: hash}
		}
		g.signalPublicationChange()
	}
	return nil
}

func prepareGraphCommand(command types.GraphCommand) ([32]byte, error) {
	if err := ValidateGraphCommand(command); err != nil {
		return [32]byte{}, err
	}
	return types.GraphFingerprint(command)
}

type graphRejectedCommandError struct {
	err       error
	errorCode string
}

func (e *graphRejectedCommandError) Error() string { return e.err.Error() }
func (e *graphRejectedCommandError) Unwrap() error { return e.err }

func isDeterministicGraphQueryError(err error) bool {
	if isInfrastructureGraphError(err) {
		return false
	}
	var queryErr *latticedb.QueryError
	if !errors.As(err, &queryErr) {
		return false
	}
	return queryErr.Stage == latticedb.QueryErrorStageParse
}

func isInfrastructureGraphError(err error) bool {
	return errors.Is(err, latticedb.ErrResourceLimit) || isNonBudgetInfrastructureGraphError(err)
}

func isNonBudgetInfrastructureGraphError(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, latticedb.ErrWriteTxActive) ||
		errors.Is(err, latticedb.ErrRecoveryRequired) || errors.Is(err, ErrGraphCommitUnknown) {
		return true
	}
	var dbErr *latticedb.Error
	if errors.As(err, &dbErr) && isNonBudgetGraphErrorCode(dbErr.Code, dbErr) {
		return true
	}
	var queryErr *latticedb.QueryError
	return errors.As(err, &queryErr) && isNonBudgetGraphErrorCode(queryErr.Code, queryErr)
}

func isNonBudgetGraphErrorCode(code latticedb.ErrorCode, err error) bool {
	switch code {
	case latticedb.ErrorIO, latticedb.ErrorCorruption, latticedb.ErrorChecksum,
		latticedb.ErrorVersionMismatch, latticedb.ErrorOutOfMemory,
		latticedb.ErrorDatabaseLocked, latticedb.ErrorValueTooLarge:
		return true
	case latticedb.ErrorFull:
		return !errors.Is(err, latticedb.ErrResourceLimit)
	default:
		return false
	}
}

var deterministicGraphBudgetMessages = []string{
	fmt.Sprintf("query work exceeds %d", MaxGraphQueryWork),
	fmt.Sprintf("query rows exceed %d", MaxReturningRows),
	fmt.Sprintf("query temporary bytes exceed %d", MaxResultBytes),
	fmt.Sprintf("query result bytes exceed %d", MaxResultBytes),
	"source byte admission",
}

func isDeterministicGraphQueryBudgetError(err error) bool {
	if !errors.Is(err, latticedb.ErrResourceLimit) || isNonBudgetInfrastructureGraphError(err) {
		return false
	}
	msg := err.Error()
	for _, want := range deterministicGraphBudgetMessages {
		if strings.Contains(msg, want) {
			return true
		}
	}
	return false
}

func (g *graphState) applyCommand(ctx context.Context, slot uint64, valueHash [32]byte, command types.GraphCommand, fingerprint [32]byte, advance bool, confirmedThrough uint64, ordinal ...uint32) error {
	originalCommand := command
	if g.originals {
		projected, err := types.ManagedGraphExecutionProjection(command)
		if err != nil {
			return err
		}
		command = projected
	}
	args, err := graphArgs(command.Args)
	if err != nil {
		return &graphRejectedCommandError{err: err}
	}
	callbackSucceeded := false
	updateErr := g.update(func(tx *latticedb.Tx) error {
		callbackErr := func() error {
			if err := pruneGraphRequestsForApply(tx, slot, g.durableTip, g.idempotencyWindow); err != nil {
				return err
			}
			existing, found, err := requestInTx(tx, command.RequestID)
			if err != nil {
				return err
			}
			if found {
				if existing.Fingerprint != fingerprint {
					return &graphRejectedCommandError{err: fmt.Errorf("request_id was already used for a different graph command")}
				}
				if advance {
					return g.advanceMetadata(tx, slot, valueHash, confirmedThrough)
				}
				return setPendingGraphApply(tx, slot, valueHash)
			}
			switch {
			case command.StreamOffset != nil:
				err = tx.SetStreamOffset(command.StreamOffset.Stream, command.StreamOffset.Consumer, command.StreamOffset.Sequence)
			case command.StreamTrim != nil:
				err = tx.TrimStream(command.StreamTrim.Stream, command.StreamTrim.ThroughSequence)
			default:
				if g.queryError != nil {
					err = g.queryError()
				}
				if err == nil {
					_, err = tx.QueryContext(ctx, command.Cypher, args, graphQueryOptions())
				}
				if isDeterministicGraphQueryError(err) {
					err = &graphRejectedCommandError{err: err, errorCode: types.MutationErrorCodeExecutionFailed}
				} else if isDeterministicGraphQueryBudgetError(err) {
					err = &graphRejectedCommandError{err: err, errorCode: types.MutationErrorCodeResourceLimit}
				}
			}
			if err != nil {
				return err
			}
			for _, event := range command.Events {
				payload, err := graphArg(event.Payload)
				if err != nil {
					return err
				}
				if err := tx.PublishStream(event.Stream, event.Kind, payload); err != nil {
					return err
				}
			}
			receipt := types.MutationReceipt{Slot: slot, Status: types.MutationCommitted, Applied: true, RetryThroughSlot: slot + g.idempotencyWindow - 1}
			request, err := g.originalRequest(originalCommand, fingerprint, receipt, valueHash, ordinal)
			if err != nil {
				return err
			}
			if err := putRequest(tx, command.RequestID, request); err != nil {
				return err
			}
			if advance {
				return g.advanceMetadata(tx, slot, valueHash, confirmedThrough)
			}
			return setPendingGraphApply(tx, slot, valueHash)
		}()
		callbackSucceeded = callbackErr == nil
		return callbackErr
	})
	if updateErr == nil {
		return nil
	}
	if callbackSucceeded {
		g.poisonCommitOutcome()
		return fmt.Errorf("%w: %w", ErrGraphCommitUnknown, updateErr)
	}
	return updateErr
}

func (g *graphState) recordFailure(ctx context.Context, slot uint64, valueHash [32]byte, command types.GraphCommand, fingerprint [32]byte, advance bool, confirmedThrough uint64, errorCode string, ordinal ...uint32) error {
	if errorCode == "" {
		errorCode = types.MutationErrorCodeExecutionFailed
	}
	if fingerprint == ([32]byte{}) {
		var err error
		fingerprint, err = types.GraphFingerprint(command)
		if g.originals {
			fingerprint, err = types.ManagedGraphIntentFingerprint(command)
		}
		if err != nil {
			return err
		}
	}
	callbackSucceeded := false
	updateErr := g.update(func(tx *latticedb.Tx) error {
		callbackErr := func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if g.failureError != nil {
				if err := g.failureError(); err != nil {
					return err
				}
			}
			if err := pruneGraphRequestsForApply(tx, slot, g.durableTip, g.idempotencyWindow); err != nil {
				return err
			}
			_, found, err := requestInTx(tx, command.RequestID)
			if err != nil {
				return err
			}
			if !found && command.RequestID != "" {
				receipt := types.MutationReceipt{Slot: slot, Status: types.MutationRejected, ErrorCode: errorCode, RetryThroughSlot: slot + g.idempotencyWindow - 1}
				request, err := g.originalRequest(command, fingerprint, receipt, valueHash, ordinal)
				if err != nil {
					return err
				}
				if err := putRequest(tx, command.RequestID, request); err != nil {
					return err
				}
			}
			if advance {
				return g.advanceMetadata(tx, slot, valueHash, confirmedThrough)
			}
			return setPendingGraphApply(tx, slot, valueHash)
		}()
		callbackSucceeded = callbackErr == nil
		return callbackErr
	})
	if updateErr == nil {
		return nil
	}
	if callbackSucceeded {
		g.poisonCommitOutcome()
		return fmt.Errorf("%w: %w", ErrGraphCommitUnknown, updateErr)
	}
	return updateErr
}

func setPendingGraphApply(tx *latticedb.Tx, slot uint64, hash [32]byte) error {
	data, _, err := tx.GetAppMetadata(graphPendingKey)
	if err != nil {
		return err
	}
	pending, err := decodeGraphPending(data)
	if err != nil {
		return err
	}
	want := graphJournalEntry{Slot: slot, Hash: hash}
	if pending != nil {
		if *pending != want {
			return fmt.Errorf("pending graph apply marker conflicts with slot %d", slot)
		}
		// The same slot marker already covers this command, including
		// when replay resumes after a committed ordered chunk.
		return nil
	}
	if localtesthooks.Enabled {
		localtesthooks.Hit("materializer:graph:pending-put")
	}
	return tx.PutAppMetadata(graphPendingKey, encodeGraphPending(want))
}

func (g *graphState) signalPublicationChange() {
	close(g.streamWake)
	g.streamWake = make(chan struct{})
	if localtesthooks.Enabled {
		localtesthooks.Hit("materializer:graph:publication-change")
	}
}

func (g *graphState) poisonCommitOutcome() {
	g.commitUnknown = true
	g.signalPublicationChange()
}

func advanceGraphMetadata(tx *latticedb.Tx, slot uint64, hash [32]byte, confirmedThrough uint64) error {
	pendingData, found, err := tx.GetAppMetadata(graphPendingKey)
	if err != nil {
		return err
	}
	pending, err := decodeGraphPending(pendingData)
	if err != nil {
		return err
	}
	if pending != nil && *pending != (graphJournalEntry{Slot: slot, Hash: hash}) {
		return fmt.Errorf("pending graph apply marker conflicts with completed slot %d", slot)
	}
	journalData, _, err := tx.GetAppMetadata(graphJournalKey)
	if err != nil {
		return err
	}
	journal, err := decodeGraphJournal(journalData)
	if err != nil {
		return err
	}
	journal = pendingGraphJournal(journal, confirmedThrough)
	if len(journal) != 0 && journal[len(journal)-1].Slot >= slot {
		return fmt.Errorf("graph recovery journal slot order")
	}
	journal = append(journal, graphJournalEntry{Slot: slot, Hash: hash})
	if err := tx.PutAppMetadata(graphJournalKey, encodeGraphJournal(journal)); err != nil {
		return err
	}
	if err := tx.PutAppMetadata(graphTipKey, encodeGraphTip(slot)); err != nil {
		return err
	}
	if !found {
		return nil
	}
	if localtesthooks.Enabled {
		localtesthooks.Hit("materializer:graph:pending-delete")
	}
	return tx.DeleteAppMetadata(graphPendingKey)
}

func pruneGraphRequestsForApply(tx *latticedb.Tx, slot, durableTip, window uint64) error {
	if durableTip == 0 || slot <= window {
		return nil
	}
	through := min(durableTip, slot-window)
	start := uint64(1)
	if durableTip >= window {
		start = durableTip - window + 1
	}
	// ponytail: scan at most one idempotency window on graph writes; persist an
	// active-slot index only if graph-write latency shows this map scan matters.
	for requestSlot := start; requestSlot <= through; requestSlot++ {
		if err := pruneGraphRequests(tx, requestSlot); err != nil {
			return err
		}
	}
	return nil
}

func putRequest(tx *latticedb.Tx, id string, request graphRequest) error {
	if id == "" || len(id) > types.MaxRequestIDBytes {
		return fmt.Errorf("invalid graph request ID length")
	}
	encoded := encodeGraphRequest(request)
	if request.Original != nil {
		var err error
		encoded, err = encodeGraphOriginalRequest(id, request)
		if err != nil {
			return err
		}
		if err := adjustGraphOriginalBytes(tx, int64(len(encoded))); err != nil {
			return err
		}
	}
	if err := tx.PutAppMetadata(graphRequestKey(id), encoded); err != nil {
		return err
	}
	key := graphSlotKey(request.Receipt.Slot)
	ids, _, err := tx.GetAppMetadata(key)
	if err != nil {
		return err
	}
	ids = binary.AppendUvarint(ids, uint64(len(id)))
	ids = append(ids, id...)
	return tx.PutAppMetadata(key, ids)
}

func requestInTx(tx *latticedb.Tx, id string) (graphRequest, bool, error) {
	data, _, err := tx.GetAppMetadata(graphRequestKey(id))
	if err != nil {
		return graphRequest{}, false, err
	}
	request, found, err := decodeGraphRequest(data)
	if found && request.Original != nil && request.Original.RequestID != id {
		return graphRequest{}, false, fmt.Errorf("native original key differs from record")
	}
	return request, found, err
}

func (g *graphState) request(id string) (graphRequest, bool, error) {
	data, err := g.getMetadata(graphRequestKey(id))
	if err != nil {
		return graphRequest{}, false, err
	}
	request, found, err := decodeGraphRequest(data)
	if g.originals && found && (request.Original == nil || request.Original.RequestID != id) {
		return graphRequest{}, false, fmt.Errorf("native original key differs from record")
	}
	if found {
		request.Receipt.RetryThroughSlot = request.Receipt.Slot + g.idempotencyWindow - 1
	}
	return request, found, err
}

func decodeGraphRequest(data []byte) (graphRequest, bool, error) {
	if data == nil {
		return graphRequest{}, false, nil
	}
	if len(data) > 42 && bytes.HasPrefix(data, graphOriginalRecordMagic) {
		return decodeGraphOriginalRequest(data)
	}
	if len(data) < 42 {
		return graphRequest{}, false, fmt.Errorf("invalid graph request record")
	}
	var request graphRequest
	copy(request.Fingerprint[:], data[:32])
	request.Receipt.Slot = binary.BigEndian.Uint64(data[32:40])
	request.Receipt.Applied = data[41]&1 != 0
	switch data[40] {
	case 1:
		request.Receipt.Status = types.MutationCommitted
	case 2:
		request.Receipt.Status = types.MutationRejected
		request.Receipt.ErrorCode = types.MutationErrorCodeExecutionFailed
	case 3:
		request.Receipt.Status = types.MutationRejected
		request.Receipt.ErrorCode = types.MutationErrorCodeResourceLimit
	default:
		return graphRequest{}, false, fmt.Errorf("invalid graph request status")
	}
	return request, true, nil
}

func encodeGraphRequest(request graphRequest) []byte {
	data := make([]byte, 42)
	copy(data, request.Fingerprint[:])
	binary.BigEndian.PutUint64(data[32:40], request.Receipt.Slot)
	if request.Receipt.Status == types.MutationRejected {
		if request.Receipt.ErrorCode == types.MutationErrorCodeResourceLimit {
			data[40] = 3
		} else {
			data[40] = 2
		}
	} else {
		data[40] = 1
	}
	if request.Receipt.Applied {
		data[41] = 1
	}
	return data
}

func pruneGraphRequests(tx *latticedb.Tx, slot uint64) error {
	key := graphSlotKey(slot)
	ids, found, err := tx.GetAppMetadata(key)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	for len(ids) > 0 {
		encodedLength, n := binary.Uvarint(ids)
		if n <= 0 || encodedLength == 0 || encodedLength > types.MaxRequestIDBytes {
			return fmt.Errorf("invalid graph idempotency slot index")
		}
		ids = ids[n:]
		length := int(encodedLength)
		if length > len(ids) {
			return fmt.Errorf("invalid graph idempotency slot index")
		}
		requestKey := graphRequestKey(string(ids[:length]))
		data, found, err := tx.GetAppMetadata(requestKey)
		if err != nil {
			return err
		}
		if found && len(data) > 42 && bytes.HasPrefix(data, graphOriginalRecordMagic) {
			if _, _, err := decodeGraphOriginalRequest(data); err != nil {
				return err
			}
			if err := adjustGraphOriginalBytes(tx, -int64(len(data))); err != nil {
				return err
			}
		}
		if err := tx.DeleteAppMetadata(requestKey); err != nil {
			return err
		}
		ids = ids[length:]
	}
	return tx.DeleteAppMetadata(key)
}

func knownNonGraphValue(value []byte) (bool, error) {
	if _, ok, err := types.DecodeSQLBatch(value); ok || err != nil {
		return ok, err
	}
	if _, ok, err := types.DecodeKVBatch(value); ok || err != nil {
		return ok, err
	}
	if _, ok, err := types.DecodeKVCommand(value); ok || err != nil {
		return ok, err
	}
	if _, ok, err := types.DecodeNotifyCommand(value); ok || err != nil {
		return ok, err
	}
	if ok, err := types.DecodeReadBarrier(value); ok || err != nil {
		return ok, err
	}
	if _, ok, err := types.DecodeCheckpointSeal(value); ok || err != nil {
		return ok, err
	}
	if _, ok, err := types.DecodeLeaderSchedule(value); ok || err != nil {
		return ok, err
	}
	if ok, err := types.DecodeReconfiguration(value); ok || err != nil {
		return ok, err
	}
	return false, types.ValidateExecutionPolicy(value)
}

func (m *Materializer) GraphQuery(ctx context.Context, cypher string, args map[string]any) (types.GraphCommandResult, error) {
	return m.GraphQueryAt(ctx, cypher, args, nil)
}

// GraphQueryAt executes a graph query against one read snapshot and optionally
// requires that snapshot to match an exact applied slot before querying.
func (m *Materializer) GraphQueryAt(ctx context.Context, cypher string, args map[string]any, requireAppliedSlot *uint64) (_ types.GraphCommandResult, resultErr error) {
	m.mu.RLock()
	if len(cypher) == 0 || len(cypher) > MaxSQLBytes || len(args) > MaxSQLArgs {
		m.mu.RUnlock()
		return types.GraphCommandResult{}, fmt.Errorf("invalid graph query")
	}
	converted, err := graphArgs(args)
	if err != nil {
		m.mu.RUnlock()
		return types.GraphCommandResult{}, err
	}
	g := m.graph
	if err := m.graphReadableLocked(); err != nil {
		m.mu.RUnlock()
		return types.GraphCommandResult{}, err
	}
	m.mu.RUnlock()
	relay, err := newSnapshotRelay(ctx)
	if err != nil {
		if stateErr := m.graphHealth(); stateErr != nil {
			return types.GraphCommandResult{}, stateErr
		}
		return types.GraphCommandResult{}, err
	}
	defer relay.close()
	m.mu.RLock()
	if err := m.graphReadableLocked(); err != nil {
		m.mu.RUnlock()
		return types.GraphCommandResult{}, err
	}
	g = m.graph
	db := g.db
	tx, err := db.BeginRead()
	if err != nil {
		m.mu.RUnlock()
		return types.GraphCommandResult{}, err
	}
	appliedSlot := m.tip
	g.readPins.Add(1)
	m.mu.RUnlock()
	defer func() {
		g.readPins.Done()
		resultErr = relay.mapError(resultErr)
		if errors.Is(resultErr, context.Canceled) || errors.Is(resultErr, context.DeadlineExceeded) {
			if stateErr := m.graphHealth(); stateErr != nil {
				resultErr = stateErr
			}
		}
	}()
	if localtesthooks.Enabled {
		localtesthooks.Hit("materializer:graph:read-open")
	}
	if requireAppliedSlot != nil && *requireAppliedSlot != appliedSlot {
		mismatch := fmt.Errorf("%w: required %d, got %d", ErrReadVersionMismatch, *requireAppliedSlot, appliedSlot)
		if rollbackErr := tx.Rollback(); rollbackErr != nil {
			return types.GraphCommandResult{AppliedSlot: appliedSlot}, errors.Join(mismatch, rollbackErr)
		}
		return types.GraphCommandResult{AppliedSlot: appliedSlot}, mismatch
	}
	result, err := tx.QueryContext(relay.ctx, cypher, converted, graphQueryOptions())
	rollbackErr := tx.Rollback()
	if err != nil {
		if errors.Is(err, latticedb.ErrResourceLimit) {
			return types.GraphCommandResult{AppliedSlot: appliedSlot}, fmt.Errorf("%w: %w", ErrGraphResourceLimit, err)
		}
		return types.GraphCommandResult{}, err
	}
	if rollbackErr != nil {
		return types.GraphCommandResult{}, rollbackErr
	}
	response, err := collectLatticeRows(result)
	response.AppliedSlot = appliedSlot
	return response, err
}

func graphQueryOptions() latticedb.QueryOptions {
	return latticedb.QueryOptions{MaxRows: uint64(MaxReturningRows), MaxWork: uint64(MaxGraphQueryWork), MaxBytes: uint64(MaxResultBytes)}
}

func ValidateGraphReachableRequest(request types.GraphReachableRequest) error {
	switch request.Direction {
	case "", types.GraphReachableDirectionOutgoing, types.GraphReachableDirectionIncoming:
	default:
		return fmt.Errorf("invalid graph reachability direction %q", request.Direction)
	}
	if request.StartLabel == "" || request.StartProperty == "" || request.EdgeType == "" || request.ResultProperty == "" ||
		request.MaxDepth == 0 || request.MaxDepth > uint32(MaxGraphReachableDepth) || request.MaxResults == 0 || request.MaxResults > uint(MaxReturningRows) ||
		request.MaxScannedEdges == 0 || request.MaxScannedEdges > uint(MaxGraphReachableEdges) || request.MaxBytes == 0 || request.MaxBytes > uint(MaxResultBytes) {
		return fmt.Errorf("invalid graph reachability request")
	}
	if _, err := graphArg(request.StartValue); err != nil {
		return err
	}
	_, err := graphArgs(request.NodeFilters)
	return err
}

var graphSelectorName = regexp.MustCompile("^[A-Za-z_][A-Za-z0-9_]{0,254}$")

// Let the native planner choose an available index. Resolve the start in
// the traversal's pinned snapshot, never via a second read or an index write.
func managedGraphStarts(ctx context.Context, tx *latticedb.Tx, label, property string, value any, options latticedb.QueryOptions) ([]uint64, error) {
	if !graphSelectorName.MatchString(label) || !graphSelectorName.MatchString(property) {
		return nil, fmt.Errorf("invalid managed graph start identifier")
	}
	switch value.(type) {
	case string, bool, int64, float64:
	default:
		return nil, fmt.Errorf("managed graph start requires a scalar value")
	}
	query := "MATCH (n:" + label + " {" + property + ": $start}) RETURN id(n) LIMIT 2"
	// LIMIT bounds matching candidates. MaxRows also covers intermediate
	// label scans, including nodes that do not match the property.
	rows, err := tx.QueryContext(ctx, query, map[string]any{"start": value}, options)
	if err != nil {
		if errors.Is(err, latticedb.ErrResourceLimit) {
			return nil, fmt.Errorf("%w: %w", ErrGraphResourceLimit, err)
		}
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(rows.Columns) != 1 {
		return nil, fmt.Errorf("unexpected graph selector columns")
	}
	var starts []uint64
	for _, row := range rows.Rows {
		id, ok := row[rows.Columns[0]].(int64)
		if !ok || id < 0 {
			return nil, fmt.Errorf("invalid graph selector ID %T", row[rows.Columns[0]])
		}
		node, err := tx.GetNode(uint64(id))
		if err != nil {
			return nil, err
		}
		// Cypher may equate differently typed numbers. Never silently pick
		// a candidate or assume uniqueness after a coercion.
		if node == nil || !containsGraphLabel(node.Labels, label) || !reflect.DeepEqual(node.Properties[property], value) {
			return nil, fmt.Errorf("inexact graph start match")
		}
		starts = append(starts, uint64(id))
	}
	return starts, nil
}

// GraphReachable traverses one immutable LatticeDB read transaction. Nodes
// which fail NodeLabel or NodeFilters are neither returned nor expanded.
func (m *Materializer) GraphReachable(ctx context.Context, request types.GraphReachableRequest) (_ types.GraphReachableResult, resultErr error) {
	if err := ValidateGraphReachableRequest(request); err != nil {
		return types.GraphReachableResult{}, err
	}
	startValue, err := graphArg(request.StartValue)
	if err != nil {
		return types.GraphReachableResult{}, err
	}
	filters, err := graphArgs(request.NodeFilters)
	if err != nil {
		return types.GraphReachableResult{}, err
	}
	m.mu.RLock()
	g := m.graph
	if err := m.graphReadableLocked(); err != nil {
		m.mu.RUnlock()
		return types.GraphReachableResult{}, err
	}
	m.mu.RUnlock()
	relay, err := newSnapshotRelay(ctx)
	if err != nil {
		if stateErr := m.graphHealth(); stateErr != nil {
			return types.GraphReachableResult{}, stateErr
		}
		return types.GraphReachableResult{}, err
	}
	defer relay.close()
	m.mu.RLock()
	if err := m.graphReadableLocked(); err != nil {
		m.mu.RUnlock()
		return types.GraphReachableResult{}, err
	}
	g = m.graph
	tx, err := g.db.BeginRead()
	if err != nil {
		m.mu.RUnlock()
		return types.GraphReachableResult{}, err
	}
	appliedSlot := m.tip
	g.readPins.Add(1)
	m.mu.RUnlock()
	defer func() {
		g.readPins.Done()
		resultErr = relay.mapError(resultErr)
		if errors.Is(resultErr, context.Canceled) || errors.Is(resultErr, context.DeadlineExceeded) {
			if stateErr := m.graphHealth(); stateErr != nil {
				resultErr = stateErr
			}
		}
	}()
	defer tx.Rollback()
	if localtesthooks.Enabled {
		localtesthooks.Hit("materializer:graph:read-open")
	}
	if request.RequireAppliedSlot != nil && *request.RequireAppliedSlot != appliedSlot {
		return types.GraphReachableResult{AppliedSlot: appliedSlot}, fmt.Errorf("%w: required %d, got %d", ErrReadVersionMismatch, *request.RequireAppliedSlot, appliedSlot)
	}
	var starts []uint64
	if graphProtocol(m.managedProtocol) {
		// graphArg also accepts floats. Do not silently round an overflowing
		// integer literal into a different start selector.
		if n, ok := request.StartValue.(json.Number); ok && !strings.ContainsAny(string(n), ".eE") {
			if _, exact := startValue.(int64); !exact {
				return types.GraphReachableResult{}, fmt.Errorf("graph start integer exceeds int64")
			}
		}
		starts, err = managedGraphStarts(relay.ctx, tx, request.StartLabel, request.StartProperty, startValue, graphQueryOptions())
	} else {
		starts, err = tx.FindNodesByLabelProperty(request.StartLabel, request.StartProperty, startValue, 2)
	}
	if err != nil {
		return types.GraphReachableResult{}, err
	}
	result := types.GraphReachableResult{Nodes: []types.GraphReachableNode{}, StartFound: len(starts) != 0, AppliedSlot: appliedSlot}
	if len(starts) == 0 {
		return result, nil
	}
	if len(starts) != 1 {
		return types.GraphReachableResult{}, fmt.Errorf("start selector matched more than one node")
	}
	current := []uint64{starts[0]}
	visited := map[uint64]struct{}{starts[0]: {}}
	incoming := request.Direction == types.GraphReachableDirectionIncoming
	encodedBytes := 2 // JSON array brackets.
	for depth := uint32(1); depth <= request.MaxDepth && len(current) != 0; depth++ {
		var next []uint64
		for _, source := range current {
			if err := relay.ctx.Err(); err != nil {
				return types.GraphReachableResult{}, err
			}
			remaining := request.MaxScannedEdges - result.ScannedEdges
			var edges []latticedb.Edge
			if incoming {
				edges, err = tx.GetIncomingEdgesByType(source, request.EdgeType, remaining+1)
			} else {
				edges, err = tx.GetOutgoingEdgesByType(source, request.EdgeType, remaining+1)
			}
			if err != nil {
				return types.GraphReachableResult{}, err
			}
			for _, edge := range edges {
				result.ScannedEdges++
				if result.ScannedEdges > request.MaxScannedEdges {
					return types.GraphReachableResult{}, ErrGraphResourceLimit
				}
				if result.ScannedEdges&1023 == 0 {
					if err := relay.ctx.Err(); err != nil {
						return types.GraphReachableResult{}, err
					}
				}
				nextID := edge.TargetID
				if incoming {
					nextID = edge.SourceID
				}
				if _, ok := visited[nextID]; ok {
					continue
				}
				visited[nextID] = struct{}{}
				next = append(next, nextID)
			}
		}
		slices.Sort(next)
		// Compact accepted nodes in place: the write index never passes the read index.
		current = next[:0]
		for _, id := range next {
			node, err := tx.GetNode(id)
			if err != nil {
				return types.GraphReachableResult{}, err
			}
			if node == nil || (request.NodeLabel != "" && !containsGraphLabel(node.Labels, request.NodeLabel)) || !matchesGraphProperties(node.Properties, filters) {
				continue
			}
			value, ok := node.Properties[request.ResultProperty]
			if !ok {
				return types.GraphReachableResult{}, fmt.Errorf("reachable node %d is missing result property %q", id, request.ResultProperty)
			}
			if size, err := encodedJSONSize(value); err != nil {
				return types.GraphReachableResult{}, err
			} else if size > MaxCellBytes {
				return types.GraphReachableResult{}, ErrGraphResourceLimit
			}
			item := types.GraphReachableNode{Value: value, Distance: depth}
			itemBytes, err := encodedJSONSize(item)
			if err != nil {
				return types.GraphReachableResult{}, err
			}
			if len(result.Nodes) != 0 {
				itemBytes++ // JSON array comma.
			}
			encodedBytes += itemBytes
			result.Nodes = append(result.Nodes, item)
			if uint(len(result.Nodes)) > request.MaxResults {
				return types.GraphReachableResult{}, ErrGraphResourceLimit
			}
			if encodedBytes > int(request.MaxBytes) {
				return types.GraphReachableResult{}, ErrGraphResourceLimit
			}
			current = append(current, id)
		}
	}
	return result, nil
}

func ValidateGraphShortestPathRequest(request types.GraphShortestPathRequest) error {
	switch request.Direction {
	case "", types.GraphShortestPathDirectionOutgoing, types.GraphShortestPathDirectionIncoming, types.GraphShortestPathDirectionBoth:
	default:
		return fmt.Errorf("invalid graph shortest path direction %q", request.Direction)
	}
	if request.StartLabel == "" || request.StartProperty == "" ||
		request.EndLabel == "" || request.EndProperty == "" ||
		request.ResultProperty == "" ||
		request.MaxHops == 0 || uint32(request.MaxHops) > uint32(MaxGraphReachableDepth) ||
		request.MaxBytes == 0 || request.MaxBytes > uint(MaxResultBytes) {
		return fmt.Errorf("invalid graph shortest path request")
	}
	for _, et := range request.EdgeTypes {
		if et == "" || !utf8.ValidString(et) {
			return fmt.Errorf("invalid graph shortest path edge type")
		}
	}
	if _, err := graphArg(request.StartValue); err != nil {
		return err
	}
	if _, err := graphArg(request.EndValue); err != nil {
		return err
	}
	return nil
}

func resolveGraphSelector(ctx context.Context, tx *latticedb.Tx, managed bool, label, property string, rawValue, parsedValue any) ([]uint64, error) {
	if managed {
		if n, ok := rawValue.(json.Number); ok && !strings.ContainsAny(string(n), ".eE") {
			if _, exact := parsedValue.(int64); !exact {
				return nil, fmt.Errorf("graph selector integer exceeds int64")
			}
		}
		return managedGraphStarts(ctx, tx, label, property, parsedValue, graphQueryOptions())
	}
	return tx.FindNodesByLabelProperty(label, property, parsedValue, 2)
}

// GraphShortestPath finds bounded shortest path(s) between two uniquely
// identified nodes in one immutable LatticeDB read transaction using
// bidirectional frontier-balanced BFS.
func (m *Materializer) GraphShortestPath(ctx context.Context, request types.GraphShortestPathRequest) (_ types.GraphShortestPathResult, resultErr error) {
	if err := ValidateGraphShortestPathRequest(request); err != nil {
		return types.GraphShortestPathResult{}, err
	}
	startValue, err := graphArg(request.StartValue)
	if err != nil {
		return types.GraphShortestPathResult{}, err
	}
	endValue, err := graphArg(request.EndValue)
	if err != nil {
		return types.GraphShortestPathResult{}, err
	}
	m.mu.RLock()
	if err := m.graphReadableLocked(); err != nil {
		m.mu.RUnlock()
		return types.GraphShortestPathResult{}, err
	}
	m.mu.RUnlock()
	relay, err := newSnapshotRelay(ctx)
	if err != nil {
		if stateErr := m.graphHealth(); stateErr != nil {
			return types.GraphShortestPathResult{}, stateErr
		}
		return types.GraphShortestPathResult{}, err
	}
	defer relay.close()
	m.mu.RLock()
	if err := m.graphReadableLocked(); err != nil {
		m.mu.RUnlock()
		return types.GraphShortestPathResult{}, err
	}
	g := m.graph
	tx, err := g.db.BeginRead()
	if err != nil {
		m.mu.RUnlock()
		return types.GraphShortestPathResult{}, err
	}
	appliedSlot := m.tip
	g.readPins.Add(1)
	m.mu.RUnlock()
	defer func() {
		g.readPins.Done()
		resultErr = relay.mapError(resultErr)
		if errors.Is(resultErr, context.Canceled) || errors.Is(resultErr, context.DeadlineExceeded) {
			if stateErr := m.graphHealth(); stateErr != nil {
				resultErr = stateErr
			}
		}
	}()
	defer tx.Rollback()
	if request.RequireAppliedSlot != nil && *request.RequireAppliedSlot != appliedSlot {
		return types.GraphShortestPathResult{AppliedSlot: appliedSlot}, fmt.Errorf("%w: required %d, got %d", ErrReadVersionMismatch, *request.RequireAppliedSlot, appliedSlot)
	}
	managed := graphProtocol(m.managedProtocol)
	starts, err := resolveGraphSelector(relay.ctx, tx, managed, request.StartLabel, request.StartProperty, request.StartValue, startValue)
	if err != nil {
		return types.GraphShortestPathResult{}, err
	}
	ends, err := resolveGraphSelector(relay.ctx, tx, managed, request.EndLabel, request.EndProperty, request.EndValue, endValue)
	if err != nil {
		return types.GraphShortestPathResult{}, err
	}
	result := types.GraphShortestPathResult{
		Paths:       []types.GraphShortestPath{},
		StartFound:  len(starts) != 0,
		EndFound:    len(ends) != 0,
		AppliedSlot: appliedSlot,
	}
	if len(starts) == 0 || len(ends) == 0 {
		return result, nil
	}
	if len(starts) != 1 {
		return types.GraphShortestPathResult{}, fmt.Errorf("start selector matched more than one node")
	}
	if len(ends) != 1 {
		return types.GraphShortestPathResult{}, fmt.Errorf("end selector matched more than one node")
	}
	dir := latticedb.SearchGraphOutgoing
	switch request.Direction {
	case types.GraphShortestPathDirectionIncoming:
		dir = latticedb.SearchGraphIncoming
	case types.GraphShortestPathDirectionBoth:
		dir = latticedb.SearchGraphBoth
	}
	opts := latticedb.ShortestPathOptions{
		EdgeTypes: slices.Clone(request.EdgeTypes),
		Direction: dir,
		MaxHops:   request.MaxHops,
		AllPaths:  request.AllPaths,
		MaxWork:   uint64(MaxGraphQueryWork),
		MaxBytes:  uint64(request.MaxBytes),
	}
	rawPaths, err := tx.ShortestPathContext(relay.ctx, starts[0], ends[0], opts)
	if err != nil {
		if errors.Is(err, latticedb.ErrResourceLimit) {
			return types.GraphShortestPathResult{}, fmt.Errorf("%w: %w", ErrGraphResourceLimit, err)
		}
		return types.GraphShortestPathResult{}, err
	}
	valueCache := make(map[uint64]any)
	encodedBytes := 2 // JSON array brackets.
	for _, raw := range rawPaths {
		values := make([]any, 0, len(raw.NodeIDs))
		for _, id := range raw.NodeIDs {
			val, cached := valueCache[id]
			if !cached {
				node, err := tx.GetNode(id)
				if err != nil {
					return types.GraphShortestPathResult{}, err
				}
				if node == nil {
					return types.GraphShortestPathResult{}, fmt.Errorf("shortest path node %d disappeared", id)
				}
				var ok bool
				val, ok = node.Properties[request.ResultProperty]
				if !ok {
					return types.GraphShortestPathResult{}, fmt.Errorf("shortest path node %d is missing result property %q", id, request.ResultProperty)
				}
				if size, err := encodedJSONSize(val); err != nil {
					return types.GraphShortestPathResult{}, err
				} else if size > MaxCellBytes {
					return types.GraphShortestPathResult{}, ErrGraphResourceLimit
				}
				valueCache[id] = val
			}
			values = append(values, val)
		}
		item := types.GraphShortestPath{Values: values, Hops: raw.Hops}
		itemBytes, err := encodedJSONSize(item)
		if err != nil {
			return types.GraphShortestPathResult{}, err
		}
		if len(result.Paths) != 0 {
			itemBytes++
		}
		encodedBytes += itemBytes
		if encodedBytes > int(request.MaxBytes) {
			return types.GraphShortestPathResult{}, ErrGraphResourceLimit
		}
		result.Paths = append(result.Paths, item)
	}
	return result, nil
}

func containsGraphLabel(labels []string, target string) bool { return slices.Contains(labels, target) }

func matchesGraphProperties(properties map[string]any, filters map[string]any) bool {
	for key, expected := range filters {
		if actual, ok := properties[key]; !ok || !reflect.DeepEqual(actual, expected) {
			return false
		}
	}
	return true
}

func (m *Materializer) GraphReadStream(ctx context.Context, stream string, afterSequence uint64, limit uint, wait time.Duration) ([]types.GraphStreamRecord, uint64, error) {
	if err := validateGraphStreamName(stream, true); err != nil {
		return nil, 0, err
	}
	if limit == 0 || limit > MaxGraphStreamRecords || wait < 0 {
		return nil, 0, fmt.Errorf("invalid graph stream read options")
	}
	deadline := time.Now().Add(wait)
	for {
		m.mu.RLock()
		g := m.graph
		if err := m.graphReadableLocked(); err != nil {
			m.mu.RUnlock()
			return nil, 0, err
		}
		m.mu.RUnlock()
		if err := ctx.Err(); err != nil {
			if stateErr := m.graphHealth(); stateErr != nil {
				return nil, 0, stateErr
			}
			return nil, 0, err
		}
		m.mu.RLock()
		if err := m.graphReadableLocked(); err != nil {
			m.mu.RUnlock()
			return nil, 0, err
		}
		g = m.graph
		g.mu.RLock()
		records, err := g.db.ReadStream(stream, afterSequence, limit, 0)
		appliedSlot := m.tip
		wake := g.streamWake
		g.mu.RUnlock()
		m.mu.RUnlock()
		if err != nil || len(records) > 0 || wait == 0 || !time.Now().Before(deadline) {
			out := make([]types.GraphStreamRecord, len(records))
			for i, record := range records {
				out[i] = types.GraphStreamRecord{Sequence: record.Sequence, Kind: record.Kind, Payload: record.Payload}
			}
			return out, appliedSlot, err
		}
		delay := time.Until(deadline)
		timer := time.NewTimer(delay)
		if localtesthooks.Enabled {
			localtesthooks.Hit("materializer:graph-stream:before-wait")
		}
		select {
		case <-ctx.Done():
			timer.Stop()
			err := ctx.Err()
			if stateErr := m.graphHealth(); stateErr != nil {
				return nil, 0, stateErr
			}
			return nil, 0, err
		case <-timer.C:
		case <-wake:
			timer.Stop()
		}
	}
}

func validateGraphStreamConsumer(consumer string) error {
	if !utf8.ValidString(consumer) || consumer == "" || len(consumer) > 255 {
		return fmt.Errorf("consumer is required and must be valid UTF-8 not exceeding 255 bytes")
	}
	return nil
}

func (m *Materializer) GraphStreamOffset(ctx context.Context, stream, consumer string) (uint64, bool, uint64, error) {
	if err := validateGraphStreamName(stream, true); err != nil {
		return 0, false, 0, err
	}
	if err := validateGraphStreamConsumer(consumer); err != nil {
		return 0, false, 0, err
	}
	m.mu.RLock()
	if m.graph == nil || m.graph.db == nil {
		m.mu.RUnlock()
		return 0, false, 0, fmt.Errorf("LatticeDB is not open")
	}
	if err := m.graphReadableLocked(); err != nil {
		m.mu.RUnlock()
		return 0, false, 0, err
	}
	m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		if stateErr := m.graphHealth(); stateErr != nil {
			return 0, false, 0, stateErr
		}
		return 0, false, 0, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.graphReadableLocked(); err != nil {
		return 0, false, 0, err
	}
	m.graph.mu.RLock()
	defer m.graph.mu.RUnlock()
	sequence, found, err := m.graph.db.GetStreamOffset(stream, consumer)
	return sequence, found, m.tip, err
}

func collectLatticeRows(result latticedb.QueryResult) (types.GraphCommandResult, error) {
	response := types.GraphCommandResult{Columns: append([]string(nil), result.Columns...)}
	remaining := MaxResultBytes
	for _, column := range response.Columns {
		remaining -= len(column)
	}
	for _, source := range result.Rows {
		if len(response.Rows) == MaxReturningRows {
			return types.GraphCommandResult{}, fmt.Errorf("%w: graph result exceeds %d rows", ErrGraphResourceLimit, MaxReturningRows)
		}
		row := make([]any, len(result.Columns))
		for i, column := range result.Columns {
			value := source[column]
			encodedBytes, err := encodedJSONSize(value)
			if err != nil {
				return types.GraphCommandResult{}, err
			}
			if encodedBytes > MaxCellBytes {
				return types.GraphCommandResult{}, fmt.Errorf("%w: graph result cell exceeds %d bytes", ErrGraphResourceLimit, MaxCellBytes)
			}
			remaining -= encodedBytes
			if remaining < 0 {
				return types.GraphCommandResult{}, fmt.Errorf("%w: graph result exceeds %d bytes", ErrGraphResourceLimit, MaxResultBytes)
			}
			row[i] = value
		}
		response.Rows = append(response.Rows, row)
	}
	return response, nil
}

func (m *Materializer) GraphMutationReceipt(_ context.Context, requestID string) (types.MutationReceipt, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	g := m.graph
	if err := m.graphReadableLocked(); err != nil {
		return types.MutationReceipt{}, false, err
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	request, found, err := g.request(requestID)
	if err != nil || !found || m.tip > request.Receipt.RetryThroughSlot {
		return types.MutationReceipt{}, false, err
	}
	return request.Receipt, true, nil
}

func (m *Materializer) GraphRequestMatches(ctx context.Context, command types.GraphCommand) (bool, error) {
	_, _, matches, err := m.GraphRequestStatus(ctx, command)
	return matches, err
}

// GraphRequestStatus returns the retained receipt and fingerprint match in one lookup.
func (m *Materializer) GraphRequestStatus(_ context.Context, command types.GraphCommand) (types.MutationReceipt, bool, bool, error) {
	fingerprint, err := types.GraphFingerprint(command)
	if graphProtocol(m.managedProtocol) {
		fingerprint, err = types.ManagedGraphIntentFingerprint(command)
	}
	if err != nil {
		return types.MutationReceipt{}, false, false, err
	}
	m.receiptMu.RLock()
	defer m.receiptMu.RUnlock()
	if m.commitUnknown {
		return types.MutationReceipt{}, false, false, ErrGraphCommitUnknown
	}
	g := m.graph
	if g == nil || g.db == nil {
		return types.MutationReceipt{}, false, false, errGraphNotOpen
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	if err := m.graphReadableUnderReceiptLock(g); err != nil {
		return types.MutationReceipt{}, false, false, err
	}
	request, found, err := g.request(command.RequestID)
	if err != nil {
		return types.MutationReceipt{}, false, false, err
	}
	if !found || (m.applying.Load() && request.Receipt.Slot > m.tip) || m.tip > request.Receipt.RetryThroughSlot {
		return types.MutationReceipt{}, false, true, nil
	}
	return request.Receipt, true, request.Fingerprint == fingerprint, nil
}

func (m *Materializer) graphRequestExists(requestID string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.graphReadableLocked(); err != nil {
		return false, err
	}
	m.graph.mu.RLock()
	defer m.graph.mu.RUnlock()
	request, found, err := m.graph.request(requestID)
	if found && m.tip > request.Receipt.RetryThroughSlot {
		found = false
	}
	return found, err
}

func (m *Materializer) graphHealth() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.graphReadableLocked()
}

// graphReadableUnderReceiptLock checks graph state while m.receiptMu.RLock() and g.mu.RLock() are held.
func (m *Materializer) graphReadableUnderReceiptLock(g *graphState) error {
	if g.commitUnknown {
		return ErrGraphCommitUnknown
	}
	if m.applying.Load() {
		return nil
	}
	if g.pending != nil {
		return fmt.Errorf("%w: slot %d", ErrGraphApplyPending, g.pending.Slot)
	}
	if g.tip > m.tip {
		return fmt.Errorf("%w: graph materializer tip %d ahead of SQLite tip %d", ErrGraphApplyPending, g.tip, m.tip)
	}
	if g.tip < m.tip {
		return fmt.Errorf("graph materializer tip %d does not match SQLite tip %d", g.tip, m.tip)
	}
	if graphProtocol(m.managedProtocol) && m.sqliteGraphHistory != g.history {
		return fmt.Errorf("paired graph history mismatch")
	}
	return nil
}

// graphReadableLocked is called while m.mu is held. Graph state is protected
// separately because stream readers can outlive that lock after opening a
// snapshot.
func (m *Materializer) graphReadableLocked() error {
	if m.commitUnknown {
		return ErrGraphCommitUnknown
	}
	g := m.graph
	if g == nil || g.db == nil {
		return errGraphNotOpen
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.commitUnknown {
		return ErrGraphCommitUnknown
	}
	if g.pending != nil {
		return fmt.Errorf("%w: slot %d", ErrGraphApplyPending, g.pending.Slot)
	}
	if g.tip > m.tip {
		return fmt.Errorf("%w: graph materializer tip %d ahead of SQLite tip %d", ErrGraphApplyPending, g.tip, m.tip)
	}
	if g.tip < m.tip {
		return fmt.Errorf("graph materializer tip %d does not match SQLite tip %d", g.tip, m.tip)
	}
	if graphProtocol(m.managedProtocol) {
		history, err := sqliteGraphHistory(context.Background(), m.writer)
		if err != nil {
			return err
		}
		if history != g.history {
			return fmt.Errorf("paired graph history mismatch")
		}
	}
	return nil
}

func (m *Materializer) validateRestoredSnapshot() error {
	if m.graph == nil {
		return fmt.Errorf("LatticeDB checkpoint is missing")
	}
	if err := m.graphReadableLocked(); err != nil {
		return fmt.Errorf("checkpoint graph state is not clean: %w", err)
	}
	if m.graph.tip != m.tip {
		return fmt.Errorf("checkpoint materializer tips differ: SQLite=%d LatticeDB=%d", m.tip, m.graph.tip)
	}
	return nil
}
