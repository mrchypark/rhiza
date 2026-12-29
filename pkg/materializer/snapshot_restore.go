package materializer

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"

	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
)

// snapshotRelay passes only cancellation into lock-protected storage calls.
// No caller-owned Context method is invoked while materializer locks are held.
type snapshotRelay struct {
	caller context.Context
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

// snapshotDeadlineError remaps the internal relay's cancellation without
// allowing errors.Is to mistake the caller's deadline for manual cancellation.
// It retains matching and typed access to all other original causes.
type snapshotDeadlineError struct{ cause error }

func (e snapshotDeadlineError) Error() string {
	return e.cause.Error() + ": " + context.DeadlineExceeded.Error()
}
func (e snapshotDeadlineError) Is(target error) bool {
	if target == context.Canceled {
		return false
	}
	return target == context.DeadlineExceeded || errors.Is(e.cause, target)
}
func (e snapshotDeadlineError) As(target any) bool { return errors.As(e.cause, target) }

// Unwrap exposes the effective caller outcome. The original cause remains
// available through errors.Is and errors.As without re-exposing Canceled.
func (e snapshotDeadlineError) Unwrap() error { return context.DeadlineExceeded }

func newSnapshotRelay(ctx context.Context) (*snapshotRelay, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	callerDone := ctx.Done()
	internal, cancel := context.WithCancel(context.Background())
	r := &snapshotRelay{caller: ctx, ctx: internal, cancel: cancel}
	if callerDone != nil {
		// Cancellation may already be visible after the Err preflight.
		// A short snapshot can finish before a relay goroutine gets to run.
		select {
		case <-callerDone:
			cancel()
			return r, nil
		default:
		}
		r.done = make(chan struct{})
		go func() {
			defer close(r.done)
			select {
			case <-callerDone:
				cancel()
				if localtesthooks.Enabled {
					localtesthooks.Hit("materializer:snapshot-relay:canceled")
				}
			case <-internal.Done():
			}
		}()
	}
	return r, nil
}

func (r *snapshotRelay) close() {
	r.cancel()
	if r.done != nil {
		<-r.done
	}
}

// mapError is called only after releasing materializer locks.
func (r *snapshotRelay) mapError(err error) error {
	if err == nil || (!errors.Is(err, context.Canceled) && !errors.Is(err, sqlite3.INTERRUPT)) {
		return err
	}
	if original := r.caller.Err(); original != nil {
		if err == context.Canceled {
			return original
		}
		if original == context.DeadlineExceeded && errors.Is(err, context.Canceled) {
			return snapshotDeadlineError{cause: err}
		}
		return errors.Join(err, original)
	}
	return err
}

func (m *Materializer) snapshotReadHealth() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.sqlReceiptReadLocked(); err != nil {
		return err
	}
	if m.db == nil {
		return sql.ErrConnDone
	}
	return nil
}

func (m *Materializer) Snapshot(ctx context.Context) ([]byte, error) {
	data, _, err := m.SnapshotAt(ctx)
	return data, err
}

// SnapshotAt is unavailable for the combined store; use CheckpointFilesAt.
func (m *Materializer) SnapshotAt(ctx context.Context) ([]byte, uint64, error) {
	var data bytes.Buffer
	index, err := m.SnapshotTo(ctx, &data)
	return data.Bytes(), index, err
}

// SnapshotTo is unavailable for the combined store; use CheckpointFilesAt.
func (m *Materializer) SnapshotTo(ctx context.Context, writer io.Writer) (uint64, error) {
	m.mu.RLock()
	closed := m.db == nil
	m.mu.RUnlock()
	if closed {
		return 0, sql.ErrConnDone
	}
	return 0, fmt.Errorf("combined SQL and Graph snapshots require CheckpointFilesAt")
}

func (m *Materializer) beginSQLiteSnapshot(ctx context.Context) (*sqliteSnapshot, error) {
	if err := m.snapshotReadHealth(); err != nil {
		return nil, err
	}
	relay, err := newSnapshotRelay(ctx)
	if err != nil {
		if healthErr := m.snapshotReadHealth(); healthErr != nil {
			return nil, healthErr
		}
		return nil, err
	}
	m.mu.RLock()
	if err := m.sqlReceiptReadLocked(); err != nil {
		m.mu.RUnlock()
		relay.close()
		return nil, err
	}
	db := m.db
	snapshot, err := beginSQLiteSnapshot(relay.ctx, db)
	m.mu.RUnlock()
	if err != nil {
		relay.close()
		return nil, relay.mapError(err)
	}
	snapshot.relay = relay
	return snapshot, nil
}

func (m *Materializer) beginSQLiteReadSnapshot(ctx context.Context) (*sqliteSnapshot, error) {
	if err := m.snapshotReadHealth(); err != nil {
		return nil, err
	}
	relay, err := newSnapshotRelay(ctx)
	if err != nil {
		if healthErr := m.snapshotReadHealth(); healthErr != nil {
			return nil, healthErr
		}
		return nil, err
	}
	m.mu.RLock()
	if err := m.sqlReceiptReadLocked(); err != nil {
		m.mu.RUnlock()
		relay.close()
		return nil, err
	}
	var reader *sql.DB
	if len(m.readers) != 0 {
		reader = m.readers[0]
	}
	var snapshot *sqliteSnapshot
	if m.kvRead != nil && reader != nil {
		snapshot, err = beginPreparedSnapshot(relay.ctx, reader, m.kvRead.slot)
	} else {
		snapshot, err = beginSQLiteSnapshot(relay.ctx, reader)
	}
	if err != nil || m.managedProtocol == "" {
		m.mu.RUnlock()
	} else {
		snapshot.release = m.mu.RUnlock
	}
	if err != nil {
		relay.close()
		return nil, relay.mapError(err)
	}
	snapshot.relay = relay
	return snapshot, err
}

// beginSQLiteSnapshotLocked is for callers that already hold m.mu.
func (m *Materializer) beginSQLiteSnapshotLocked(ctx context.Context) (*sqliteSnapshot, error) {
	if err := m.sqlReceiptReadLocked(); err != nil {
		return nil, err
	}
	return beginSQLiteSnapshot(ctx, m.db)
}

const snapshotSlotSQL = "SELECT value FROM _rhiza_meta WHERE key = 'applied_slot'"

func beginPreparedSnapshot(ctx context.Context, db *sql.DB, slot *sql.Stmt) (*sqliteSnapshot, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	// BEGIN DEFERRED takes no database locks. Keep rollback synchronous
	// with Close, not an automatic rollback racing the caller on cancel.
	// Pool acquisition, slot lookup and user SQL all use the relay context.
	tx, err := conn.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	s := &sqliteSnapshot{conn: conn, tx: tx}
	var value string
	// Bind the pool statement to this transaction, never query the pool
	// directly. Rollback closes the bound handle, not the pool statement.
	if err := tx.StmtContext(ctx, slot).QueryRowContext(ctx).Scan(&value); err != nil {
		_ = s.Close()
		return nil, err
	}
	s.index, err = strconv.ParseUint(value, 10, 64)
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func beginSQLiteSnapshot(ctx context.Context, db *sql.DB) (*sqliteSnapshot, error) {
	if db == nil {
		return nil, sql.ErrConnDone
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := conn.ExecContext(ctx, "BEGIN"); err != nil {
		_ = conn.Close()
		return nil, err
	}
	var value string
	if err := conn.QueryRowContext(ctx, snapshotSlotSQL).Scan(&value); err != nil {
		_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		_ = conn.Close()
		return nil, err
	}
	index, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		_ = conn.Close()
		return nil, err
	}
	return &sqliteSnapshot{conn: conn, index: index}, nil
}

func (snapshot *sqliteSnapshot) Backup(path string) error {
	destination := (&url.URL{Scheme: "file", Path: filepath.ToSlash(path)}).String()
	return snapshot.conn.Raw(func(driverConn any) error {
		raw, ok := driverConn.(sqlite3driver.Conn)
		if !ok {
			return fmt.Errorf("unexpected SQLite driver connection %T", driverConn)
		}
		return raw.Raw().Backup("main", destination)
	})
}

func (snapshot *sqliteSnapshot) Close() error {
	if snapshot == nil || snapshot.conn == nil {
		return nil
	}
	var rollbackErr error
	if snapshot.tx != nil {
		rollbackErr = snapshot.tx.Rollback()
		snapshot.tx = nil
	} else {
		_, rollbackErr = snapshot.conn.ExecContext(context.Background(), "ROLLBACK")
	}
	closeErr := snapshot.conn.Close()
	snapshot.conn = nil
	if snapshot.release != nil {
		snapshot.release()
		snapshot.release = nil
	}
	if snapshot.relay != nil {
		snapshot.relay.close()
		snapshot.relay = nil
	}
	if rollbackErr != nil {
		return rollbackErr
	}
	return closeErr
}

// CheckpointFilesAt captures fixed-role database files without packaging them.
func (m *Materializer) CheckpointFilesAt(ctx context.Context) ([]CheckpointFile, uint64, func(), error) {
	if m.managedProtocol != "" && !graphProtocol(m.managedProtocol) {
		return m.managedCheckpointFilesAt(ctx)
	}
	// Snapshot creation pins both stores under m.mu. Evaluate caller-owned
	// context methods outside that lock, then relay only Done to a standard
	// internal context. These snapshot operations do not consume context values.
	m.mu.RLock()
	preflightErr := m.graphReadableLocked()
	m.mu.RUnlock()
	if preflightErr != nil {
		return nil, 0, nil, preflightErr
	}
	relay, err := newSnapshotRelay(ctx)
	if err != nil {
		m.mu.RLock()
		stateErr := m.graphReadableLocked()
		m.mu.RUnlock()
		if stateErr != nil {
			return nil, 0, nil, stateErr
		}
		return nil, 0, nil, err
	}
	defer relay.close()
	dir := filepath.Dir(m.dbPath)
	sqlite, err := os.CreateTemp(dir, ".rhiza-checkpoint-sqlite-*")
	if err != nil {
		return nil, 0, nil, err
	}
	sqlitePath := sqlite.Name()
	_ = sqlite.Close()
	_ = os.Remove(sqlitePath)
	paths := []string{sqlitePath}
	cleanup := func() {
		for _, path := range paths {
			_ = os.Remove(path)
		}
	}
	graph, err := os.CreateTemp(dir, ".rhiza-checkpoint-graph-*")
	if err != nil {
		cleanup()
		return nil, 0, nil, err
	}
	graphPath := graph.Name()
	_ = graph.Close()
	_ = os.Remove(graphPath)
	paths = append(paths, graphPath)
	m.mu.Lock()
	err = m.graphReadableLocked()
	var sqliteSnapshot *sqliteSnapshot
	if err == nil {
		sqliteSnapshot, err = m.beginSQLiteSnapshotLocked(relay.ctx)
	}
	index := uint64(0)
	if err == nil {
		index = sqliteSnapshot.index
	}
	if err == nil && (m.tip != index || m.graphTip() != index) {
		err = fmt.Errorf("checkpoint stores disagree at slot %d", index)
	}
	var graphSnap *graphSnapshot
	graphStore := m.graph
	if err == nil {
		graphSnap, err = m.beginGraphSnapshot(relay.ctx)
		if err == nil {
			graphStore.readPins.Add(1)
		}
	}
	m.mu.Unlock()
	if localtesthooks.Enabled {
		localtesthooks.Hit("materializer:checkpoint:after-unlock")
	}
	err = relay.mapError(err)
	if err != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, sqlite3.INTERRUPT)) {
		m.mu.RLock()
		stateErr := m.graphReadableLocked()
		m.mu.RUnlock()
		if stateErr != nil {
			err = stateErr
		}
	}
	if err != nil {
		if sqliteSnapshot != nil {
			_ = sqliteSnapshot.Close()
		}
		cleanup()
		return nil, 0, nil, err
	}
	// Release the native pin before SQLite copying or caller context
	// callbacks. Both snapshots already represent the same frozen slot.
	err = graphSnap.Backup(graphPath)
	if localtesthooks.Enabled {
		localtesthooks.Hit("materializer:graph:after-backup")
	}
	if closeErr := graphSnap.Close(); err == nil {
		err = closeErr
	}
	graphStore.readPins.Done()
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = sqliteSnapshot.Backup(sqlitePath)
	}
	if err == nil {
		err = ctx.Err()
	}
	if closeErr := sqliteSnapshot.Close(); err == nil {
		err = closeErr
	}
	if err != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, sqlite3.INTERRUPT)) {
		m.mu.RLock()
		stateErr := m.graphReadableLocked()
		m.mu.RUnlock()
		if stateErr != nil {
			err = stateErr
		}
	}
	if err != nil {
		cleanup()
		return nil, 0, nil, err
	}
	return []CheckpointFile{{Role: CheckpointSQLite, Path: sqlitePath}, {Role: CheckpointGraphData, Path: graphPath}}, index, cleanup, nil
}

// Restore is unavailable for the combined store; use RestoreCheckpoint.
func (m *Materializer) Restore(ctx context.Context, data []byte) error {
	return fmt.Errorf("combined SQL and Graph restore requires fixed-role checkpoint files")
}

// RestoreFile is unavailable for the combined store; use RestoreCheckpoint.
func (m *Materializer) RestoreFile(ctx context.Context, snapshotPath string) error {
	return fmt.Errorf("combined SQL and Graph restore requires fixed-role checkpoint files")
}

// RestoreCheckpoint atomically installs the exact fixed-role checkpoint set.
func (m *Materializer) RestoreCheckpoint(ctx context.Context, files []CheckpointFile) error {
	if m.managedProtocol != "" && !graphProtocol(m.managedProtocol) {
		return m.restoreManagedCheckpoint(ctx, files)
	}
	var parts snapshotParts
	seen := make(map[CheckpointRole]bool, len(files))
	for _, file := range files {
		if seen[file.Role] || file.Path == "" {
			return fmt.Errorf("invalid checkpoint file set")
		}
		seen[file.Role] = true
		switch file.Role {
		case CheckpointSQLite:
			parts.sqlitePath = file.Path
		case CheckpointGraphData:
			parts.graphDir = filepath.Dir(file.Path)
		default:
			return fmt.Errorf("unknown checkpoint role %q", file.Role)
		}
	}
	if parts.sqlitePath == "" || !seen[CheckpointGraphData] {
		return fmt.Errorf("checkpoint requires SQLite and Graph files")
	}
	if err := sqlpolicy.CheckSnapshotFileForPolicy(ctx, parts.sqlitePath, m.materializationPolicy); err != nil {
		return err
	}
	if err := checkManagedPolicySnapshot(ctx, parts.sqlitePath, m.managedProtocol, m.idempotencyWindow); err != nil {
		return err
	}
	root, err := os.MkdirTemp(filepath.Dir(m.dbPath), ".rhiza-graph-restore-*")
	if err != nil {
		return err
	}
	graphDir := filepath.Join(root, "latticedb")
	if err := os.MkdirAll(graphDir, 0o700); err != nil {
		_ = os.RemoveAll(root)
		return err
	}
	source := ""
	for _, file := range files {
		if file.Role == CheckpointGraphData {
			source = file.Path
		}
	}
	if err := copyFile(source, filepath.Join(graphDir, "graph.ltdb")); err != nil {
		_ = os.RemoveAll(root)
		return err
	}
	parts.graphDir = graphDir
	parts.cleanup = func() { _ = os.RemoveAll(root) }
	return m.restoreParts(ctx, parts)
}

func copyFile(sourcePath, targetPath string) error {
	source, err := os.Open(sourcePath)
	if err != nil {
		return err
	}
	defer source.Close()
	target, err := os.OpenFile(targetPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(target, source)
	if err == nil {
		err = target.Sync()
	}
	if closeErr := target.Close(); err == nil {
		err = closeErr
	}
	return err
}

func restoreStatePath(dbPath string) string { return dbPath + ".restore-state.json" }

func syncDirectory(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = f.Sync()
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	return err
}

func writeRestoreState(dbPath string, state restoreState) error {
	dir := filepath.Dir(dbPath)
	file, err := os.CreateTemp(dir, ".rhiza-restore-state-*")
	if err != nil {
		return err
	}
	name := file.Name()
	defer os.Remove(name)
	if err = file.Chmod(0o600); err == nil {
		err = json.NewEncoder(file).Encode(state)
	}
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(name, restoreStatePath(dbPath)); err != nil {
		return err
	}
	return syncDirectory(dir)
}

func recoverRestore(dbPath string) error {
	journal := restoreStatePath(dbPath)
	data, err := os.ReadFile(journal)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var discriminator struct {
		LocalVersion int `json:"local_version"`
	}
	if err := json.Unmarshal(data, &discriminator); err != nil {
		return fmt.Errorf("decode restore journal: %w", err)
	}
	if discriminator.LocalVersion != 0 {
		return fmt.Errorf("Local restore journal requires exact validated WAL-base recovery")
	}
	var state restoreState
	if err := json.Unmarshal(data, &state); err != nil {
		return fmt.Errorf("decode restore journal: %w", err)
	}
	dir := filepath.Dir(dbPath)
	backupPath := dbPath + ".restore-backup"
	graphPath := filepath.Join(dir, "latticedb")
	graphBackupPath := graphPath + ".restore-backup"
	if state.Phase != "committed" {
		if _, err := os.Stat(backupPath); err == nil {
			_ = os.Remove(dbPath)
			if err := os.Rename(backupPath, dbPath); err != nil {
				return fmt.Errorf("rollback SQLite restore: %w", err)
			}
		} else if err != nil && !os.IsNotExist(err) {
			return err
		}
		if state.InstallGraph {
			if state.GraphHadOriginal {
				if _, err := os.Stat(graphBackupPath); err == nil {
					_ = os.RemoveAll(graphPath)
					if err := os.Rename(graphBackupPath, graphPath); err != nil {
						return fmt.Errorf("rollback graph restore: %w", err)
					}
				} else if !os.IsNotExist(err) {
					return err
				}
			} else {
				_ = os.RemoveAll(graphPath)
			}
		}
	}
	_ = os.Remove(backupPath)
	_ = os.RemoveAll(graphBackupPath)
	if err := syncDirectory(dir); err != nil {
		return err
	}
	if err := os.Remove(journal); err != nil && !os.IsNotExist(err) {
		return err
	}
	return syncDirectory(dir)
}

func (m *Materializer) restoreParts(ctx context.Context, parts snapshotParts) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.sqlReceiptReadLocked(); err != nil {
		return err
	}
	dir := filepath.Dir(m.dbPath)
	if parts.cleanup != nil {
		defer parts.cleanup()
	}
	file, err := os.CreateTemp(dir, ".rhiza-restore-*.db")
	if err != nil {
		return err
	}
	tempPath := file.Name()
	defer os.Remove(tempPath)
	if err = file.Chmod(0o600); err == nil {
		var source *os.File
		source, err = os.Open(parts.sqlitePath)
		if err == nil {
			_, err = io.Copy(file, source)
			if closeErr := source.Close(); err == nil {
				err = closeErr
			}
		}
	}
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		return fmt.Errorf("write snapshot: %w", err)
	}
	if closeErr != nil {
		return fmt.Errorf("close snapshot: %w", closeErr)
	}
	check, err := openSQLite((&url.URL{Scheme: "file", Path: filepath.ToSlash(tempPath)}).String()+"?mode=ro&immutable=1", false)
	if err != nil {
		return fmt.Errorf("open snapshot: %w", err)
	}
	var status string
	err = check.QueryRowContext(ctx, `PRAGMA quick_check`).Scan(&status)
	check.Close()
	if err != nil || status != "ok" {
		return fmt.Errorf("invalid snapshot: quick_check=%q err=%v", status, err)
	}
	backupPath := m.dbPath + ".restore-backup"
	if err := sqlpolicy.CheckSnapshotFileForPolicy(ctx, tempPath, m.materializationPolicy); err != nil {
		return err
	}
	graphPath := filepath.Join(dir, "latticedb")
	graphBackupPath := graphPath + ".restore-backup"
	if _, err := os.Stat(backupPath); !os.IsNotExist(err) {
		return fmt.Errorf("stale SQLite restore backup exists")
	}
	if _, err := os.Stat(graphBackupPath); !os.IsNotExist(err) {
		return fmt.Errorf("stale graph restore backup exists")
	}
	_, graphStatErr := os.Stat(graphPath)
	state := restoreState{Phase: "prepared", InstallGraph: parts.graphDir != "", GraphHadOriginal: graphStatErr == nil}
	if graphStatErr != nil && !os.IsNotExist(graphStatErr) {
		return graphStatErr
	}
	if err := writeRestoreState(m.dbPath, state); err != nil {
		return fmt.Errorf("prepare restore journal: %w", err)
	}
	rollback := func(cause error) error {
		var recoveryErr, reopenErr error
		if err := recoverRestore(m.dbPath); err != nil {
			recoveryErr = fmt.Errorf("recover restore: %w", err)
		}
		if err := m.reopen(); err != nil {
			reopenErr = fmt.Errorf("reopen materializer: %w", err)
		}
		return errors.Join(cause, recoveryErr, reopenErr)
	}
	if err := m.closeConnections(); err != nil {
		return rollback(err)
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		if err := os.Remove(m.dbPath + suffix); err != nil && !os.IsNotExist(err) {
			return rollback(fmt.Errorf("remove SQLite sidecar %s: %w", suffix, err))
		}
	}
	if err := os.Rename(m.dbPath, backupPath); err != nil && !os.IsNotExist(err) {
		return rollback(fmt.Errorf("backup database: %w", err))
	}
	if err := syncDirectory(dir); err != nil {
		return rollback(err)
	}
	state.Phase = "sqlite-backed-up"
	if err := writeRestoreState(m.dbPath, state); err != nil {
		return rollback(err)
	}
	graphBackedUp := false
	graphInstalled := false
	if parts.graphDir != "" {
		if err := os.Rename(graphPath, graphBackupPath); err == nil {
			graphBackedUp = true
		} else if !os.IsNotExist(err) {
			_ = os.Rename(backupPath, m.dbPath)
			return rollback(fmt.Errorf("backup graph database: %w", err))
		}
		if err := os.Rename(parts.graphDir, graphPath); err != nil {
			if graphBackedUp {
				_ = os.Rename(graphBackupPath, graphPath)
			}
			_ = os.Rename(backupPath, m.dbPath)
			return rollback(fmt.Errorf("install graph snapshot: %w", err))
		}
		graphInstalled = true
		if err := syncDirectory(dir); err != nil {
			return rollback(err)
		}
		state.Phase = "graph-installed"
		if err := writeRestoreState(m.dbPath, state); err != nil {
			return rollback(err)
		}
	}
	if err := os.Rename(tempPath, m.dbPath); err != nil {
		if graphInstalled {
			_ = os.RemoveAll(graphPath)
		}
		if graphBackedUp {
			_ = os.Rename(graphBackupPath, graphPath)
		}
		_ = os.Rename(backupPath, m.dbPath)
		return rollback(fmt.Errorf("install snapshot: %w", err))
	}
	if err := syncDirectory(dir); err != nil {
		return rollback(err)
	}
	state.Phase = "sqlite-installed"
	if err := writeRestoreState(m.dbPath, state); err != nil {
		return rollback(err)
	}
	restored, err := openMaterializerPolicy(m.dbPath, m.readersN, m.managedProtocol, m.idempotencyWindow)
	if err == nil && (m.managedProtocol == "" || graphProtocol(m.managedProtocol)) {
		err = restored.validateRestoredSnapshot()
	}
	if err == nil {
		err = restored.configureGraphIndexes(m.graphNodePropertyIndexes, false)
	}
	if err != nil {
		if restored != nil {
			_ = restored.Close()
		}
		os.Remove(m.dbPath)
		if graphInstalled {
			_ = os.RemoveAll(graphPath)
		}
		if graphBackedUp {
			_ = os.Rename(graphBackupPath, graphPath)
		}
		_ = os.Rename(backupPath, m.dbPath)
		return rollback(fmt.Errorf("open restored snapshot: %w", err))
	}
	state.Phase = "committed"
	if err := writeRestoreState(m.dbPath, state); err != nil {
		_ = restored.Close()
		return rollback(fmt.Errorf("commit restore journal: %w", err))
	}
	if err := recoverRestore(m.dbPath); err != nil {
		_ = restored.Close()
		return rollback(fmt.Errorf("finalize restore: %w", err))
	}
	m.adopt(restored)
	return nil
}

func (m *Materializer) reopen() error {
	open := openWithProtocol
	if m.managedProtocol != "" {
		open = openMaterializerPolicy
	}
	reopened, err := open(m.dbPath, m.readersN, m.managedProtocol, m.idempotencyWindow)
	if err != nil {
		return err
	}
	if err := reopened.configureGraphIndexes(m.graphNodePropertyIndexes, false); err != nil {
		_ = reopened.Close()
		return err
	}
	m.adopt(reopened)
	return nil
}

// adopt requires m.mu's write lock and already-closed previous target handles.
// source must be a distinct temporary materializer exclusively owned by caller.
func (m *Materializer) adopt(source *Materializer) {
	source.stopSQLiteCheckpoints()
	m.receiptMu.Lock()
	oldTip := m.tip
	m.db, m.writer, m.readers, m.graph = source.db, source.writer, source.readers, source.graph
	m.kvRead, source.kvRead = source.kvRead, nil
	m.tip, m.stateTip, m.tipHash = source.tip, source.stateTip, source.tipHash
	m.recentSQLReceipts = source.recentSQLReceipts
	m.recentSQLResultBytes = source.recentSQLResultBytes
	m.sqlReceipts = source.sqlReceipts
	m.oldestReceiptSlot = source.oldestReceiptSlot
	m.sqliteGraphHistory = source.sqliteGraphHistory
	m.receiptMu.Unlock()
	m.sqlReceiptRetention = source.sqlReceiptRetention
	m.sqlRetentionPlan = sqlRetentionBarrierPlan{}
	if source.tip > oldTip {
		m.notifyTipWatchers(source.tip, nil)
	}
	m.graphNodePropertyIndexes = slices.Clone(source.graphNodePropertyIndexes)
	source.db, source.writer, source.readers, source.graph = nil, nil, nil, nil
	_ = source.Close()
}

// Tip returns the last applied slot.
