package materializer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/mrchypark/rhiza/internal/partitionread"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/safeapply"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
	"github.com/ncruces/go-sqlite3/ext/fts5"
)

const (
	MaxMutationResultBytes = 1 << 20
	maxSQLColumnCharge     = 32
	maxSQLStatementCharge  = 256
	maxSQLRowCharge        = 64
	maxSQLCellCharge       = 64

	notificationSubscriberLimit = 64
	notificationQueueDepth      = 1
	notificationDispatchDepth   = 64
	recentSQLReceiptLimit        = 4096
	maxRecentSQLResultCacheBytes = 64 << 20
	// ponytail: fixed-size epochs bound memory; saturation only adds SQLite fallbacks.
	sqlReceiptBloomBytes = 4 << 20
)

var (
	MaxSQLBytes            = 256 << 10
	MaxSQLStatements       = 64
	MaxSQLArgs             = 999
	MaxSQLResultColumns    = 2000
	MaxReturningRows       = 10_000
	MaxResultBytes         = 16 << 20
	MaxCellBytes           = 1 << 20
	MaxGraphReachableDepth = 64
	MaxGraphReachableEdges = 1_000_000
	// MaxGraphQueryWork matches LatticeDB's default per-query execution budget.
	// It does not bound parsing time or wall-clock duration.
	MaxGraphQueryWork       = 10_000_000
	MaxGraphPropertyIndexes = 64
)

const migrationTableDDL = `CREATE TABLE IF NOT EXISTS _rhiza_migrations (
	version INTEGER PRIMARY KEY CHECK(version > 0),
	name TEXT NOT NULL,
	checksum TEXT NOT NULL CHECK(length(checksum) = 64)
) STRICT`

// ErrClosed reports operations attempted after Materializer.Close.
var ErrClosed = errors.New("materializer is closed")

var errSQLPreconditionFailed = errors.New("SQL precondition failed")

// Materializer applies decided values to SQLite.
// Uses single writer, multiple readers pattern like Hiqlite.
type Materializer struct {
	db                       *sql.DB
	writer                   *sql.DB
	readers                  []*sql.DB
	kvRead                   *kvReadStatement
	applyMu                  sync.Mutex
	mu                       sync.RWMutex
	receiptMu                sync.RWMutex
	applying                 atomic.Bool
	tip                      uint64
	stateTip                 uint64
	tipHash                  [32]byte
	oldestReceiptSlot        uint64
	sqliteGraphHistory       GraphHistory
	dbPath                   string
	readersN                 int
	idempotencyWindow        uint64
	managedProtocol          string
	materializationPolicy    sqlpolicy.MaterializationPolicy
	commitUnknown            bool
	sqlReceiptRetention      sqlReceiptRetentionUsage
	sqlRetentionPlan         sqlRetentionBarrierPlan
	afterApplyCommitError    func() error
	recentSQLReceipts        map[string]storedReceipt
	recentSQLResultBytes     int
	pendingSQLReceipts       []pendingSQLReceipt
	pendingSQLResultBytes    int
	sqlReceipts              sqlReceiptBloom
	graph                    *graphState
	graphNodePropertyIndexes []types.GraphNodePropertyIndex
	notifyMu                 sync.Mutex
	nextSub                  uint64
	subs                     map[uint64]notificationSubscription
	tipSubs                  map[uint64]tipWatcher
	tableWatchers            atomic.Int64
	activeChangedTables      map[string]struct{}
	notifyQueue              chan pendingNotification
	notifyStop               chan struct{}
	notifyStopOnce           sync.Once
	notifyWG                 sync.WaitGroup
	notifyDrops              atomic.Uint64
	walCheckpointStop        chan struct{}
	walCheckpointOnce        sync.Once
	walCheckpointWG          sync.WaitGroup
	walCheckpointIO          sync.WaitGroup
	snapshotPins             sync.WaitGroup
	managedSchemaVersion     atomic.Int64 // 0 means unvalidated; >0 is last validated PRAGMA schema_version
}

type notificationSubscription struct {
	topic string
	ch    chan []byte
}

type tipWatcher struct {
	ch     chan uint64
	tables map[string]struct{}
}

type snapshotParts struct {
	sqlitePath string
	graphDir   string
	cleanup    func()
}

type restoreState struct {
	Phase            string `json:"phase"`
	InstallGraph     bool   `json:"install_graph"`
	GraphHadOriginal bool   `json:"graph_had_original"`
}

type CheckpointRole string

const (
	CheckpointSQLite    CheckpointRole = "sqlite"
	CheckpointGraphData CheckpointRole = "graph-data"
)

type CheckpointFile struct {
	Role           CheckpointRole
	Path           string
	ExpectedLength uint64
	ExpectedSHA256 string
}

type sqliteSnapshot struct {
	conn    *sql.Conn
	tx      *sql.Tx
	index   uint64
	release func()
	relay   *snapshotRelay
}

// Open opens or creates a materializer.
func Open(dbPath string, readerCount int, idempotencyWindow ...uint64) (*Materializer, error) {
	return openWithProtocol(dbPath, readerCount, "", idempotencyWindow...)
}

func openWithProtocol(dbPath string, readerCount int, protocol string, idempotencyWindow ...uint64) (*Materializer, error) {
	if protocol != "" && protocol != types.ManagedApplicationProtocolSQLKV && !originalsProtocol(protocol) {
		return nil, fmt.Errorf("unsupported managed application protocol")
	}
	// SQLite receives this path as a file: URL, where a relative path lands in the
	// authority part and resolves against the filesystem root. Resolve it first so
	// a relative data directory stays where the caller's working directory is.
	absolute, err := filepath.Abs(dbPath)
	if err != nil {
		return nil, fmt.Errorf("resolve database path: %w", err)
	}
	dbPath = absolute
	if graphProtocol(protocol) {
		if err := ValidateCleanRestoreState(dbPath); err != nil {
			return nil, err
		}
	}
	if protocol != "" && !graphProtocol(protocol) {
		if err := validateManagedArtifacts(dbPath); err != nil {
			return nil, err
		}
	}
	if _, err := os.Stat(dbPath); err == nil {
		if err := sqlpolicy.CheckFileForPolicy(context.Background(), dbPath, policyForProtocol(protocol)); err != nil {
			return nil, err
		}
		if err := checkManagedPolicyFile(context.Background(), dbPath, protocol, idempotencyWindow...); err != nil {
			return nil, err
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	if _, err := os.Lstat(localRestoreJournalPath(dbPath)); err == nil {
		return nil, fmt.Errorf("Local restore journal requires exact validated WAL-base recovery")
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	if err := recoverRestore(dbPath); err != nil {
		return nil, fmt.Errorf("recover interrupted restore: %w", err)
	}
	return openMaterializerPolicy(dbPath, readerCount, protocol, idempotencyWindow...)
}

// ValidateCleanRestoreState is a read-only Local startup guard. Restore
// journals do not identify the exact certified checkpoint root, so Local
// startup preserves and refuses interrupted restore state instead of allowing
// Open to roll it forward or back after WAL repair has begun.
func ValidateCleanRestoreState(dbPath string) error {
	absolute, err := filepath.Abs(dbPath)
	if err != nil {
		return err
	}
	for _, path := range []string{restoreStatePath(absolute), absolute + ".restore-backup", filepath.Join(filepath.Dir(absolute), "latticedb.restore-backup")} {
		if _, err := os.Lstat(path); err == nil {
			return fmt.Errorf("Local startup found interrupted materializer restore state at %s; preserve it for exact-root recovery", path)
		} else if !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

// ConfigureLocalGraphNodePropertyIndexes declares node-local derived indexes.
// The declaration is retained and reconciled after materializer replacement.
func (m *Materializer) ConfigureLocalGraphNodePropertyIndexes(indexes []types.GraphNodePropertyIndex) error {
	return m.configureGraphIndexes(indexes, true)
}

func (m *Materializer) configureGraphIndexes(indexes []types.GraphNodePropertyIndex, allowGenesis bool) error {
	if m.managedProtocol != "" {
		if err := types.ValidateManagedGraphIndexes(m.managedProtocol, indexes); err != nil {
			return err
		}
		if !graphProtocol(m.managedProtocol) {
			return nil
		}
		// The managed binding covers the original order and multiplicity.
		indexes = slices.Clone(indexes)
	} else {
		var err error
		indexes, err = ValidateLocalGraphNodePropertyIndexes(indexes)
		if err != nil {
			return err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if graphProtocol(m.managedProtocol) {
		if err := m.bindManagedGraphIndexes(indexes, allowGenesis); err != nil {
			return err
		}
	}
	if err := ensureGraphNodePropertyIndexes(m.graph, indexes); err != nil {
		return err
	}
	m.graphNodePropertyIndexes = indexes
	return nil
}

// ValidateLocalGraphNodePropertyIndexes validates and canonicalizes the
// configured derived-index policy without opening or mutating materializer
// files. Duplicate declarations are harmless and collapse to one entry.
func ValidateLocalGraphNodePropertyIndexes(indexes []types.GraphNodePropertyIndex) ([]types.GraphNodePropertyIndex, error) {
	if len(indexes) > MaxGraphPropertyIndexes {
		return nil, fmt.Errorf("at most %d local graph property indexes are allowed", MaxGraphPropertyIndexes)
	}
	deduped := make([]types.GraphNodePropertyIndex, 0, len(indexes))
	seen := make(map[types.GraphNodePropertyIndex]struct{}, len(indexes))
	for _, index := range indexes {
		if index.Label == "" || index.Property == "" {
			return nil, fmt.Errorf("graph index label and property are required")
		}
		if !utf8.ValidString(index.Label) || !utf8.ValidString(index.Property) {
			return nil, fmt.Errorf("graph index label and property must be valid UTF-8")
		}
		if index.RangeProperty != "" {
			if !utf8.ValidString(index.RangeProperty) || index.RangeProperty == index.Property {
				return nil, fmt.Errorf("graph composite index requires a distinct valid UTF-8 range property")
			}
		}
		if _, ok := seen[index]; ok {
			continue
		}
		seen[index] = struct{}{}
		deduped = append(deduped, index)
	}
	return deduped, nil
}

func openMaterializer(dbPath string, readerCount int, idempotencyWindow ...uint64) (*Materializer, error) {
	return openMaterializerPolicy(dbPath, readerCount, "", idempotencyWindow...)
}

func openMaterializerPolicy(dbPath string, readerCount int, protocol string, idempotencyWindow ...uint64) (*Materializer, error) {
	if readerCount < 1 {
		return nil, fmt.Errorf("reader count must be positive")
	}
	window := uint64(types.DefaultIdempotencyWindowSlots)
	if len(idempotencyWindow) != 0 {
		window = idempotencyWindow[0]
	}
	if window < 1024 || window > 1_048_576 {
		return nil, fmt.Errorf("idempotency window must be between 1024 and 1048576 slots")
	}
	existing := false
	if _, err := os.Stat(dbPath); err == nil {
		existing = true
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("stat database: %w", err)
	}
	fileURL := (&url.URL{Scheme: "file", Path: filepath.ToSlash(dbPath)}).String()
	if existing {
		if err := sqlpolicy.CheckFileForPolicy(context.Background(), dbPath, policyForProtocol(protocol)); err != nil {
			return nil, err
		}
		if err := checkManagedPolicyFile(context.Background(), dbPath, protocol, window); err != nil {
			return nil, err
		}
	}
	if protocol != "" {
		if graphProtocol(protocol) {
			if existing {
				if _, _, err := inspectApplicationFile(context.Background(), dbPath, window, protocol); err != nil {
					return nil, fmt.Errorf("validate stored graph SQL projection: %w", err)
				}
			}
		} else {
			if err := validateManagedGraphAbsence(dbPath); err != nil {
				return nil, err
			}
			if existing {
				if _, _, err := inspectApplicationFile(context.Background(), dbPath, window, protocol); err != nil {
					return nil, fmt.Errorf("validate stored mixed application: %w", err)
				}
			}
		}
	}
	// Check an existing graph policy before opening SQLite with a writer or
	// opening LatticeDB writable. Old graph state is incompatible, not migrated.
	if protocol == "" {
		if err := ValidateLocalGraphStorage(filepath.Join(filepath.Dir(dbPath), "latticedb", "graph.ltdb"), true); err != nil {
			return nil, fmt.Errorf("incompatible graph materialization: %w", err)
		}
	}
	// QLog is the durable source of truth; SQLite is replayable materialized
	// state, so NORMAL avoids a redundant per-command durability barrier.
	writerDSN := fileURL + "?_pragma=journal_mode(wal)&_pragma=synchronous(normal)&_pragma=wal_autocheckpoint(0)&_pragma=busy_timeout(5000)"
	readerDSN := fileURL + "?mode=ro&_pragma=busy_timeout(5000)"
	if protocol == "" {
		// Match explicit BEGIN for the prepared snapshot path. The driver
		// otherwise defaults BeginTx to IMMEDIATE even on a mode=ro file.
		readerDSN += "&_txlock=deferred"
	}

	// Open main database for metadata
	db, err := openSQLite(writerDSN, false)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}

	// Open writer connection (single)
	writer, err := openSQLite(writerDSN, true)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("open writer: %w", err)
	}
	writer.SetMaxOpenConns(1)

	// database/sql already provides the reader pool; one handle avoids opening
	// N independent pools while only ever selecting readers[0].
	reader, err := openSQLite(readerDSN, false)
	if err != nil {
		db.Close()
		writer.Close()
		return nil, fmt.Errorf("open reader: %w", err)
	}
	reader.SetMaxOpenConns(readerCount)
	reader.SetMaxIdleConns(readerCount)
	readers := []*sql.DB{reader}

	m := &Materializer{
		db:                    db,
		writer:                writer,
		readers:               readers,
		dbPath:                dbPath,
		readersN:              readerCount,
		idempotencyWindow:     window,
		managedProtocol:       protocol,
		materializationPolicy: policyForProtocol(protocol),
		recentSQLReceipts:     make(map[string]storedReceipt),
		subs:                  make(map[uint64]notificationSubscription),
		tipSubs:               make(map[uint64]tipWatcher),
		notifyQueue:           make(chan pendingNotification, notificationDispatchDepth),
		notifyStop:            make(chan struct{}),
		walCheckpointStop:     make(chan struct{}),
	}
	m.notifyWG.Add(1)
	go m.runNotifications()

	// Initialize schema
	if err := m.initSchema(); err != nil {
		m.Close()
		return nil, fmt.Errorf("init schema: %w", err)
	}
	if err := m.loadTip(existing); err != nil {
		m.Close()
		return nil, fmt.Errorf("load applied slot: %w", err)
	}
	if err := m.loadSQLReceiptRetention(); err != nil {
		m.Close()
		return nil, fmt.Errorf("load SQL receipt retention: %w", err)
	}
	if err := m.loadSQLReceiptBloom(); err != nil {
		m.Close()
		return nil, fmt.Errorf("load SQL receipts: %w", err)
	}
	if protocol == "" {
		stmt, err := reader.Prepare(kvGetAtSQL)
		if err != nil {
			m.Close()
			return nil, fmt.Errorf("prepare KV snapshot read: %w", err)
		}
		receipt, err := reader.Prepare(receiptQuery())
		if err != nil {
			_ = stmt.Close()
			m.Close()
			return nil, fmt.Errorf("prepare KV receipt read: %w", err)
		}
		slot, err := reader.Prepare(snapshotSlotSQL)
		if err != nil {
			_ = receipt.Close()
			_ = stmt.Close()
			m.Close()
			return nil, fmt.Errorf("prepare SQL snapshot slot: %w", err)
		}
		m.kvRead = &kvReadStatement{stmt: stmt, receipt: receipt, slot: slot}
		m.kvRead.refs.Store(1)
	}
	if protocol == "" || graphProtocol(protocol) {
		graph, err := openGraphForPolicy(filepath.Join(filepath.Dir(dbPath), "latticedb"), m.tip, window, graphProtocol(protocol))
		if err != nil {
			m.Close()
			return nil, fmt.Errorf("open graph materializer: %w", err)
		}
		m.graph = graph
		if graphProtocol(protocol) {
			if err := m.validateGraphHistoryLocked(context.Background(), false); err != nil {
				m.Close()
				return nil, err
			}
			history, err := sqliteGraphHistory(context.Background(), m.writer)
			if err != nil {
				m.Close()
				return nil, err
			}
			m.sqliteGraphHistory = history
		}
	}
	m.walCheckpointWG.Add(1)
	go m.runSQLiteCheckpoints()

	return m, nil
}

func openSQLite(dsn string, writer bool) (*sql.DB, error) {
	readOnly := strings.Contains(dsn, "mode=ro")
	init := func(conn *sqlite3.Conn) error {
		if err := fts5.Register(conn); err != nil {
			return err
		}
		conn.Limit(sqlite3.LIMIT_SQL_LENGTH, MaxSQLBytes)
		conn.Limit(sqlite3.LIMIT_LENGTH, 16<<20)
		conn.Limit(sqlite3.LIMIT_VARIABLE_NUMBER, MaxSQLArgs)
		// SQLite also applies this limit to schema columns and ORDER BY terms.
		conn.Limit(sqlite3.LIMIT_COLUMN, MaxSQLResultColumns)
		if conn.Limit(sqlite3.LIMIT_COLUMN, -1) != MaxSQLResultColumns {
			return fmt.Errorf("SQLite does not support %d result columns", MaxSQLResultColumns)
		}
		if _, err := conn.Config(sqlite3.DBCONFIG_DEFENSIVE, true); err != nil {
			return err
		}
		if writer {
			// The authorizer below never sees a function that is only resolved
			// when a column DEFAULT is applied, so such a write was certified and
			// then materialized a different durable value on a voter whose writer
			// connection a restart had recreated (issue #152). Replacing the
			// functions themselves also rejects those scalar-function evaluations
			// the authorizer cannot observe. Name-based restrictions also cover
			// fixed-input date/time defaults, not just clock-dependent arguments.
			return denySQLFunctions(conn)
		}
		return setSQLAuthorizer(conn, writer, readOnly, false)
	}
	if writer {
		return openRollbackWitnessSQLite(dsn, init)
	}
	return sqlite3driver.Open(dsn, init)
}

// sqlFunctionDenylist holds functions a replicated write must not use. The
// clock and randomness entries read the host, and the three connection-local
// entries return counters owned by the writer connection, so a voter whose
// writer connection a restart had recreated would materialize a different
// durable value for the same certified command (issue #152).
var sqlFunctionDenylist = []string{
	"random", "randomblob", "now", "current_time", "current_date", "current_timestamp",
	"date", "time", "datetime", "julianday", "unixepoch", "strftime", "timediff",
	"load_extension", "changes", "total_changes", "last_insert_rowid",
}

func nondeterministicSQLFunction(name string) bool {
	return slices.Contains(sqlFunctionDenylist, strings.ToLower(name))
}

// denySQLFunctions replaces every denylisted function with one that fails, so
// the write fails instead of storing a value that is not reproducible from the
// certified log. Any arity is accepted because the caller never supplies a
// valid result.
func denySQLFunctions(conn *sqlite3.Conn) error {
	for _, name := range sqlFunctionDenylist {
		if err := conn.CreateFunction(name, -1, 0, func(ctx sqlite3.Context, _ ...sqlite3.Value) {
			ctx.ResultError(fmt.Errorf("function %s is not reproducible on the replicated write API", name))
		}); err != nil {
			return fmt.Errorf("deny SQL function %s: %w", name, err)
		}
	}
	return nil
}

func (m *Materializer) loadTip(existing bool) error {
	var value string
	err := m.writer.QueryRow(`SELECT value FROM _rhiza_meta WHERE key = 'applied_slot'`).Scan(&value)
	if err == sql.ErrNoRows {
		if existing {
			return fmt.Errorf("existing database has no applied slot; rebuild it from the decision log")
		}
		zeroHash := hex.EncodeToString(make([]byte, sha256.Size))
		query := `INSERT INTO _rhiza_meta(key, value) VALUES ('sql_execution_policy', ?), ('sql_idempotency_window', ?), ('sql_receipt_result_bytes', '0'), ('sql_receipt_count', '0'), ('applied_slot', '0'), ('state_slot', '0'), ('applied_hash', ?)`
		args := []any{strconv.Itoa(int(m.materializationPolicy)), strconv.FormatUint(m.idempotencyWindow, 10), zeroHash}
		if m.managedProtocol != "" {
			query += `, ('managed_application_protocol', ?), ('managed_application_policy', ?)`
			args = append(args, m.managedProtocol, managedApplicationPolicy)
		}
		if originalsPolicy(m.materializationPolicy) {
			query += `, ('request_original_bytes','0')`
		}
		if graphProtocol(m.managedProtocol) {
			query += `, ('last_graph_slot','0'), ('graph_history_hash',?)`
			args = append(args, zeroHash)
		}
		if _, err := m.writer.Exec(query, args...); err != nil {
			return err
		}
		value = "0"
		err = nil
	}
	if err != nil {
		return err
	}
	tip, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return err
	}
	m.tip = tip
	var stateValue string
	if err := m.writer.QueryRow(`SELECT value FROM _rhiza_meta WHERE key = 'state_slot'`).Scan(&stateValue); err != nil {
		return fmt.Errorf("load state slot: %w", err)
	}
	m.stateTip, err = strconv.ParseUint(stateValue, 10, 64)
	if err != nil || m.stateTip > m.tip {
		return fmt.Errorf("invalid state slot")
	}
	var hashValue string
	if err := m.writer.QueryRow(`SELECT value FROM _rhiza_meta WHERE key = 'applied_hash'`).Scan(&hashValue); err != nil {
		return err
	}
	decoded, err := hex.DecodeString(hashValue)
	if err != nil || len(decoded) != sha256.Size {
		return fmt.Errorf("invalid applied hash")
	}
	copy(m.tipHash[:], decoded)
	return nil
}

// ValidateTip checks that materialized state agrees with the recovered log.
func (m *Materializer) ValidateTip(slot uint64, value []byte) error {
	if err := m.validateExecutionPolicy(value); err != nil {
		return err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.sqlReceiptReadLocked(); err != nil {
		return err
	}
	if m.tip != slot {
		return fmt.Errorf("materialized tip %d does not match recovered tip %d", m.tip, slot)
	}
	if sha256.Sum256(value) != m.tipHash {
		return fmt.Errorf("materialized slot %d hash conflicts with recovered decision", slot)
	}
	return nil
}

// initSchema creates the metadata table.
func (m *Materializer) initSchema() error {
	_, err := m.db.Exec(`
		CREATE TABLE IF NOT EXISTS _rhiza_meta (
			key TEXT PRIMARY KEY,
			value TEXT
		);
		CREATE TABLE IF NOT EXISTS _rhiza_kv (
			key TEXT PRIMARY KEY,
			value BLOB NOT NULL,
			expires_at_unix_ms INTEGER NOT NULL DEFAULT 0
		);
		CREATE INDEX IF NOT EXISTS _rhiza_kv_expiry
		ON _rhiza_kv(expires_at_unix_ms) WHERE expires_at_unix_ms > 0;
		CREATE TABLE IF NOT EXISTS _rhiza_idempotency (
			kind INTEGER NOT NULL,
			request_id BLOB NOT NULL,
			fingerprint BLOB NOT NULL CHECK(length(fingerprint) = 32),
			commit_slot INTEGER NOT NULL,
			status TEXT NOT NULL,
			error_code TEXT NOT NULL,
			rows_affected INTEGER NOT NULL,
			last_insert_id INTEGER NOT NULL,
			applied INTEGER NOT NULL,
			sql_result BLOB NOT NULL DEFAULT X'',
			PRIMARY KEY(kind, request_id)
		) WITHOUT ROWID;
		CREATE INDEX IF NOT EXISTS _rhiza_idempotency_slot ON _rhiza_idempotency(commit_slot);
		`)
	if err != nil {
		return err
	}
	var hasSQLResult int
	if err := m.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('_rhiza_idempotency') WHERE name = 'sql_result'`).Scan(&hasSQLResult); err != nil {
		return err
	}
	if hasSQLResult == 0 {
		if _, err := m.db.Exec(`ALTER TABLE _rhiza_idempotency ADD COLUMN sql_result BLOB NOT NULL DEFAULT X''`); err != nil {
			return err
		}
	}
	if _, err := m.db.Exec(migrationTableDDL); err != nil {
		return err
	}
	if err := validateMigrationTable(m.db); err != nil {
		return err
	}
	var incompatible int
	if err := m.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('_rhiza_requests','_rhiza_kv_requests','_rhiza_notify_requests')`).Scan(&incompatible); err != nil {
		return err
	}
	if incompatible != 0 {
		return fmt.Errorf("incompatible idempotency schema; rebuild from the certified log")
	}
	if originalsPolicy(m.materializationPolicy) {
		_, err = m.db.Exec(requestOriginalDDL)
		return err
	}
	return nil
}

func validateMigrationTable(db *sql.DB) error {
	var schema string
	if err := db.QueryRow(`SELECT sql FROM sqlite_master WHERE type='table' AND name='_rhiza_migrations'`).Scan(&schema); err != nil {
		return err
	}
	wantSchema := `CREATE TABLE _rhiza_migrations ( version INTEGER PRIMARY KEY CHECK(version > 0), name TEXT NOT NULL, checksum TEXT NOT NULL CHECK(length(checksum) = 64) ) STRICT`
	if strings.Join(strings.Fields(schema), " ") != wantSchema {
		return fmt.Errorf("incompatible _rhiza_migrations schema")
	}
	rows, err := db.Query(`PRAGMA table_info('_rhiza_migrations')`)
	if err != nil {
		return err
	}
	defer rows.Close()
	type column struct {
		name, kind       string
		notNull, primary int
	}
	var got []column
	for rows.Next() {
		var cid int
		var item column
		var defaultValue any
		if err := rows.Scan(&cid, &item.name, &item.kind, &item.notNull, &defaultValue, &item.primary); err != nil {
			return err
		}
		got = append(got, item)
	}
	want := []column{{"version", "INTEGER", 0, 1}, {"name", "TEXT", 1, 0}, {"checksum", "TEXT", 1, 0}}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(got) != len(want) {
		return fmt.Errorf("incompatible _rhiza_migrations schema")
	}
	for i := range want {
		if got[i] != want[i] {
			return fmt.Errorf("incompatible _rhiza_migrations schema")
		}
	}
	return nil
}

type storedReceipt struct {
	fingerprint  [32]byte
	receipt      types.MutationReceipt
	sqlResult    types.SQLCommandResult
	hasSQLResult bool
	resultBytes  int
}

type sqlReceiptBloomEpoch struct {
	epoch uint64
	valid bool
	bits  []byte
}

type sqlReceiptBloom struct {
	epochs [2]sqlReceiptBloomEpoch
	window uint64
}

func (b *sqlReceiptBloom) add(requestID string, slot uint64) {
	epoch := slot / b.window
	filter := &b.epochs[epoch%uint64(len(b.epochs))]
	if !filter.valid || filter.epoch != epoch {
		if filter.bits == nil {
			filter.bits = make([]byte, sqlReceiptBloomBytes)
		} else {
			clear(filter.bits)
		}
		filter.epoch, filter.valid = epoch, true
	}
	hash := sha256.Sum256([]byte(requestID))
	for i := range 3 {
		bit := bloomBit(hash, i)
		filter.bits[bit>>3] |= 1 << (bit & 7)
	}
}

func (b *sqlReceiptBloom) mightContain(requestID string, tip uint64) bool {
	epoch := tip / b.window
	hash := sha256.Sum256([]byte(requestID))
	for i := range b.epochs {
		filter := &b.epochs[i]
		if !filter.valid || filter.epoch > epoch || epoch-filter.epoch > 1 {
			continue
		}
		found := true
		for j := range 3 {
			bit := bloomBit(hash, j)
			if filter.bits[bit>>3]&(1<<(bit&7)) == 0 {
				found = false
				break
			}
		}
		if found {
			return true
		}
	}
	return false
}

func bloomBit(hash [32]byte, index int) uint32 {
	offset := index * 4
	value := uint32(hash[offset]) | uint32(hash[offset+1])<<8 | uint32(hash[offset+2])<<16 | uint32(hash[offset+3])<<24
	return value & (sqlReceiptBloomBytes*8 - 1)
}

func (m *Materializer) loadSQLReceiptBloom() error {
	m.sqlReceipts.window = m.idempotencyWindow
	floor := uint64(0)
	if m.tip >= m.idempotencyWindow {
		floor = m.tip - m.idempotencyWindow + 1
	}
	rows, err := m.db.Query(`SELECT request_id, commit_slot FROM _rhiza_idempotency WHERE kind = ? AND commit_slot >= ?`, types.MutationSQL, floor)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var requestID string
		var slot uint64
		if err := rows.Scan(&requestID, &slot); err != nil {
			return err
		}
		m.sqlReceipts.add(requestID, slot)
	}
	return rows.Err()
}

func scanReceipt(scanner interface{ Scan(...any) error }, window uint64) (storedReceipt, error) {
	var record storedReceipt
	var fingerprint []byte
	var encodedResult []byte
	var applied int
	err := scanner.Scan(&fingerprint, &record.receipt.Slot, &record.receipt.Status, &record.receipt.ErrorCode, &record.receipt.RowsAffected, &record.receipt.LastInsertID, &applied, &encodedResult)
	if err != nil {
		return storedReceipt{}, err
	}
	if len(fingerprint) != sha256.Size {
		return storedReceipt{}, fmt.Errorf("invalid idempotency fingerprint")
	}
	copy(record.fingerprint[:], fingerprint)
	record.receipt.Applied = applied != 0
	record.receipt.RetryThroughSlot = record.receipt.Slot + window - 1
	if len(encodedResult) != 0 {
		var err error
		record.sqlResult, err = decodeSQLResult(encodedResult)
		if err != nil {
			return storedReceipt{}, fmt.Errorf("decode SQL result: %w", err)
		}
	}
	return record, nil
}

func receiptQuery() string {
	return `SELECT fingerprint, commit_slot, status, error_code, rows_affected, last_insert_id, applied, sql_result FROM _rhiza_idempotency WHERE kind = ? AND request_id = ?`
}

// sqlReceiptReadUnderReceiptLock checks uncertainty state while m.receiptMu is held.
func (m *Materializer) sqlReceiptReadUnderReceiptLock() error {
	if graphProtocol(m.managedProtocol) {
		if m.commitUnknown {
			return ErrGraphCommitUnknown
		}
		g := m.graph
		if g == nil || g.db == nil {
			return errGraphNotOpen
		}
		g.mu.RLock()
		defer g.mu.RUnlock()
		return m.graphReadableUnderReceiptLock(g)
	}
	if m.commitUnknown {
		return ErrGraphCommitUnknown
	}
	if m.graph == nil {
		return nil
	}
	m.graph.mu.RLock()
	defer m.graph.mu.RUnlock()
	if m.graph.commitUnknown {
		return ErrGraphCommitUnknown
	}
	return nil
}

// sqlReceiptReadLocked checks the uncertainty state while m.mu is held.
func (m *Materializer) sqlReceiptReadLocked() error {
	if graphProtocol(m.managedProtocol) {
		return m.graphReadableLocked()
	}
	if m.commitUnknown {
		return ErrGraphCommitUnknown
	}
	if m.graph == nil {
		return nil
	}
	m.graph.mu.RLock()
	defer m.graph.mu.RUnlock()
	if m.graph.commitUnknown {
		return ErrGraphCommitUnknown
	}
	return nil
}

func (m *Materializer) MutationReceipt(ctx context.Context, kind types.MutationKind, requestID string) (types.MutationReceipt, bool, error) {
	if kind == types.MutationGraph && graphProtocol(m.managedProtocol) {
		return m.GraphMutationReceipt(ctx, requestID)
	}
	if kind == types.MutationSQL || m.managedProtocol != "" && kind != types.MutationGraph {
		m.receiptMu.RLock()
		defer m.receiptMu.RUnlock()
		if err := m.sqlReceiptReadUnderReceiptLock(); err != nil {
			return types.MutationReceipt{}, false, err
		}
		if len(m.readers) == 0 || m.readers[0] == nil {
			return types.MutationReceipt{}, false, sql.ErrConnDone
		}
		record, err := scanReceipt(m.readers[0].QueryRowContext(ctx, receiptQuery(), kind, requestID), m.idempotencyWindow)
		if err == sql.ErrNoRows {
			return types.MutationReceipt{}, false, nil
		}
		if err != nil {
			return types.MutationReceipt{}, false, err
		}
		if m.tip > record.receipt.RetryThroughSlot {
			return types.MutationReceipt{}, false, nil
		}
		return record.receipt, true, nil
	}
	reader, err := m.reader()
	if err != nil {
		return types.MutationReceipt{}, false, err
	}
	record, err := scanReceipt(reader.QueryRowContext(ctx, receiptQuery(), kind, requestID), m.idempotencyWindow)
	if err == sql.ErrNoRows {
		return types.MutationReceipt{}, false, nil
	}
	if err != nil {
		return types.MutationReceipt{}, false, err
	}
	if m.Tip() > record.receipt.RetryThroughSlot {
		return types.MutationReceipt{}, false, nil
	}
	return record.receipt, true, nil
}

func (m *Materializer) requestMatches(ctx context.Context, kind types.MutationKind, requestID string, fingerprint [32]byte) (bool, bool, error) {
	if kind == types.MutationSQL || m.managedProtocol != "" && kind != types.MutationGraph {
		m.receiptMu.RLock()
		defer m.receiptMu.RUnlock()
		if err := m.sqlReceiptReadUnderReceiptLock(); err != nil {
			return false, false, err
		}
		if len(m.readers) == 0 || m.readers[0] == nil {
			return false, false, sql.ErrConnDone
		}
		record, err := scanReceipt(m.readers[0].QueryRowContext(ctx, receiptQuery(), kind, requestID), m.idempotencyWindow)
		if err == sql.ErrNoRows {
			return true, false, nil
		}
		if err != nil {
			return false, false, err
		}
		if m.tip > record.receipt.RetryThroughSlot {
			return true, false, nil
		}
		return record.fingerprint == fingerprint, true, nil
	}
	_, found, matches, err := m.requestStatus(ctx, kind, requestID, fingerprint)
	return matches, found, err
}

func (m *Materializer) readRequestReceipt(ctx context.Context, kind types.MutationKind, requestID string) (storedReceipt, error) {
	if kind == types.MutationKV && m.managedProtocol == "" {
		read := m.borrowKVRead()
		if read == nil {
			return storedReceipt{}, sql.ErrConnDone
		}
		defer read.release()
		return scanReceipt(read.receipt.QueryRowContext(ctx, kind, requestID), m.idempotencyWindow)
	}
	reader, err := m.reader()
	if err != nil {
		return storedReceipt{}, err
	}
	return scanReceipt(reader.QueryRowContext(ctx, receiptQuery(), kind, requestID), m.idempotencyWindow)
}

// requestStatus returns the retained receipt and fingerprint match from one lookup.
func (m *Materializer) requestStatus(ctx context.Context, kind types.MutationKind, requestID string, fingerprint [32]byte) (types.MutationReceipt, bool, bool, error) {
	record, err := m.readRequestReceipt(ctx, kind, requestID)
	if err == sql.ErrNoRows {
		return types.MutationReceipt{}, false, true, nil
	}
	if err != nil {
		return types.MutationReceipt{}, false, false, err
	}
	if m.Tip() > record.receipt.RetryThroughSlot {
		return types.MutationReceipt{}, false, true, nil
	}
	return record.receipt, true, record.fingerprint == fingerprint, nil
}

func (m *Materializer) receiptInTx(ctx context.Context, tx *sql.Tx, kind types.MutationKind, requestID string) (storedReceipt, bool, error) {
	record, err := scanReceipt(tx.QueryRowContext(ctx, receiptQuery(), kind, requestID), m.idempotencyWindow)
	if err == sql.ErrNoRows {
		return storedReceipt{}, false, nil
	}
	return record, err == nil, err
}

const insertMutationReceipt = "INSERT INTO _rhiza_idempotency(kind, request_id, fingerprint, commit_slot, status, error_code, rows_affected, last_insert_id, applied, sql_result) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, X'')"

func insertReceipt(ctx context.Context, tx *sql.Tx, kind types.MutationKind, requestID string, fingerprint [32]byte, receipt types.MutationReceipt) error {
	_, err := tx.ExecContext(ctx, insertMutationReceipt, kind, requestID, fingerprint[:], receipt.Slot, receipt.Status, receipt.ErrorCode, receipt.RowsAffected, receipt.LastInsertID, receipt.Applied)
	return err
}

func encodeSQLResult(result types.SQLCommandResult) ([]byte, error) {
	if len(result.Statements) == 0 {
		if result.Error != "" {
			return nil, fmt.Errorf("SQL result error without statements")
		}
		// sql_result is NOT NULL; an empty result must bind an empty blob, not NULL.
		return []byte{}, nil
	}
	if len(result.Statements) > MaxSQLStatements {
		return nil, fmt.Errorf("invalid statement count")
	}
	var encoded bytes.Buffer
	encoded.WriteString("RSQL")
	writeUint32(&encoded, uint32(len(result.Statements)))
	for _, statement := range result.Statements {
		if len(statement.Columns) > MaxSQLResultColumns {
			return nil, fmt.Errorf("invalid column count")
		}
		if len(statement.Rows) > MaxReturningRows {
			return nil, fmt.Errorf("invalid row count")
		}
		writeInt64(&encoded, statement.RowsAffected)
		writeInt64(&encoded, statement.LastInsertID)
		writeUint32(&encoded, uint32(len(statement.Columns)))
		for _, column := range statement.Columns {
			if err := writeBytes(&encoded, []byte(column)); err != nil {
				return nil, err
			}
		}
		writeUint32(&encoded, uint32(len(statement.Rows)))
		for _, row := range statement.Rows {
			if len(row) != len(statement.Columns) {
				return nil, fmt.Errorf("invalid cell count")
			}
			writeUint32(&encoded, uint32(len(row)))
			for _, value := range row {
				if err := writeSQLValue(&encoded, value); err != nil {
					return nil, err
				}
			}
		}
	}
	if err := writeBytes(&encoded, []byte(result.Error)); err != nil {
		return nil, err
	}
	return encoded.Bytes(), nil
}

func writeUint32(dst *bytes.Buffer, value uint32) { _ = binary.Write(dst, binary.BigEndian, value) }
func writeInt64(dst *bytes.Buffer, value int64)   { _ = binary.Write(dst, binary.BigEndian, value) }
func writeBytes(dst *bytes.Buffer, value []byte) error {
	limit := maxMutationResultBytes()
	if len(value) > limit-4 || dst.Len() > limit-4-len(value) {
		return fmt.Errorf("stored SQL result exceeds %d bytes", limit)
	}
	writeUint32(dst, uint32(len(value)))
	dst.Write(value)
	return nil
}

func writeSQLValue(dst *bytes.Buffer, value any) error {
	switch value := value.(type) {
	case nil:
		dst.WriteByte(0)
	case int64:
		dst.WriteByte(1)
		writeInt64(dst, value)
	case float64:
		dst.WriteByte(2)
		writeInt64(dst, int64(math.Float64bits(value)))
	case string:
		dst.WriteByte(3)
		return writeBytes(dst, []byte(value))
	case []byte:
		dst.WriteByte(4)
		return writeBytes(dst, value)
	default:
		return fmt.Errorf("unsupported SQL result type %T", value)
	}
	if dst.Len() > MaxMutationResultBytes {
		return fmt.Errorf("stored SQL result exceeds %d bytes", MaxMutationResultBytes)
	}
	return nil
}

func decodeSQLResult(encoded []byte) (types.SQLCommandResult, error) {
	if len(encoded) > MaxMutationResultBytes {
		return types.SQLCommandResult{}, fmt.Errorf("stored SQL result exceeds %d bytes", MaxMutationResultBytes)
	}
	reader := bytes.NewReader(encoded)
	magic := make([]byte, 4)
	if _, err := io.ReadFull(reader, magic); err != nil || string(magic) != "RSQL" {
		return types.SQLCommandResult{}, fmt.Errorf("invalid result encoding")
	}
	count, err := readUint32(reader)
	if err != nil || count > uint32(MaxSQLStatements) {
		return types.SQLCommandResult{}, fmt.Errorf("invalid statement count")
	}
	budget := MaxResultBytes - int(count)*maxSQLStatementCharge
	result := types.SQLCommandResult{Statements: make([]types.SQLStatementResult, count)}
	for i := range result.Statements {
		statement := &result.Statements[i]
		if statement.RowsAffected, err = readInt64(reader); err != nil {
			return types.SQLCommandResult{}, err
		}
		if statement.LastInsertID, err = readInt64(reader); err != nil {
			return types.SQLCommandResult{}, err
		}
		columns, readErr := readUint32(reader)
		if readErr != nil || columns > uint32(MaxSQLResultColumns) {
			return types.SQLCommandResult{}, fmt.Errorf("invalid column count")
		}
		statement.Columns = make([]string, 0, columns)
		for range columns {
			value, readErr := readBudgetBytes(reader, &budget, maxSQLColumnCharge, maxMutationResultBytes())
			if readErr != nil {
				return types.SQLCommandResult{}, readErr
			}
			statement.Columns = append(statement.Columns, string(value))
		}
		rowCount, readErr := readUint32(reader)
		if readErr != nil || rowCount > uint32(MaxReturningRows) || int(rowCount) > budget/maxSQLRowCharge {
			return types.SQLCommandResult{}, fmt.Errorf("invalid row count")
		}
		budget -= int(rowCount) * maxSQLRowCharge
		statement.Rows = make([][]any, rowCount)
		for j := range statement.Rows {
			cellCount, readErr := readUint32(reader)
			if readErr != nil || cellCount != columns {
				return types.SQLCommandResult{}, fmt.Errorf("invalid cell count")
			}
			if int(cellCount) > budget/maxSQLCellCharge {
				return types.SQLCommandResult{}, fmt.Errorf("stored SQL result exceeds working-memory budget")
			}
			budget -= int(cellCount) * maxSQLCellCharge
			statement.Rows[j] = make([]any, cellCount)
			for k := range statement.Rows[j] {
				statement.Rows[j][k], readErr = readSQLValueBudget(reader, &budget)
				if readErr != nil {
					return types.SQLCommandResult{}, readErr
				}
			}
		}
	}
	errorText, err := readBudgetBytes(reader, &budget, 0, MaxMutationResultBytes)
	if err != nil || reader.Len() != 0 {
		return types.SQLCommandResult{}, fmt.Errorf("invalid trailing result data")
	}
	result.Error = string(errorText)
	return result, nil
}

func readBudgetBytes(reader *bytes.Reader, budget *int, overhead, maximum int) ([]byte, error) {
	size, err := readUint32(reader)
	if err != nil || int(size) > maximum || uint64(size) > uint64(reader.Len()) || int(size)+overhead > *budget {
		return nil, fmt.Errorf("stored SQL result exceeds working-memory budget")
	}
	*budget -= int(size) + overhead
	value := make([]byte, int(size))
	_, err = io.ReadFull(reader, value)
	return value, err
}

func readSQLValueBudget(reader *bytes.Reader, budget *int) (any, error) {
	tag, err := reader.ReadByte()
	if err != nil {
		return nil, err
	}
	switch tag {
	case 0:
		if *budget < 65 {
			return nil, fmt.Errorf("stored SQL result exceeds working-memory budget")
		}
		*budget -= 65
		return nil, nil
	case 1:
		if *budget < 80 {
			return nil, fmt.Errorf("stored SQL result exceeds working-memory budget")
		}
		*budget -= 80
		return readInt64(reader)
	case 2:
		if *budget < 80 {
			return nil, fmt.Errorf("stored SQL result exceeds working-memory budget")
		}
		*budget -= 80
		bits, err := readInt64(reader)
		return math.Float64frombits(uint64(bits)), err
	case 3:
		value, err := readBudgetBytes(reader, budget, 0, MaxCellBytes)
		return string(value), err
	case 4:
		return readBudgetBytes(reader, budget, 0, MaxCellBytes)
	default:
		return nil, fmt.Errorf("invalid SQL result tag %d", tag)
	}
}

func readUint32(reader *bytes.Reader) (uint32, error) {
	var value uint32
	err := binary.Read(reader, binary.BigEndian, &value)
	return value, err
}
func readInt64(reader *bytes.Reader) (int64, error) {
	var value int64
	err := binary.Read(reader, binary.BigEndian, &value)
	return value, err
}

func insertReceiptsIfAbsent(ctx context.Context, tx *sql.Tx, prepared map[string]*sql.Stmt, kind types.MutationKind, receipts []pendingSQLReceipt) (bool, error) {
	if len(receipts) == 1 {
		pending := receipts[0]
		receipt := pending.record.receipt
		encodedResult := pending.encodedResult
		if encodedResult == nil {
			// sql_result is NOT NULL; a rejected statement has no rows to encode.
			encodedResult = []byte{}
		}
		result, err := execPrepared(ctx, tx, prepared, `INSERT INTO _rhiza_idempotency(kind, request_id, fingerprint, commit_slot, status, error_code, rows_affected, last_insert_id, applied, sql_result) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(kind, request_id) DO NOTHING`, kind, pending.requestID, pending.record.fingerprint[:], receipt.Slot, receipt.Status, receipt.ErrorCode, receipt.RowsAffected, receipt.LastInsertID, receipt.Applied, encodedResult)
		if err != nil {
			return false, err
		}
		rows, err := result.RowsAffected()
		return rows == 1, err
	}
	const receiptArgs = 10
	if len(receipts) > MaxSQLArgs/receiptArgs {
		for len(receipts) != 0 {
			n := min(len(receipts), MaxSQLArgs/receiptArgs)
			inserted, err := insertReceiptsIfAbsent(ctx, tx, prepared, kind, receipts[:n])
			if err != nil || !inserted {
				return inserted, err
			}
			receipts = receipts[n:]
		}
		return true, nil
	}
	var query strings.Builder
	query.WriteString(`INSERT INTO _rhiza_idempotency(kind, request_id, fingerprint, commit_slot, status, error_code, rows_affected, last_insert_id, applied, sql_result) VALUES `)
	args := make([]any, 0, len(receipts)*receiptArgs)
	for i, pending := range receipts {
		if i != 0 {
			query.WriteByte(',')
		}
		query.WriteString(`(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
		receipt := pending.record.receipt
		encodedResult := pending.encodedResult
		if encodedResult == nil {
			encodedResult = []byte{}
		}
		args = append(args, kind, pending.requestID, pending.record.fingerprint[:], receipt.Slot, receipt.Status, receipt.ErrorCode, receipt.RowsAffected, receipt.LastInsertID, receipt.Applied, encodedResult)
	}
	query.WriteString(` ON CONFLICT(kind, request_id) DO NOTHING`)
	result, err := execPrepared(ctx, tx, prepared, query.String(), args...)
	if err != nil {
		return false, err
	}
	rows, err := result.RowsAffected()
	return rows == int64(len(receipts)), err
}

func (m *Materializer) noteInsertedReceiptSlot(slot uint64) {
	if slot != 0 && (m.oldestReceiptSlot == 0 || slot < m.oldestReceiptSlot) {
		m.oldestReceiptSlot = slot
	}
}

// Originals and receipts have the same primary key and commit slot. Drive
// steady-state expiry from the covering receipt index instead of walking
// every retained execution twice. Bound SQLite's IN scratch set to eight
// decisions; after long control-only gaps keep the streaming scan path.
const expiredOriginalKeys = ` WHERE commit_slot < ?1 AND (kind, request_id) IN (
 SELECT kind, request_id FROM _rhiza_idempotency INDEXED BY _rhiza_idempotency_slot WHERE commit_slot < ?1
)`

const originalByteSum = `SELECT COALESCE(SUM(length(execution)),0) FROM _rhiza_request_original`
const originalDelete = `DELETE FROM _rhiza_request_original`

func (m *Materializer) pruneReceipts(ctx context.Context, tx *sql.Tx, prepared map[string]*sql.Stmt, tip uint64) error {
	if tip <= m.idempotencyWindow {
		return nil
	}
	floor := tip - m.idempotencyWindow + 1
	if m.oldestReceiptSlot == 0 || floor <= m.oldestReceiptSlot {
		return nil
	}
	row, err := queryKVRow(ctx, tx, prepared, `SELECT COALESCE(SUM(length(sql_result)), 0), COUNT(*) FROM _rhiza_idempotency WHERE kind = ? AND commit_slot < ?`, types.MutationSQL, floor)
	if err != nil {
		return fmt.Errorf("count expired SQL receipts: %w", err)
	}
	var resultBytes, receipts int64
	if err := row.Scan(&resultBytes, &receipts); err != nil {
		return fmt.Errorf("count expired SQL receipts: %w", err)
	}
	if resultBytes < 0 || receipts < 0 {
		return fmt.Errorf("invalid expired SQL receipt accounting")
	}
	if err := m.sqlReceiptRetention.remove(uint64(resultBytes), uint64(receipts)); err != nil {
		return err
	}
	if originalsPolicy(m.materializationPolicy) {
		const scan = ` WHERE commit_slot < ?`
		sumSQL, deleteSQL := originalByteSum+scan, originalDelete+scan
		if floor-m.oldestReceiptSlot <= 8 {
			sumSQL, deleteSQL = originalByteSum+expiredOriginalKeys, originalDelete+expiredOriginalKeys
		}
		origRow, err := queryKVRow(ctx, tx, prepared, sumSQL, floor)
		if err != nil {
			return err
		}
		var expiredBytes int64
		if err := origRow.Scan(&expiredBytes); err != nil {
			return err
		}
		if err := adjustOriginalBytes(ctx, tx, prepared, -expiredBytes); err != nil {
			return err
		}
		if _, err := execKV(ctx, tx, prepared, deleteSQL, floor); err != nil {
			return err
		}
	}
	if _, err := execKV(ctx, tx, prepared, `DELETE FROM _rhiza_idempotency WHERE commit_slot < ?`, floor); err != nil {
		return err
	}
	minRow, err := queryKVRow(ctx, tx, prepared, `SELECT COALESCE(MIN(commit_slot), 0) FROM _rhiza_idempotency`)
	if err != nil {
		return err
	}
	var minSlot uint64
	if err := minRow.Scan(&minSlot); err != nil {
		return err
	}
	m.oldestReceiptSlot = minSlot
	return nil
}

type pendingNotification struct {
	topic   string
	payload []byte
}

type pendingSQLReceipt struct {
	requestID     string
	record        storedReceipt
	encodedResult []byte
	persisted     bool
	executionItem []byte
	batchIndex    uint32
}

// Apply applies one decided value.
func (m *Materializer) Apply(ctx context.Context, slot uint64, value []byte) error {
	return m.ApplyBatch(ctx, []quepaxa.DecidedValue{{Slot: quepaxa.Slot(slot), Value: value}})
}

// ApplyBatch materializes a contiguous decision page with one SQLite commit.
func (m *Materializer) ApplyBatch(ctx context.Context, decisions []quepaxa.DecidedValue) (applyErr error) {
	// Keep at most one decoded batch, and only when no caller context hook
	// can change the input between preflight and execution.
	var decodedSQL []types.SQLCommand
	if len(decisions) == 1 && m.managedProtocol == "" && safeapply.IsTrusted(ctx) {
		var err error
		decodedSQL, err = types.ValidateExecutionPolicyWithSQL(decisions[0].Value)
		if err != nil {
			return err
		}
	} else {
		for _, decision := range decisions {
			if err := m.validateExecutionPolicy(decision.Value); err != nil {
				return err
			}
		}
	}
	if len(decisions) == 0 {
		return nil
	}
	m.applyMu.Lock()
	defer m.applyMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writer == nil {
		return sql.ErrConnDone
	}
	if err := m.fatalHealthLocked(); err != nil {
		return err
	}
	if err := m.validateGraphHistoryLocked(ctx, false); err != nil {
		return err
	}
	if m.graph != nil {
		m.graph.mu.RLock()
		commitUnknown := m.graph.commitUnknown
		m.graph.mu.RUnlock()
		if commitUnknown {
			return ErrGraphCommitUnknown
		}
	}
	conn, err := m.writer.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire apply connection: %w", err)
	}
	defer conn.Close()
	// Own rollback synchronously: automatic context rollback can close conn
	// while the per-statement Raw callback is acquiring it. SQL operations
	// still use ctx, and cancellation is checked again before committing.
	tx, err := conn.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return fmt.Errorf("begin apply batch: %w", err)
	}
	m.applying.Store(true)
	defer m.applying.Store(false)
	var changedTables map[string]struct{}
	if m.tableWatchers.Load() > 0 {
		changedTables = make(map[string]struct{})
		m.activeChangedTables = changedTables
		defer func() { m.activeChangedTables = nil }()
		if hookErr := conn.Raw(func(raw any) error {
			raw.(sqlite3driver.Conn).Raw().UpdateHook(func(_ sqlite3.AuthorizerActionCode, schema, table string, _ int64) {
				if schema == "main" && !strings.HasPrefix(table, "_rhiza_") {
					changedTables[strings.ToLower(table)] = struct{}{}
				}
			})
			return nil
		}); hookErr != nil {
			return fmt.Errorf("install table watch hook: %w", hookErr)
		}
		defer func() {
			_ = conn.Raw(func(raw any) error {
				raw.(sqlite3driver.Conn).Raw().UpdateHook(nil)
				return nil
			})
		}()
	}
	oldTip, oldStateTip, oldHash := m.tip, m.stateTip, m.tipHash
	oldRetention := m.sqlReceiptRetention
	oldOldestReceiptSlot := m.oldestReceiptSlot
	batchTip, batchStateTip, batchTipHash := oldTip, oldStateTip, oldHash
	batchMutatesState := false
	lastApplicationSlot := uint64(0)
	batchGraphHistory := m.sqliteGraphHistory
	batchGraphHistoryDirty := false
	commitAttempted := false
	commitFailed := false
	var rollbackWitness *rollbackWitnessConn
	var statementCloseErr error
	defer func() {
		if rollbackWitness == nil {
			_ = conn.Raw(func(driverConn any) error {
				rollbackWitness, _ = driverConn.(*rollbackWitnessConn)
				return nil
			})
		}
		if applyErr != nil && !commitAttempted {
			if rollbackWitness != nil {
				rollbackWitness.armAutoRollback()
			}
		}
		rollbackErr := tx.Rollback()
		if commitAttempted && errors.Is(rollbackErr, sql.ErrTxDone) {
			rollbackErr = nil
		}
		retire := commitFailed || rollbackErr != nil || statementCloseErr != nil
		if rollbackWitness != nil && (rollbackWitness.takeRetire() || rollbackWitness.statementCloseFailed()) {
			retire = true
		}
		if applyErr != nil && rollbackWitness != nil && !retire {
			_ = rollbackWitness.invalidateStmtCache()
		}
		if retire {
			// The transaction is finished; database/sql owns final physical close.
			retireErr := conn.Raw(func(any) error { return sqldriver.ErrBadConn })
			if !errors.Is(retireErr, sqldriver.ErrBadConn) {
				rollbackErr = errors.Join(rollbackErr, fmt.Errorf("retire apply connection: %w", retireErr))
			}
		}
		if applyErr != nil {
			m.sqlReceiptRetention = oldRetention
			m.oldestReceiptSlot = oldOldestReceiptSlot
			if !commitAttempted {
				if rollbackErr != nil {
					m.receiptMu.Lock()
					m.commitUnknown = true
					m.receiptMu.Unlock()
					if m.graph != nil {
						m.graph.mu.Lock()
						m.graph.poisonCommitOutcome()
						m.graph.mu.Unlock()
					}
					applyErr = errors.Join(applyErr, ErrGraphCommitUnknown, fmt.Errorf("rollback apply batch: %w", rollbackErr))
				} else if m.graph != nil {
					m.graph.mu.Lock()
					// Only a confirmed rollback permits discarding control-slot progress.
					m.graph.tip = min(m.graph.tip, max(oldTip, m.graph.durableTip))
					m.graph.mu.Unlock()
				}
			}
		} else if rollbackErr != nil {
			m.receiptMu.Lock()
			m.commitUnknown = true
			m.receiptMu.Unlock()
			if m.graph != nil {
				m.graph.mu.Lock()
				m.graph.poisonCommitOutcome()
				m.graph.mu.Unlock()
			}
			applyErr = errors.Join(applyErr, ErrGraphCommitUnknown, fmt.Errorf("close apply batch: %w", rollbackErr))
		}
		if errors.Is(applyErr, errSQLPolicyState) {
			// Discard only after rollback releases the transaction's Conn lock.
			// ErrBadConn from Raw while the transaction is active deadlocks Close.
			_ = conn.Raw(func(any) error { return sqldriver.ErrBadConn })
		}
	}()
	if m.managedProtocol != "" {
		if err := checkManagedPolicy(ctx, tx, m.managedProtocol, m.idempotencyWindow); err != nil {
			return err
		}
	}
	statements := make(map[string]*sql.Stmt)
	defer func() {
		for _, statement := range statements {
			if err := statement.Close(); err != nil {
				statementCloseErr = errors.Join(statementCloseErr, fmt.Errorf("close prepared statement: %w", err))
			}
		}
	}()
	pending := make([]pendingNotification, 0)
	m.pendingSQLReceipts = m.pendingSQLReceipts[:0]
	m.pendingSQLResultBytes = 0
	defer func() {
		clear(m.pendingSQLReceipts)
		m.pendingSQLReceipts = m.pendingSQLReceipts[:0]
		m.pendingSQLResultBytes = 0
	}()
	singleSlotBatch := len(decisions) == 1
	for _, decision := range decisions {
		slot := uint64(decision.Slot)
		hash := sha256.Sum256(decision.Value)
		if slot <= batchTip {
			if slot == batchTip && hash != batchTipHash {
				return fmt.Errorf("applied slot %d hash conflict", slot)
			}
			continue
		}
		if slot != batchTip+1 {
			return fmt.Errorf("apply slot gap: have %d, got %d", batchTip, slot)
		}
		// oldTip is the last SQLite-durable tip; batchTip advances before this batch commits.
		mutatesState, isApplication, graphUpdated, err := m.applyValueLocked(ctx, conn, &tx, statements, &statementCloseErr, slot, decision.Value, hash, oldTip, batchTip, singleSlotBatch, changedTables, &pending, decodedSQL, &batchGraphHistory)
		if err != nil {
			return err
		}
		batchTip, batchTipHash = slot, hash
		if mutatesState {
			batchStateTip = slot
			batchMutatesState = true
		}
		if isApplication {
			lastApplicationSlot = slot
		}
		if graphUpdated {
			batchGraphHistoryDirty = true
		}
	}
	if err := m.flushPendingSQLReceipts(ctx, tx, statements); err != nil {
		return err
	}
	if m.managedProtocol != "" {
		if lastApplicationSlot != 0 {
			if err := m.pruneReceipts(ctx, tx, statements, lastApplicationSlot); err != nil {
				return err
			}
		}
	} else if batchTip > oldTip {
		if err := m.pruneReceipts(ctx, tx, statements, batchTip); err != nil {
			return fmt.Errorf("prune idempotency receipts: %w", err)
		}
	}
	if batchTip > oldTip {
		slotValue := strconv.FormatUint(batchTip, 10)
		hashValue := hex.EncodeToString(batchTipHash[:])
		if batchMutatesState {
			stateValue := strconv.FormatUint(batchStateTip, 10)
			if _, err := execPrepared(ctx, tx, statements, `INSERT INTO _rhiza_meta(key, value) VALUES ('applied_slot', ?), ('applied_hash', ?), ('state_slot', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`, slotValue, hashValue, stateValue); err != nil {
				return fmt.Errorf("persist applied state: %w", err)
			}
		} else if _, err := execPrepared(ctx, tx, statements, `INSERT INTO _rhiza_meta(key, value) VALUES ('applied_slot', ?), ('applied_hash', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`, slotValue, hashValue); err != nil {
			return fmt.Errorf("persist applied position: %w", err)
		}
	}
	if err := m.persistSQLReceiptRetention(ctx, tx, statements); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.receiptMu.Lock()
	commitAttempted = true
	commitErr := tx.Commit()
	if commitErr == nil && m.afterApplyCommitError != nil {
		// Test seam: model a lost acknowledgement after SQLite committed.
		commitErr = m.afterApplyCommitError()
	}
	if commitErr != nil {
		commitFailed = true
		m.commitUnknown = true
		m.receiptMu.Unlock()
		if m.graph != nil {
			m.graph.mu.Lock()
			m.graph.poisonCommitOutcome()
			m.graph.mu.Unlock()
		}
		return fmt.Errorf("%w: SQLite commit apply batch: %w", ErrGraphCommitUnknown, commitErr)
	}
	m.tip, m.stateTip, m.tipHash = batchTip, batchStateTip, batchTipHash
	if batchGraphHistoryDirty {
		m.sqliteGraphHistory = batchGraphHistory
	}
	for _, pending := range m.pendingSQLReceipts {
		m.sqlReceipts.add(pending.requestID, pending.record.receipt.Slot)
	}
	pendingReceipts := m.pendingSQLReceipts
	if len(pendingReceipts) > recentSQLReceiptLimit {
		pendingReceipts = pendingReceipts[len(pendingReceipts)-recentSQLReceiptLimit:]
	}
	if len(m.recentSQLReceipts)+len(pendingReceipts) > recentSQLReceiptLimit {
		clear(m.recentSQLReceipts)
		m.recentSQLResultBytes = 0
	}
	for _, pending := range pendingReceipts {
		rec := pending.record
		if prev, existed := m.recentSQLReceipts[pending.requestID]; existed {
			m.recentSQLResultBytes -= prev.resultBytes
		}
		if rec.hasSQLResult && rec.resultBytes > 0 {
			if rec.resultBytes > MaxResultBytes || m.recentSQLResultBytes+rec.resultBytes > maxRecentSQLResultCacheBytes {
				rec.sqlResult = types.SQLCommandResult{}
				rec.hasSQLResult = false
				rec.resultBytes = 0
			} else {
				m.recentSQLResultBytes += rec.resultBytes
			}
		}
		m.recentSQLReceipts[pending.requestID] = rec
	}
	m.applying.Store(false)
	m.receiptMu.Unlock()
	for _, notification := range pending {
		m.enqueueNotification(notification)
	}
	if batchTip > oldTip {
		m.notifyTipWatchers(batchTip, changedTables)
	}
	return nil
}

func (m *Materializer) runNotifications() {
	defer m.notifyWG.Done()
	for {
		select {
		case <-m.notifyStop:
			return
		case notification := <-m.notifyQueue:
			m.publishNotification(notification.topic, notification.payload)
		}
	}
}

const sqliteWALTruncatePages = 4096

func (m *Materializer) checkpointSQLiteWAL(db *sql.DB, truncateThreshold int) {
	var busy, logPages, checkpointedPages int
	if err := db.QueryRow(`PRAGMA wal_checkpoint(PASSIVE)`).Scan(&busy, &logPages, &checkpointedPages); err != nil {
		return
	}
	if busy == 0 && logPages >= truncateThreshold && checkpointedPages == logPages {
		// TRUNCATE requires exclusive SQLite locking; skip it unless the materializer is idle.
		if !m.mu.TryLock() {
			return
		}
		defer m.mu.Unlock()
		if m.db == db && m.db != nil {
			_, _ = db.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
		}
	}
}

func (m *Materializer) runSQLiteCheckpoints() {
	defer m.walCheckpointWG.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-m.walCheckpointStop:
			return
		case <-ticker.C:
			m.mu.RLock()
			db := m.db
			if db != nil {
				m.walCheckpointIO.Add(1)
			}
			m.mu.RUnlock()
			if db != nil {
				m.checkpointSQLiteWAL(db, sqliteWALTruncatePages)
				m.walCheckpointIO.Done()
			}
		}
	}
}

func (m *Materializer) stopSQLiteCheckpoints() {
	m.walCheckpointOnce.Do(func() { close(m.walCheckpointStop) })
	m.walCheckpointWG.Wait()
}

func (m *Materializer) enqueueNotification(notification pendingNotification) {
	select {
	case m.notifyQueue <- notification:
	default:
		m.notifyDrops.Add(1)
	}
}

func canOmitSavepoint(singleSlotBatch bool, commands []types.SQLCommand) bool {
	if !singleSlotBatch || len(commands) != 1 {
		return false
	}
	command := commands[0]
	if command.WantRows || command.RequireOne || command.Migration != nil {
		return false
	}
	var stmtSQL string
	switch len(command.Statements) {
	case 0:
		stmtSQL = command.SQL
	case 1:
		stmt := command.Statements[0]
		if stmt.WantRows || stmt.ExpectedRowsAffected != nil || stmt.ExpectedReturnedRows != nil {
			return false
		}
		stmtSQL = stmt.SQL
	default:
		return false
	}
	if strings.ContainsAny(stmtSQL, ";\x00") {
		return false
	}
	switch firstSQLKeyword(stmtSQL) {
	case "INSERT", "UPDATE", "DELETE", "REPLACE":
		return true
	default:
		return false
	}
}

func (m *Materializer) applyValueLocked(ctx context.Context, conn *sql.Conn, txPtr **sql.Tx, statements map[string]*sql.Stmt, statementCloseErr *error, slot uint64, value []byte, hash [32]byte, confirmedGraphThrough, batchTip uint64, singleSlotBatch bool, changedTables map[string]struct{}, pending *[]pendingNotification, commands []types.SQLCommand, graphHistory *GraphHistory) (mutatesStateOut, isApplicationOut, graphUpdatedOut bool, errOut error) {
	tx := *txPtr
	application := false
	if m.managedProtocol != "" {
		var err error
		application, err = managedApplicationValue(value)
		if graphProtocol(m.managedProtocol) {
			_, isGraph, decodeErr := types.DecodeManagedGraphExecution(value)
			if decodeErr != nil {
				return false, false, false, decodeErr
			}
			if isGraph {
				application = true
				err = nil
			}
		}
		if err != nil {
			return false, false, false, err
		}
	}
	graphCommands, graph, err := types.DecodeGraphBatch(value)
	if graphProtocol(m.managedProtocol) {
		var command types.GraphCommand
		command, graph, err = types.DecodeManagedGraphExecution(value)
		graphCommands = nil
		if graph {
			graphCommands = []types.GraphCommand{command}
		}
	}
	if err != nil {
		return false, false, false, fmt.Errorf("decode graph batch: %w", err)
	}
	graphUpdated := false
	if m.managedProtocol == "" || graphProtocol(m.managedProtocol) {
		if err := m.applyGraph(ctx, slot, value, graphCommands, graph, confirmedGraphThrough); err != nil {
			return false, false, false, err
		}
		if graph && graphProtocol(m.managedProtocol) {
			if localtesthooks.Enabled {
				localtesthooks.Hit("materializer:graph:after-native-before-sqlite")
			}
			nextHistory, err := foldSQLiteGraphHistory(ctx, tx, statements, *graphHistory, slot, hash)
			if err != nil {
				return false, false, false, err
			}
			*graphHistory = nextHistory
			graphUpdated = true
		}
	}

	notifyCommand, notify, err := types.DecodeNotifyCommand(value)
	if err != nil {
		return false, false, false, fmt.Errorf("decode notification: %w", err)
	}
	kvCommand, kv, err := types.DecodeKVCommand(value)
	if m.managedProtocol != "" {
		kvCommand, kv, err = types.DecodeManagedKVCommand(value)
	}
	if err != nil {
		return false, false, false, fmt.Errorf("decode KV command: %w", err)
	}
	kvCommands, kvBatch, err := types.DecodeKVBatch(value)
	if m.managedProtocol != "" {
		kvCommands, kvBatch, err = types.DecodeManagedKVBatch(value)
	}
	if err != nil {
		return false, false, false, fmt.Errorf("decode KV batch: %w", err)
	}
	batched := commands != nil
	if !batched {
		commands, batched, err = types.DecodeSQLBatch(value)
		if err != nil {
			return false, false, false, fmt.Errorf("decode SQL batch: %w", err)
		}
	}
	if barrier, err := types.DecodeReadBarrier(value); err != nil {
		return false, false, false, fmt.Errorf("decode read barrier: %w", err)
	} else if barrier {
		commands = nil
		batched = true
	} else if _, schedule, err := types.DecodeLeaderSchedule(value); err != nil {
		return false, false, false, fmt.Errorf("decode leader schedule: %w", err)
	} else if schedule {
		commands = nil
		batched = true
	} else if _, checkpoint, err := types.DecodeCheckpointSeal(value); err != nil {
		return false, false, false, fmt.Errorf("decode checkpoint seal: %w", err)
	} else if checkpoint {
		commands = nil
		batched = true
	} else if reconfiguration, err := types.DecodeReconfiguration(value); err != nil {
		return false, false, false, fmt.Errorf("decode reconfiguration: %w", err)
	} else if reconfiguration {
		commands = nil
		batched = true
	} else if graph {
		commands = nil
		batched = true
	}
	mutatesState := graph || notify || kv || kvBatch || len(commands) != 0 || !batched
	publish := false
	if notify {
		if notifyCommand.RequestID == "" || len(notifyCommand.RequestID) > types.MaxRequestIDBytes || notifyCommand.Topic == "" || len(notifyCommand.Topic) > 256 || len(notifyCommand.Payload) > 1<<20 {
			return false, false, false, fmt.Errorf("invalid notification")
		}
		fingerprint, err := types.NotifyFingerprint(notifyCommand)
		if err != nil {
			return false, false, false, err
		}
		existing, found, err := m.receiptInTx(ctx, tx, types.MutationNotify, notifyCommand.RequestID)
		if err != nil {
			return false, false, false, err
		}
		if found && slot > existing.receipt.RetryThroughSlot {
			if err := m.flushPendingSQLReceipts(ctx, tx, statements); err != nil {
				return false, false, false, err
			}
			if err := m.pruneReceipts(ctx, tx, statements, slot); err != nil {
				return false, false, false, err
			}
			found = false
		}
		if !found {
			receipt := types.MutationReceipt{Slot: slot, Status: types.MutationCommitted, Applied: true}
			if err := insertReceipt(ctx, tx, types.MutationNotify, notifyCommand.RequestID, fingerprint, receipt); err != nil {
				return false, false, false, err
			}
			m.noteInsertedReceiptSlot(slot)
			publish = true
		}
		commands = nil
		batched = true
	} else if kv {
		if err := m.applyKV(ctx, tx, nil, slot, kvCommand, 0); err != nil {
			return false, false, false, err
		}
		commands = nil
		batched = true
	} else if kvBatch {
		var kvStatements map[string]*sql.Stmt
		if len(kvCommands) > 1 {
			// Statements prepared as internal KV must never be reused as user SQL.
			kvStatements = make(map[string]*sql.Stmt)
			defer func() {
				for _, statement := range kvStatements {
					statement.Close()
				}
			}()
		}
		var expiry *kvBatchExpiry
		if m.managedProtocol == "" {
			expiry = newKVBatchExpiry(kvCommands)
		}
		for index, command := range kvCommands {
			if err := m.applyKVWithExpiry(ctx, tx, kvStatements, slot, command, uint32(index), expiry); err != nil {
				return false, false, false, err
			}
		}
		commands = nil
		batched = true
	} else if !batched {
		return false, false, false, sqlpolicy.ErrIncompatible
	}
	omitSavepoint := canOmitSavepoint(singleSlotBatch, commands)
	pendingStart := len(m.pendingSQLReceipts)
	for commandIndex, command := range commands {
		midSlotPruned := false
		if err := ValidateSQLCommand(command); err != nil {
			return false, false, false, fmt.Errorf("validate SQL request %q: %w", command.RequestID, err)
		}
		var fingerprint [32]byte
		var executionItem []byte
		if originalsPolicy(m.materializationPolicy) {
			executionItem, fingerprint, err = types.EncodeSQLBatchItemWithFingerprint(command)
		} else {
			fingerprint, err = types.SQLFingerprint(command)
		}
		if err != nil {
			return false, false, false, fmt.Errorf("encode SQL request %q: %w", command.RequestID, err)
		}
		if command.RequestID != "" {
			duplicate := false
			for _, pending := range m.pendingSQLReceipts[pendingStart:] {
				if pending.requestID == command.RequestID {
					duplicate = true
					break
				}
			}
			if duplicate {
				continue
			}
			mightExist := m.sqlReceipts.mightContain(command.RequestID, batchTip)
			pendingEarlier := false
			for _, pending := range m.pendingSQLReceipts[:pendingStart] {
				if pending.requestID == command.RequestID {
					if slot <= pending.record.receipt.RetryThroughSlot {
						pendingEarlier = true
						break
					}
					if err := m.flushPendingSQLReceipts(ctx, tx, statements); err != nil {
						return false, false, false, err
					}
					if err := m.pruneReceipts(ctx, tx, statements, slot); err != nil {
						return false, false, false, err
					}
					midSlotPruned = true
					mightExist = false
					break
				}
			}
			if pendingEarlier {
				continue
			}
			if mightExist {
				if existing, found, err := m.receiptInTx(ctx, tx, types.MutationSQL, command.RequestID); err != nil {
					return false, false, false, err
				} else if found {
					if slot <= existing.receipt.RetryThroughSlot {
						continue
					}
					if err := m.flushPendingSQLReceipts(ctx, tx, statements); err != nil {
						return false, false, false, err
					}
					if err := m.pruneReceipts(ctx, tx, statements, slot); err != nil {
						return false, false, false, err
					}
					midSlotPruned = true
				}
			}
		}
		wantsRows := command.WantRows
		for _, stmt := range command.Statements {
			wantsRows = wantsRows || stmt.WantRows
		}
		if command.RequestID != "" {
			if !m.sqlReceiptRetention.admits(0, m.idempotencyWindow) {
				if err := m.flushPendingSQLReceipts(ctx, tx, statements); err != nil {
					return false, false, false, err
				}
				if err := m.pruneReceipts(ctx, tx, statements, slot); err != nil {
					return false, false, false, err
				}
				midSlotPruned = true
				if !m.sqlReceiptRetention.admits(0, m.idempotencyWindow) {
					return false, false, false, fmt.Errorf("SQL receipt envelope counter exceeds policy bounds")
				}
			}
			if wantsRows && !m.sqlReceiptRetention.admits(uint64(maxMutationResultBytes()), m.idempotencyWindow) {
				if err := m.flushPendingSQLReceipts(ctx, tx, statements); err != nil {
					return false, false, false, err
				}
				if err := m.pruneReceipts(ctx, tx, statements, slot); err != nil {
					return false, false, false, err
				}
				midSlotPruned = true
			}
		}
		savepointUsed := !omitSavepoint || midSlotPruned
		if savepointUsed {
			if _, err := execPrepared(ctx, tx, statements, "SAVEPOINT rhiza_command"); err != nil {
				return false, false, false, err
			}
		}
		var encodedResult []byte
		result, executeErr := executeSQLCommand(ctx, conn, tx, statements, command, &encodedResult, m.activeChangedTables)
		if errors.Is(executeErr, errSQLPolicyState) {
			return false, false, false, executeErr
		}
		receipt := types.MutationReceipt{Slot: slot, Status: types.MutationCommitted}
		if executeErr != nil {
			if command.RequestID == "" {
				return false, false, false, executeErr
			}
			if savepointUsed {
				if _, err := execPrepared(ctx, tx, statements, "ROLLBACK TO rhiza_command"); err != nil {
					return false, false, false, err
				}
			} else {
				var autoRolledBack bool
				if rawErr := conn.Raw(func(raw any) error {
					autoRolledBack = raw.(sqlite3driver.Conn).Raw().GetAutocommit()
					return nil
				}); rawErr != nil {
					return false, false, false, errors.Join(executeErr, rawErr)
				}
				if autoRolledBack {
					return false, false, false, errors.Join(sqlite3.ABORT_ROLLBACK, executeErr)
				}
				for k, statement := range statements {
					if err := statement.Close(); err != nil {
						*statementCloseErr = errors.Join(*statementCloseErr, fmt.Errorf("close prepared statement: %w", err))
					}
					delete(statements, k)
				}
				if *statementCloseErr != nil {
					return false, false, false, errors.Join(executeErr, *statementCloseErr)
				}
				if rbErr := tx.Rollback(); rbErr != nil {
					return false, false, false, errors.Join(executeErr, rbErr)
				}
				if changedTables != nil {
					clear(changedTables)
				}
				newTx, beginErr := conn.BeginTx(context.WithoutCancel(ctx), nil)
				if beginErr != nil {
					return false, false, false, errors.Join(executeErr, beginErr)
				}
				*txPtr = newTx
				tx = newTx
			}
			result = types.SQLCommandResult{}
			receipt.Status = types.MutationRejected
			receipt.ErrorCode = types.MutationErrorCodeExecutionFailed
			if errors.Is(executeErr, errSQLPreconditionFailed) {
				receipt.ErrorCode = types.MutationErrorCodePreconditionFailed
			}
		} else {
			for _, statement := range result.Statements {
				receipt.RowsAffected += statement.RowsAffected
				receipt.LastInsertID = statement.LastInsertID
			}
		}
		if command.RequestID != "" {
			receipt.RetryThroughSlot = slot + m.idempotencyWindow - 1
			storedResult := types.SQLCommandResult{}
			for _, statement := range command.Statements {
				if statement.WantRows {
					storedResult = result
					break
				}
			}
			if len(command.Statements) == 0 && command.WantRows {
				storedResult = result
			}
			if len(storedResult.Statements) == 0 {
				encodedResult = nil
			}
			if !m.sqlReceiptRetention.admits(0, m.idempotencyWindow) {
				return false, false, false, fmt.Errorf("SQL receipt envelope counter exceeds policy bounds")
			}
			if !m.sqlReceiptRetention.admits(uint64(len(encodedResult)), m.idempotencyWindow) {
				if savepointUsed {
					if _, err := execPrepared(ctx, tx, statements, "ROLLBACK TO rhiza_command"); err != nil {
						return false, false, false, err
					}
				} else {
					for k, statement := range statements {
						if err := statement.Close(); err != nil {
							*statementCloseErr = errors.Join(*statementCloseErr, fmt.Errorf("close prepared statement: %w", err))
						}
						delete(statements, k)
					}
					if *statementCloseErr != nil {
						return false, false, false, *statementCloseErr
					}
					if rbErr := tx.Rollback(); rbErr != nil {
						return false, false, false, rbErr
					}
					if changedTables != nil {
						clear(changedTables)
					}
					newTx, beginErr := conn.BeginTx(context.WithoutCancel(ctx), nil)
					if beginErr != nil {
						return false, false, false, beginErr
					}
					*txPtr = newTx
					tx = newTx
				}
				result = types.SQLCommandResult{}
				storedResult = types.SQLCommandResult{}
				encodedResult = nil
				receipt = types.MutationReceipt{Slot: slot, Status: types.MutationRejected, ErrorCode: types.MutationErrorCodeResultRetentionFull, RetryThroughSlot: slot + m.idempotencyWindow - 1}
			}
			m.sqlReceiptRetention.add(uint64(len(encodedResult)))
			resultCharge := max(sqlResultWorkingBytes(storedResult), len(encodedResult))
			if cap(encodedResult) > resultCharge {
				// Do not retain spare encoder capacity beyond the working-set charge.
				compact := make([]byte, len(encodedResult))
				copy(compact, encodedResult)
				encodedResult = compact
			}
			hasSQLResult := len(encodedResult) > 0 || receipt.Status == types.MutationRejected
			var cachedSQLResult types.SQLCommandResult
			if len(encodedResult) > 0 {
				cachedSQLResult = normalizeCachedSQLResult(storedResult)
			}
			pendingReceipt := pendingSQLReceipt{
				requestID: command.RequestID,
				record: storedReceipt{
					fingerprint:  fingerprint,
					receipt:      receipt,
					sqlResult:    cachedSQLResult,
					hasSQLResult: hasSQLResult,
					resultBytes:  resultCharge,
				},
				encodedResult: encodedResult,
			}
			if originalsPolicy(m.materializationPolicy) {
				pendingReceipt.executionItem = executionItem
				pendingReceipt.batchIndex = uint32(commandIndex)
			}
			m.pendingSQLReceipts = append(m.pendingSQLReceipts, pendingReceipt)
			m.pendingSQLResultBytes += resultCharge
			if m.pendingSQLResultBytes >= MaxMutationResultBytes {
				if err := m.flushPendingSQLReceipts(ctx, tx, statements); err != nil {
					return false, false, false, err
				}
			}
		}
		if savepointUsed {
			if _, err := execPrepared(ctx, tx, statements, "RELEASE rhiza_command"); err != nil {
				return false, false, false, err
			}
		}
	}
	if publish {
		*pending = append(*pending, pendingNotification{topic: notifyCommand.Topic, payload: notifyCommand.Payload})
	}
	return mutatesState, application, graphUpdated, nil
}

func normalizeCachedSQLResult(result types.SQLCommandResult) types.SQLCommandResult {
	if len(result.Statements) == 0 {
		return result
	}
	out := types.SQLCommandResult{
		Statements: make([]types.SQLStatementResult, len(result.Statements)),
		Error:      result.Error,
	}
	for i, stmt := range result.Statements {
		if stmt.Columns == nil {
			stmt.Columns = []string{}
		}
		if stmt.Rows == nil {
			stmt.Rows = [][]any{}
		}
		out.Statements[i] = stmt
	}
	return out
}

func (m *Materializer) publishNotification(topic string, payload []byte) {
	m.notifyMu.Lock()
	channels := make([]chan []byte, 0, len(m.subs))
	for _, sub := range m.subs {
		if sub.topic == topic {
			channels = append(channels, sub.ch)
		}
	}
	m.notifyMu.Unlock()
	for _, ch := range channels {
		if len(ch) == cap(ch) {
			m.notifyDrops.Add(1)
			continue
		}
		select {
		case ch <- append([]byte(nil), payload...):
		default: // A receiver raced another delivery; slow subscribers observe a gap.
			m.notifyDrops.Add(1)
		}
	}
}

// Subscribe returns live, bounded, at-most-once notifications for a topic.
func (m *Materializer) Subscribe(topic string) (<-chan []byte, func(), error) {
	m.notifyMu.Lock()
	select {
	case <-m.notifyStop:
		m.notifyMu.Unlock()
		return nil, nil, ErrClosed
	default:
	}
	if len(m.subs) >= notificationSubscriberLimit {
		m.notifyMu.Unlock()
		return nil, nil, fmt.Errorf("notification subscriber limit reached")
	}
	id := m.nextSub
	m.nextSub++
	ch := make(chan []byte, notificationQueueDepth)
	m.subs[id] = notificationSubscription{topic: topic, ch: ch}
	m.notifyMu.Unlock()
	return ch, func() {
		m.notifyMu.Lock()
		delete(m.subs, id)
		m.notifyMu.Unlock()
	}, nil
}

// WatchTip returns a coalescing channel that receives the latest durable
// materialized tip whenever ApplyBatch commits or a checkpoint restore
// advances the tip. Subscribers that fall behind receive the newest tip rather
// than every intermediate slot. The channel is closed when the materializer
// closes; the returned cancel function unsubscribes idempotently.
func (m *Materializer) WatchTip() (<-chan uint64, func(), error) {
	return m.watchTipFiltered(nil)
}

// WatchTables returns a coalescing channel that receives the latest durable
// materialized tip whenever a committed batch modifies at least one of the
// named main-schema tables (case-insensitive) or a checkpoint restore advances
// the tip. The channel is closed when the materializer closes; the returned
// cancel function unsubscribes idempotently.
func (m *Materializer) WatchTables(tables ...string) (<-chan uint64, func(), error) {
	if len(tables) == 0 || len(tables) > 64 {
		return nil, nil, fmt.Errorf("invalid table watch list")
	}
	filter := make(map[string]struct{}, len(tables))
	for _, raw := range tables {
		name := strings.ToLower(strings.TrimSpace(raw))
		if name == "" || len(name) > 128 {
			return nil, nil, fmt.Errorf("invalid table name in watch list")
		}
		filter[name] = struct{}{}
	}
	return m.watchTipFiltered(filter)
}

func (m *Materializer) watchTipFiltered(filter map[string]struct{}) (<-chan uint64, func(), error) {
	m.notifyMu.Lock()
	select {
	case <-m.notifyStop:
		m.notifyMu.Unlock()
		return nil, nil, ErrClosed
	default:
	}
	if len(m.tipSubs) >= notificationSubscriberLimit {
		m.notifyMu.Unlock()
		return nil, nil, fmt.Errorf("tip watcher limit reached")
	}
	id := m.nextSub
	m.nextSub++
	ch := make(chan uint64, 1)
	m.tipSubs[id] = tipWatcher{ch: ch, tables: filter}
	if filter != nil {
		m.tableWatchers.Add(1)
	}
	m.notifyMu.Unlock()
	return ch, func() {
		m.notifyMu.Lock()
		if w, ok := m.tipSubs[id]; ok {
			delete(m.tipSubs, id)
			if w.tables != nil {
				m.tableWatchers.Add(-1)
			}
		}
		m.notifyMu.Unlock()
	}, nil
}

func (m *Materializer) notifyTipWatchers(tip uint64, changedTables map[string]struct{}) {
	m.notifyMu.Lock()
	defer m.notifyMu.Unlock()
	select {
	case <-m.notifyStop:
		return
	default:
	}
	for _, w := range m.tipSubs {
		if w.tables != nil && changedTables != nil {
			matched := false
			for name := range w.tables {
				if _, ok := changedTables[name]; ok {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		select {
		case w.ch <- tip:
		default:
			select {
			case <-w.ch:
			default:
			}
			select {
			case w.ch <- tip:
			default:
			}
		}
	}
}

// NotificationDrops reports live at-most-once deliveries discarded before
// delivery, including confirmation failures and saturated queues.
func (m *Materializer) NotificationDrops() uint64 {
	return m.notifyDrops.Load()
}

func execKV(ctx context.Context, tx *sql.Tx, prepared map[string]*sql.Stmt, query string, args ...any) (sql.Result, error) {
	if prepared == nil {
		return tx.ExecContext(ctx, query, args...)
	}
	return execPrepared(ctx, tx, prepared, query, args...)
}

func queryKVRow(ctx context.Context, tx *sql.Tx, prepared map[string]*sql.Stmt, query string, args ...any) (*sql.Row, error) {
	if prepared == nil {
		return tx.QueryRowContext(ctx, query, args...), nil
	}
	stmt, err := preparedStatement(ctx, tx, prepared, query)
	if err != nil {
		return nil, err
	}
	return stmt.QueryRowContext(ctx, args...), nil
}

func (m *Materializer) applyKV(ctx context.Context, tx *sql.Tx, prepared map[string]*sql.Stmt, slot uint64, command types.KVCommand, batchIndex uint32) error {
	return m.applyKVWithExpiry(ctx, tx, prepared, slot, command, batchIndex, nil)
}

// A proof belongs to one decoded batch in one writer transaction. No PUT
// below can introduce a positive expiry, even if observed times go backwards.
type kvBatchExpiry struct {
	through int64
	checked bool
	due     bool
}

func newKVBatchExpiry(commands []types.KVCommand) *kvBatchExpiry {
	if len(commands) < 2 {
		return nil
	}
	through := commands[0].ObservedAtUnixMS
	for _, c := range commands {
		if c.Operation != "put" || c.TTLMS != 0 || c.ExpiresAtUnixMS != 0 {
			return nil
		}
		through = max(through, c.ObservedAtUnixMS)
	}
	return &kvBatchExpiry{through: through}
}

func (batch *kvBatchExpiry) prune(ctx context.Context, tx *sql.Tx, prepared map[string]*sql.Stmt, observed int64) error {
	if batch != nil {
		// Probe only after a new receipt is claimed. A duplicate never prunes.
		if !batch.checked {
			const probe = "SELECT EXISTS(SELECT 1 FROM _rhiza_kv WHERE expires_at_unix_ms > 0 AND expires_at_unix_ms <= ?)"
			if err := tx.QueryRowContext(ctx, probe, batch.through).Scan(&batch.due); err != nil {
				return err
			}
			batch.checked = true
		}
		if !batch.due {
			return nil
		}
	}
	// Never delete at the batch maximum: each command retains its own cutoff and limit.
	_, err := execKV(ctx, tx, prepared, "DELETE FROM _rhiza_kv WHERE rowid IN (SELECT rowid FROM _rhiza_kv WHERE expires_at_unix_ms > 0 AND expires_at_unix_ms <= ? LIMIT 256)", observed)
	return err
}

func (m *Materializer) applyKVWithExpiry(ctx context.Context, tx *sql.Tx, prepared map[string]*sql.Stmt, slot uint64, command types.KVCommand, batchIndex uint32, expiry *kvBatchExpiry) error {
	if command.RequestID == "" || len(command.RequestID) > types.MaxRequestIDBytes || command.Key == "" || len(command.Key) > 1024 || len(command.Value) > 16<<20 {
		return fmt.Errorf("invalid KV command")
	}
	switch command.Operation {
	case "put", "delete", "cas":
	default:
		return fmt.Errorf("invalid KV operation %q", command.Operation)
	}
	value := command.Value
	if value == nil {
		// value is NOT NULL; nil must persist as an empty blob.
		value = []byte{}
	}
	fingerprint, err := m.kvFingerprint(command)
	if err != nil {
		return err
	}
	receipt := types.MutationReceipt{Slot: slot, Status: types.MutationCommitted, Applied: true}
	writeReceipt := func(query string) (sql.Result, error) {
		return execKV(ctx, tx, prepared, query, types.MutationKV, command.RequestID, fingerprint[:],
			slot, receipt.Status, receipt.ErrorCode, receipt.RowsAffected, receipt.LastInsertID, receipt.Applied)
	}
	// Only PUT has a known outcome before mutation. Its receipt rolls back
	// with the mutation; conflicts still require validating the stored row.
	claimed := false
	if command.Operation == "put" {
		result, err := writeReceipt(insertMutationReceipt + " ON CONFLICT(kind, request_id) DO NOTHING")
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n != 0 && n != 1 {
			return fmt.Errorf("unexpected KV PUT receipt count: %d", n)
		}
		claimed = n == 1
	}
	if !claimed {
		row, err := queryKVRow(ctx, tx, prepared, receiptQuery(), types.MutationKV, command.RequestID)
		if err != nil {
			return err
		}
		existing, err := scanReceipt(row, m.idempotencyWindow)
		if err == nil && slot > existing.receipt.RetryThroughSlot {
			if err := m.flushPendingSQLReceipts(ctx, tx, prepared); err != nil {
				return err
			}
			if err := m.pruneReceipts(ctx, tx, prepared, slot); err != nil {
				return err
			}
			if command.Operation == "put" {
				result, err := writeReceipt(insertMutationReceipt + " ON CONFLICT(kind, request_id) DO NOTHING")
				if err != nil {
					return err
				}
				n, err := result.RowsAffected()
				if err != nil {
					return err
				}
				if n != 1 {
					return fmt.Errorf("KV PUT conflict after pruning expired receipt")
				}
				claimed = true
			} else {
				err = sql.ErrNoRows
			}
		}
		if !claimed && err != sql.ErrNoRows {
			return err
		}
		if !claimed && command.Operation == "put" {
			return fmt.Errorf("KV PUT conflict without receipt")
		}
	}
	if err := expiry.prune(ctx, tx, prepared, command.ObservedAtUnixMS); err != nil {
		return fmt.Errorf("prune expired KV entries: %w", err)
	}
	const upsert = `INSERT INTO _rhiza_kv(key, value, expires_at_unix_ms) VALUES (?, ?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value, expires_at_unix_ms=excluded.expires_at_unix_ms`
	switch command.Operation {
	case "put":
		_, err = execKV(ctx, tx, prepared, upsert, command.Key, value, command.ExpiresAtUnixMS)
	case "delete":
		var affected sql.Result
		affected, err = execKV(ctx, tx, prepared, `DELETE FROM _rhiza_kv WHERE key = ?`, command.Key)
		if err == nil {
			var rows int64
			rows, err = affected.RowsAffected()
			receipt.Applied = rows > 0
		}
	case "cas":
		var current []byte
		var expires int64
		row, queryErr := queryKVRow(ctx, tx, prepared, "SELECT value, expires_at_unix_ms FROM _rhiza_kv WHERE key = ?", command.Key)
		if queryErr != nil {
			return queryErr
		}
		lookupErr := row.Scan(&current, &expires)
		exists := lookupErr == nil && (expires == 0 || expires > command.ObservedAtUnixMS)
		if lookupErr != nil && lookupErr != sql.ErrNoRows {
			return lookupErr
		}
		receipt.Applied = exists == command.ExpectedExists && (!exists || bytes.Equal(current, command.Expected))
		if receipt.Applied {
			_, err = execKV(ctx, tx, prepared, upsert, command.Key, value, command.ExpiresAtUnixMS)
		}
	}
	if err != nil {
		return err
	}
	if !claimed {
		if _, err := writeReceipt(insertMutationReceipt); err != nil {
			return err
		}
	}
	m.noteInsertedReceiptSlot(slot)
	if originalsPolicy(m.materializationPolicy) {
		item, err := types.EncodeManagedKVBatchItem(command)
		if err != nil {
			return err
		}
		return insertRequestOriginal(ctx, tx, prepared, types.MutationKV, command.RequestID, slot, batchIndex, item)
	}
	return nil
}

// KVGet reads a non-expired value from the local materialized state.
func (m *Materializer) KVGet(ctx context.Context, key string, now time.Time) ([]byte, bool, error) {
	if m.managedProtocol != "" {
		value, found, _, err := m.KVGetAt(ctx, key, now)
		return value, found, err
	}
	reader, err := m.reader()
	if err != nil {
		return nil, false, err
	}
	var value []byte
	err = reader.QueryRowContext(ctx, `SELECT value FROM _rhiza_kv WHERE key = ? AND (expires_at_unix_ms = 0 OR expires_at_unix_ms > ?)`, key, now.UnixMilli()).Scan(&value)
	if err == sql.ErrNoRows {
		return nil, false, nil
	}
	return value, err == nil, err
}

// The reader pool owns one reference. Queries borrow under m.mu, but run
// unlocked. Do not block retirement on Stmt.Close while an active query
// may be waiting for a pool connection or calling into a caller context.
type kvReadStatement struct {
	stmt    *sql.Stmt
	receipt *sql.Stmt
	slot    *sql.Stmt
	refs    atomic.Int64
}

func (m *Materializer) borrowKVRead() *kvReadStatement {
	m.receiptMu.RLock()
	defer m.receiptMu.RUnlock()
	read := m.kvRead
	if read != nil {
		read.refs.Add(1)
	}
	return read
}

func (s *kvReadStatement) release() {
	if s.refs.Add(-1) == 0 {
		_ = s.stmt.Close()
		_ = s.receipt.Close()
		_ = s.slot.Close()
	}
}

// Unary + on the bound UnixMilli value keeps SQLite from replanning for
// each expiry binding without changing the value or either indexed column.
const kvGetAtSQL = "SELECT meta.value, kv.key IS NOT NULL, kv.value " +
	"FROM _rhiza_meta AS meta LEFT JOIN _rhiza_kv AS kv " +
	"ON kv.key = ? AND (kv.expires_at_unix_ms = 0 OR kv.expires_at_unix_ms > +?) " +
	"WHERE meta.key = 'applied_slot'"

// KVGetAt reads a value and the applied slot from one SQLite snapshot.
func (m *Materializer) KVGetAt(ctx context.Context, key string, now time.Time) ([]byte, bool, uint64, error) {
	if m.managedProtocol != "" {
		return m.managedKVGetAt(ctx, key, now)
	}
	read := m.borrowKVRead()
	if read == nil {
		return nil, false, 0, sql.ErrConnDone
	}
	defer read.release()
	var slotText string
	var found bool
	var value []byte
	err := read.stmt.QueryRowContext(ctx, key, now.UnixMilli()).Scan(&slotText, &found, &value)
	if err != nil {
		return nil, false, 0, err
	}
	slot, err := strconv.ParseUint(slotText, 10, 64)
	if err != nil {
		return nil, false, 0, err
	}
	return value, found, slot, nil
}

func (m *Materializer) KVRequestMatches(ctx context.Context, command types.KVCommand) (bool, error) {
	fingerprint, err := m.kvFingerprint(command)
	if err != nil {
		return false, err
	}
	matches, _, err := m.requestMatches(ctx, types.MutationKV, command.RequestID, fingerprint)
	return matches, err
}

// KVRequestStatus returns the retained receipt and fingerprint match in one lookup.
func (m *Materializer) KVRequestStatus(ctx context.Context, command types.KVCommand) (types.MutationReceipt, bool, bool, error) {
	fingerprint, err := types.KVFingerprint(command)
	if err != nil {
		return types.MutationReceipt{}, false, false, err
	}
	return m.requestStatus(ctx, types.MutationKV, command.RequestID, fingerprint)
}

// NotifyRequestMatches checks whether a request ID is unused or has identical content.
func (m *Materializer) NotifyRequestMatches(ctx context.Context, command types.NotifyCommand) (bool, error) {
	fingerprint, err := types.NotifyFingerprint(command)
	if err != nil {
		return false, err
	}
	matches, _, err := m.requestMatches(ctx, types.MutationNotify, command.RequestID, fingerprint)
	return matches, err
}

// ValidateSQLCommand validates the replicated SQL trust boundary.
func (m *Materializer) Query(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error) {
	if m.managedProtocol != "" {
		return nil, fmt.Errorf("mixed reads require bounded QueryResult")
	}
	if err := validatePublicSQL(query); err != nil {
		return nil, err
	}
	reader, err := m.reader()
	if err != nil {
		return nil, err
	}
	return reader.QueryContext(ctx, query, args...)
}

// queryContextCause preserves both actual SQLite interruption and its completed
// call context. Other driver errors must not become cancellation after the fact.
func queryContextCause(ctx context.Context, err error) error {
	if errors.Is(err, sqlite3.INTERRUPT) && ctx.Err() != nil {
		return errors.Join(err, ctx.Err())
	}
	return err
}

// QueryResult executes a bounded read query and materializes its result.
func (m *Materializer) QueryResult(ctx context.Context, query string, args []any) (types.SQLStatementResult, error) {
	if m.managedProtocol != "" {
		result, _, err := m.QueryResultAt(ctx, query, args)
		return result, err
	}
	if strings.TrimSpace(query) == "" || len(query) > MaxSQLBytes {
		return types.SQLStatementResult{}, fmt.Errorf("invalid SQL query")
	}
	if err := validatePublicSQL(query); err != nil {
		return types.SQLStatementResult{}, err
	}
	normalized, err := NormalizeSQLArgs(args)
	if err != nil {
		return types.SQLStatementResult{}, err
	}
	rows, err := m.Query(ctx, query, normalized...)
	if err != nil {
		return types.SQLStatementResult{}, queryContextCause(ctx, err)
	}
	defer rows.Close()
	result, err := collectRows(rows, MaxReturningRows)
	if err != nil {
		return types.SQLStatementResult{}, queryContextCause(ctx, err)
	}
	if err := checkQueryJSONBudget(result, MaxResultBytes); err != nil {
		return types.SQLStatementResult{}, err
	}
	return result, nil
}

// QueryResultAt executes a bounded read query and returns its applied slot from
// the same SQLite snapshot.
func (m *Materializer) QueryResultAt(ctx context.Context, query string, args []any) (_ types.SQLStatementResult, _ uint64, resultErr error) {
	if strings.TrimSpace(query) == "" || len(query) > MaxSQLBytes {
		return types.SQLStatementResult{}, 0, fmt.Errorf("invalid SQL query")
	}
	if err := validatePublicSQL(query); err != nil {
		return types.SQLStatementResult{}, 0, err
	}
	normalized, err := NormalizeSQLArgs(args)
	if err != nil {
		return types.SQLStatementResult{}, 0, err
	}
	rowLimit, byteLimit := MaxReturningRows, MaxResultBytes
	if limits, ok := partitionread.ForQuery(ctx, query, args); ok {
		rowLimit, byteLimit = limits.Rows, limits.Bytes
	}
	snapshot, err := m.beginSQLiteReadSnapshot(ctx)
	if err != nil {
		return types.SQLStatementResult{}, 0, queryContextCause(ctx, err)
	}
	relay := snapshot.relay
	defer func() {
		_ = snapshot.Close()
		resultErr = relay.mapError(resultErr)
	}()
	var rows *sql.Rows
	if snapshot.tx != nil {
		rows, err = snapshot.tx.QueryContext(relay.ctx, query, normalized...)
	} else {
		rows, err = snapshot.conn.QueryContext(relay.ctx, query, normalized...)
	}
	if err != nil {
		return types.SQLStatementResult{}, 0, err
	}
	defer rows.Close()
	result, err := collectRowsWithBudget(rows, &resultBudget{
		rows: rowLimit, rowLimit: rowLimit, bytes: byteLimit - maxSQLStatementCharge, limit: byteLimit,
	}, nil)
	if err != nil {
		return types.SQLStatementResult{}, 0, err
	}
	if err := checkQueryJSONBudget(result, byteLimit); err != nil {
		return types.SQLStatementResult{}, 0, err
	}
	return result, snapshot.index, nil
}

func (m *Materializer) reader() (*sql.DB, error) {
	m.receiptMu.RLock()
	defer m.receiptMu.RUnlock()
	if len(m.readers) == 0 || m.readers[0] == nil {
		return nil, sql.ErrConnDone
	}
	return m.readers[0], nil
}

func (m *Materializer) queryRow(ctx context.Context, query string, args ...interface{}) *sql.Row {
	m.receiptMu.RLock()
	var reader *sql.DB
	if len(m.readers) > 0 && m.readers[0] != nil {
		reader = m.readers[0]
	} else {
		reader = m.db
	}
	m.receiptMu.RUnlock()

	return reader.QueryRowContext(ctx, query, args...)
}

// Snapshot is unavailable for the combined store; use CheckpointFilesAt.
func (m *Materializer) Tip() uint64 {
	m.receiptMu.RLock()
	defer m.receiptMu.RUnlock()
	return m.tip
}

// StateTip returns the last slot that changed user-visible state.
func (m *Materializer) StateTip() uint64 {
	m.receiptMu.RLock()
	defer m.receiptMu.RUnlock()
	return m.stateTip
}

// Close closes all connections.
func (m *Materializer) Close() error {
	m.stopSQLiteCheckpoints()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.notifyStopOnce.Do(func() { close(m.notifyStop) })
	m.notifyWG.Wait()
	m.notifyMu.Lock()
	for id, sub := range m.subs {
		close(sub.ch)
		delete(m.subs, id)
	}
	for id, w := range m.tipSubs {
		close(w.ch)
		delete(m.tipSubs, id)
		if w.tables != nil {
			m.tableWatchers.Add(-1)
		}
	}
	m.notifyMu.Unlock()
	err := m.closeConnections()
	if localtesthooks.Enabled {
		localtesthooks.Hit("materializer:close:complete")
	}
	return err
}

func (m *Materializer) closeConnections() error {
	// Caller owns m.mu exclusively, so no new checkpoint or snapshot can
	// register while retirement waits. Completion does not need m.mu.
	m.walCheckpointIO.Wait()
	m.snapshotPins.Wait()
	m.managedSchemaVersion.Store(0)
	m.receiptMu.Lock()
	graph := m.graph
	m.graph = nil
	kvRead := m.kvRead
	m.kvRead = nil
	readers := m.readers
	m.readers = nil
	m.receiptMu.Unlock()
	var graphErr error
	if graph != nil {
		graphErr = graph.close()
	}
	closeReaders := func() {
		for _, r := range readers {
			if r != nil {
				r.Close()
			}
		}
		readers = nil
	}
	if kvRead != nil {
		// Preparing the read opens a read-only connection. Retire it before
		// the last writable handle so SQLite can checkpoint on close before
		// restore moves the main file and removes its WAL sidecars.
		kvRead.release()
		closeReaders()
	}
	if m.db != nil {
		m.db.Close()
		m.db = nil
	}
	if m.writer != nil {
		m.writer.Close()
		m.writer = nil
	}
	if readers != nil {
		closeReaders()
	}
	return graphErr
}

// Health check
func (m *Materializer) Health(ctx context.Context) error {
	// Start the SQLite probe budget after waiting for an Apply lock.
	if m.managedProtocol != "" {
		m.mu.RLock()
		defer m.mu.RUnlock()
		ctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		if err := m.sqlReceiptReadLocked(); err != nil {
			return err
		}
		if m.db == nil {
			return sql.ErrConnDone
		}
		return m.db.PingContext(ctx)
	}
	if err := m.graphHealth(); err != nil {
		return err
	}
	m.mu.RLock()
	ctx, cancel := context.WithTimeout(ctx, 1*time.Second)
	defer cancel()
	db := m.db
	if db == nil {
		m.mu.RUnlock()
		return fmt.Errorf("SQLite materializer is not open")
	}
	err := db.PingContext(ctx)
	m.mu.RUnlock()
	if err != nil {
		return err
	}
	return m.graphHealth()
}
