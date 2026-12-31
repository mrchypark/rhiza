// Package partitionclient provides lightweight read-only, single-partition projections.
package partitionclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mrchypark/rhiza/internal/queryapi"
	"github.com/ncruces/go-sqlite3"
)

// QueryRequest and QueryResponse are aliases of the same SQL types as
// pkg/network, so callers need not import the peer transport for local reads.
type QueryRequest = queryapi.QueryRequest
type QueryResponse = queryapi.QueryResponse

// These sentinel errors match their pkg/network counterparts.
var (
	ErrNotReady       = queryapi.ErrNotReady
	ErrInvalidRequest = queryapi.ErrInvalidRequest
)

// Snapshot is a complete, deterministically ordered projection at Slot.
// SourceID binds the cluster, generation and projection definition.
type Snapshot struct {
	SourceID, Partition, Table string
	Slot                       uint64
	Columns                    []string
	Rows                       [][]any
}

// Source must perform a fresh linearizable read on every call and return
// only authorized rows. The returned snapshot must not be mutated concurrently.
type Source func(context.Context) (Snapshot, error)

type view struct {
	Snapshot
	indexes []IndexSpec
	kv      map[string][]byte
	db      *sqlite3.Conn // guarded by Learner.sqlGate
	dbPath  string        // non-empty for file-backed view DB; guarded by Learner.sqlGate
}

func removeDBFiles(dbPath string) error {
	if dbPath == "" {
		return nil
	}
	var errs []error
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		if err := os.Remove(dbPath + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (v *view) closeDB() error {
	if v == nil {
		return nil
	}
	var closeErr, rmErr error
	if v.db != nil {
		closeErr = v.db.Close()
		v.db = nil
	}
	if v.dbPath != "" {
		rmErr = removeDBFiles(v.dbPath)
		if rmErr == nil {
			v.dbPath = ""
		}
	}
	return errors.Join(closeErr, rmErr)
}

// Learner never votes. Local readers need not wait for a remote refresh.
type Learner struct {
	partition, table string
	source           Source
	guard            *serviceGuard
	refreshing       chan struct{}
	current          atomic.Pointer[view]
	indexes          atomic.Pointer[[]IndexSpec]
	dataDir          atomic.Pointer[string]
	statusMu         sync.Mutex
	lastRefresh      time.Time
	lastError        string
	sqlGate          chan struct{}
	closed           atomic.Bool
}

// SetDataDir configures a directory for ephemeral file-backed SQLite view
// databases instead of :memory:, and resets any currently open SQLite handle so
// subsequent queries rebuild in the new location. Passing an empty string
// reverts subsequent view materializations to :memory:.
//
// View files are removed when superseded or closed. Callers that want cleanup
// of orphaned partition-view-*.db* files after a hard crash (SIGKILL/OOM)
// should use a dedicated directory per learner and sweep it at startup before
// creating learners. Note that SetDataDir only moves the SQLite view database
// file to disk; snapshot rows (view.Rows, view.kv) and SQLite temp_store=MEMORY
// still reside in process memory.
func (l *Learner) SetDataDir(dir string) error {
	if l.closed.Load() {
		return ErrNotReady
	}
	if dir != "" && strings.TrimSpace(dir) == "" {
		return errors.New("invalid partition data directory")
	}
	var absPtr *string
	if dir != "" {
		abs, err := filepath.Abs(dir)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(abs, 0o700); err != nil {
			return err
		}
		probe, err := os.CreateTemp(abs, ".rhiza-write-probe-*")
		if err != nil {
			return fmt.Errorf("partition data directory not writable: %w", err)
		}
		probeName := probe.Name()
		probeErr := errors.Join(probe.Close(), os.Remove(probeName))
		if probeErr != nil {
			return fmt.Errorf("partition data directory probe cleanup failed: %w", probeErr)
		}
		absPtr = &abs
	}
	l.sqlGate <- struct{}{}
	defer func() { <-l.sqlGate }()
	if l.closed.Load() {
		return ErrNotReady
	}
	l.dataDir.Store(absPtr)
	if v := l.current.Load(); v != nil {
		return v.closeDB()
	}
	return nil
}

func NewLearner(partition, table string, source Source) (*Learner, error) {
	if partition == "" || !validName(table) || source == nil {
		return nil, errors.New("invalid partition learner configuration")
	}
	return &Learner{partition: partition, table: table, source: source, refreshing: make(chan struct{}, 1), sqlGate: make(chan struct{}, 1)}, nil
}

func validName(s string) bool {
	return s != "" && !strings.ContainsRune(s, 0) && !strings.HasPrefix(strings.ToLower(s), "sqlite_")
}

// Sync atomically replaces the complete view. Only a guarded learner accepts
// the operator's verified one-way replacement of the original cluster.
// If the new snapshot commits successfully, Status().LastError is cleared even
// if Sync returns a subsequent error from closing/removing the superseded view DB.
func (l *Learner) Sync(ctx context.Context) (syncErr error) {
	select {
	case l.refreshing <- struct{}{}:
		defer func() { <-l.refreshing }()
	case <-ctx.Done():
		return ctx.Err()
	}
	committed := false
	defer func() {
		if !committed {
			l.recordSync(syncErr)
		} else {
			l.recordSync(nil)
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	if l.closed.Load() {
		return ErrNotReady
	}
	var before selection
	var err error
	if l.guard != nil {
		before, err = l.guard.resolve(ctx)
		if err != nil {
			return err
		}
	}
	s, err := l.source(ctx)
	if err != nil {
		return err
	}
	if s.SourceID == "" || s.Partition != l.partition || s.Table != l.table {
		return errors.New("partition source mismatch")
	}
	if l.guard != nil {
		after, err := l.guard.resolve(ctx)
		if err != nil {
			return err
		}
		if before != after || !guardedID(s.SourceID, after.uid) {
			return errors.New("partition Service changed or sent a mismatched source")
		}
	}
	old := l.current.Load()
	if old != nil {
		replaced := l.guard != nil && before.uid != l.guard.original && guardedID(old.SourceID, l.guard.original)
		if replaced && strings.HasPrefix(old.SourceID, "native-kv-v1:") != strings.HasPrefix(s.SourceID, "native-kv-v1:") {
			return errors.New("partition source kind changed")
		}
		if !slices.Equal(s.Columns, old.Columns) || !replaced && (old.SourceID != s.SourceID || s.Slot < old.Slot) {
			return errors.New("partition lineage mismatch")
		}
		if !replaced && s.Slot == old.Slot && !nativeExpiryOnly(old.Snapshot, s, time.Now()) {
			if !reflect.DeepEqual(s.Rows, old.Rows) {
				return errors.New("conflicting partition snapshot")
			}
			if l.closed.Load() {
				return ErrNotReady
			}
			if err := checkNativeRefresh(s, time.Now()); err != nil {
				return err
			}
			return ctx.Err()
		}
	}
	next, err := copyView(s)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case l.sqlGate <- struct{}{}:
		defer func() { <-l.sqlGate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if l.closed.Load() {
		return ErrNotReady
	}
	if ptr := l.indexes.Load(); ptr != nil {
		next.indexes = cloneIndexSpecs(*ptr)
	}
	if err := checkNativeRefresh(next.Snapshot, time.Now()); err != nil {
		return err
	}
	l.current.Store(next)
	committed = true
	if old != nil {
		return old.closeDB()
	}
	return nil
}

// Close releases the local SQL database. It does not wait for a network refresh.
func (l *Learner) Close() error {
	l.sqlGate <- struct{}{}
	defer func() { <-l.sqlGate }()
	l.closed.Store(true)
	if old := l.current.Swap(nil); old != nil {
		return old.closeDB()
	}
	return nil
}

func partitionColumn(columns []string) (int, error) {
	index := -1
	for i, name := range columns {
		if strings.EqualFold(name, "partition_id") {
			if name != "partition_id" || index != -1 {
				return -1, errors.New("expected exactly one lowercase partition_id")
			}
			index = i
		}
	}
	if index < 0 {
		return -1, errors.New("missing partition_id")
	}
	return index, nil
}

func copyView(s Snapshot) (*view, error) {
	p, err := partitionColumn(s.Columns)
	if err != nil {
		return nil, err
	}
	names := make(map[string]bool)
	for _, c := range s.Columns {
		name := strings.ToLower(c)
		if !validName(c) || names[name] {
			return nil, errors.New("invalid projection column")
		}
		names[name] = true
	}
	v := &view{Snapshot: s}
	v.Columns = slices.Clone(s.Columns)
	v.Rows = slices.Clone(s.Rows)
	k, b := slices.Index(s.Columns, "key"), slices.Index(s.Columns, "value")
	if k >= 0 && b >= 0 {
		v.kv = make(map[string][]byte, len(s.Rows))
	}
	for i, row := range s.Rows {
		if len(row) != len(s.Columns) || row[p] != s.Partition {
			return nil, errors.New("invalid partition row")
		}
		cells := slices.Clone(row)
		for j, x := range row {
			switch a := x.(type) {
			case nil, int64, string:
			case float64:
				if math.IsNaN(a) || math.IsInf(a, 0) {
					return nil, errors.New("nonfinite partition cell")
				}
			case []byte:
				cells[j] = bytes.Clone(a)
			default:
				return nil, errors.New("unsupported partition cell")
			}
		}
		v.Rows[i] = cells
		if v.kv != nil {
			key, keyOK := cells[k].(string)
			val, valOK := cells[b].([]byte)
			if _, dup := v.kv[key]; dup || !keyOK || !valOK {
				v.kv = nil
			} else {
				v.kv[key] = val
			}
		}
	}
	return v, nil
}

func (l *Learner) read(ctx context.Context, consistency string) (*view, error) {
	switch consistency {
	case "local":
	case "linearizable":
		if err := l.Sync(ctx); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("%w: explicit local or linearizable required", ErrInvalidRequest)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	v := l.readableView()
	if v == nil {
		return nil, ErrNotReady
	}
	return v, nil
}

// Get requires unique TEXT keys and BLOB values.
func (l *Learner) Get(ctx context.Context, key, consistency string) ([]byte, bool, error) {
	v, err := l.read(ctx, consistency)
	if err != nil {
		return nil, false, err
	}
	if v.kv == nil {
		return nil, false, errors.New("projection requires unique TEXT key and BLOB value")
	}
	data, ok := v.kv[key]
	return bytes.Clone(data), ok, nil
}

func bind(stmt *sqlite3.Stmt, args []any) error {
	if len(args) != stmt.BindCount() {
		return errors.New("invalid SQL argument count")
	}
	for i, arg := range args {
		var err error
		switch x := arg.(type) {
		case nil:
			err = stmt.BindNull(i + 1)
		case int:
			err = stmt.BindInt(i+1, x)
		case int64:
			err = stmt.BindInt64(i+1, x)
		case float64:
			err = stmt.BindFloat(i+1, x)
		case string:
			err = stmt.BindText(i+1, x)
		case []byte:
			if len(x) == 0 {
				err = stmt.BindZeroBlob(i+1, 0)
			} else {
				err = stmt.BindBlob(i+1, x)
			}
		default:
			return errors.New("unsupported SQL argument")
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func quote(s string) string { return "\"" + strings.ReplaceAll(s, "\"", "\"\"") + "\"" }

func (v *view) populate(db *sqlite3.Conn) error {
	cols := make([]string, len(v.Columns))
	for i, name := range v.Columns {
		cols[i] = quote(name)
	}
	if err := db.Exec("PRAGMA temp_store=MEMORY; PRAGMA synchronous=OFF; PRAGMA journal_mode=MEMORY"); err != nil {
		return err
	}
	if err := db.Exec("BEGIN IMMEDIATE"); err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			// Clear any active interrupt so ROLLBACK completes cleanly after timeout/cancel.
			db.SetInterrupt(context.Background())
			_ = db.Exec("ROLLBACK")
		}
	}()
	if err := db.Exec("CREATE TABLE " + quote(v.Table) + "(" + strings.Join(cols, ",") + ")"); err != nil {
		return err
	}
	insert, _, err := db.Prepare("INSERT INTO " + quote(v.Table) + " VALUES (?" + strings.Repeat(",?", len(cols)-1) + ")")
	if err != nil {
		return err
	}
	defer insert.Close()
	for _, row := range v.Rows {
		if err := bind(insert, row); err != nil {
			return err
		}
		if err := insert.Exec(); err != nil {
			return err
		}
	}
	for _, idx := range v.indexes {
		if err := execIndex(db, v.Table, idx); err != nil {
			return err
		}
	}
	if err := db.Exec("COMMIT"); err != nil {
		return err
	}
	committed = true
	return nil
}

func (v *view) authorize(action sqlite3.AuthorizerActionCode, object, name, database, inner string) sqlite3.AuthorizerReturnCode {
	switch action {
	case sqlite3.AUTH_SELECT:
		return sqlite3.AUTH_OK
	case sqlite3.AUTH_READ:
		// SQLite omits the database for table-only reads such as count(*).
		if (database == "main" || (database == "" && name == "")) && object == v.Table && inner == "" {
			return sqlite3.AUTH_OK
		}
	case sqlite3.AUTH_FUNCTION:
		switch strings.ToLower(name) {
		case "count", "max", "min", "sum", "avg", "coalesce", "length", "lower", "upper", "hex", "typeof", "like", "abs", "substr":
			return sqlite3.AUTH_OK
		}
	}
	return sqlite3.AUTH_DENY
}

// Query runs one read-only statement on the isolated projection. No source
// database file, source indexes, triggers, extensions or other tables are
// attached; when SetDataDir is configured, the projection is materialized into
// an ephemeral file-backed SQLite database in that directory.
// SQLite storage classes are retained, but the source's declared affinities,
// rowids and column collations are not. Use explicit casts, keys and COLLATE
// clauses when the result depends on them.
func (l *Learner) Query(ctx context.Context, req QueryRequest) (QueryResponse, error) {
	var zero QueryResponse
	if len(req.SQL) > 256<<10 || strings.ContainsRune(req.SQL, 0) {
		return zero, ErrInvalidRequest
	}
	_, err := l.read(ctx, req.Consistency)
	if err != nil {
		return zero, err
	}
	parentCtx := ctx
	select {
	case l.sqlGate <- struct{}{}:
		defer func() { <-l.sqlGate }()
	case <-parentCtx.Done():
		return zero, parentCtx.Err()
	}
	v := l.readableView()
	if v == nil {
		return zero, ErrNotReady
	}
	if v.db == nil {
		if v.dbPath != "" {
			if err := removeDBFiles(v.dbPath); err == nil {
				v.dbPath = ""
			}
		}
		dsn := ":memory:"
		var dbPath string
		if p := l.dataDir.Load(); p != nil && *p != "" {
			f, err := os.CreateTemp(*p, "partition-view-*.db")
			if err != nil {
				return zero, err
			}
			dbPath = f.Name()
			if err := f.Close(); err != nil {
				return zero, errors.Join(err, removeDBFiles(dbPath))
			}
			dsn = dbPath
		}
		db, err := sqlite3.Open(dsn)
		if err != nil {
			return zero, errors.Join(err, removeDBFiles(dbPath))
		}
		buildCtx, buildCancel := context.WithTimeout(parentCtx, 30*time.Second)
		db.SetInterrupt(buildCtx)
		db.Limit(sqlite3.LIMIT_LENGTH, 8<<20)
		db.Limit(sqlite3.LIMIT_VARIABLE_NUMBER, 999)
		if err := v.populate(db); err != nil {
			buildCancel()
			return zero, errors.Join(err, db.Close(), removeDBFiles(dbPath))
		}
		buildCancel()
		if err := db.SetAuthorizer(v.authorize); err != nil {
			return zero, errors.Join(err, db.Close(), removeDBFiles(dbPath))
		}
		v.db = db
		v.dbPath = dbPath
	}
	ctx, cancel := context.WithTimeout(parentCtx, 2*time.Second)
	defer cancel()
	v.db.SetInterrupt(ctx)
	defer v.db.SetInterrupt(context.Background())
	stmt, tail, err := v.db.Prepare(req.SQL)
	if err != nil {
		return zero, err
	}
	if stmt == nil {
		return zero, ErrInvalidRequest
	}
	defer stmt.Close()
	if !stmt.ReadOnly() || strings.TrimSpace(tail) != "" || stmt.ColumnCount() == 0 {
		return zero, ErrInvalidRequest
	}
	if err := bind(stmt, req.Args); err != nil {
		return zero, err
	}
	out := QueryResponse{Columns: make([]string, stmt.ColumnCount()), AppliedSlot: v.Slot, ConsensusTip: v.Slot}
	for i := range out.Columns {
		out.Columns[i] = stmt.ColumnName(i)
	}
	budget := 8 << 20
	for stmt.Step() {
		// SQLite limits individual values, not a projection that repeats
		// one large value. Count SQLite-owned bytes before Columns copies.
		budget -= len(out.Columns) * 16
		for i := 0; budget >= 0 && i < len(out.Columns); i++ {
			switch stmt.ColumnType(i) {
			case sqlite3.BLOB:
				budget -= len(stmt.ColumnRawBlob(i))
			case sqlite3.TEXT:
				budget -= len(stmt.ColumnRawText(i))
			}
		}
		if err := stmt.Err(); err != nil {
			return zero, err
		}
		if budget < 0 {
			return zero, errors.New("partition result too large")
		}
		row := make([]any, len(out.Columns))
		if err := stmt.Columns(row...); err != nil {
			return zero, err
		}
		out.Rows = append(out.Rows, row)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := stmt.Err(); err != nil {
		return zero, err
	}
	return out, nil
}
