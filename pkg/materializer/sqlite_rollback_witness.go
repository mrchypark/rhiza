package materializer

import (
	"container/list"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
)

const maxWriterCachedStmts = 256

var (
	writerConnMu    sync.Mutex
	writerConnByRaw = make(map[*sqlite3.Conn]*rollbackWitnessConn)
)

func registerRollbackWitnessConn(raw *sqlite3.Conn, w *rollbackWitnessConn) {
	writerConnMu.Lock()
	writerConnByRaw[raw] = w
	writerConnMu.Unlock()
}

func unregisterRollbackWitnessConn(raw *sqlite3.Conn) {
	writerConnMu.Lock()
	delete(writerConnByRaw, raw)
	writerConnMu.Unlock()
}

func lookupRollbackWitnessConn(raw *sqlite3.Conn) *rollbackWitnessConn {
	writerConnMu.Lock()
	w := writerConnByRaw[raw]
	writerConnMu.Unlock()
	return w
}

// openRollbackWitnessSQLite wraps only the single writer connection. Its
// transaction boundary suppresses a redundant ROLLBACK after SQLite has
// already ended the transaction through an error.
func openRollbackWitnessSQLite(dsn string, init func(*sqlite3.Conn) error) (*sql.DB, error) {
	connector, err := (&sqlite3driver.SQLite{}).OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(&rollbackWitnessConnector{Connector: connector, init: init}), nil
}

type rollbackWitnessConnector struct {
	driver.Connector
	init func(*sqlite3.Conn) error
}

func (c *rollbackWitnessConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	sqliteConn, ok := conn.(sqlite3driver.Conn)
	if !ok {
		_ = conn.Close()
		return nil, fmt.Errorf("unexpected SQLite driver connection %T", conn)
	}
	raw := sqliteConn.Raw()
	if err := c.init(raw); err != nil {
		_ = conn.Close()
		return nil, err
	}
	w := &rollbackWitnessConn{
		Conn:        sqliteConn,
		cachedStmts: make(map[string]*cachedDriverStmt),
		stmtLRU:     list.New(),
	}
	if err := w.initAuthorizerAndHooks(); err != nil {
		_ = w.Close()
		return nil, err
	}
	return w, nil
}

type cachedDriverStmt struct {
	query string
	stmt  driver.Stmt
	elem  *list.Element
}

type rollbackWitnessConn struct {
	sqlite3driver.Conn
	mu          sync.Mutex
	tx          *rollbackWitnessTx
	retire      bool
	stmtErr     error
	stmtFailed  bool
	autoSkipped bool
	closed      bool

	auth  writerAuthorizer
	rowID rowIDWatcher

	cachedUnsupported   map[string]bool
	cachedSchemaVersion int64
	schemaDirty         bool
	schemaVersionStmt   *sqlite3.Stmt

	cachedStmts map[string]*cachedDriverStmt
	stmtLRU     *list.List
	cacheGen    uint64

	stmtCacheHits      atomic.Uint64
	stmtCacheMisses    atomic.Uint64
	authRefreshCount   atomic.Uint64
	setAuthorizerCount atomic.Uint64
	savepointCount     atomic.Uint64
}

func (c *rollbackWitnessConn) initAuthorizerAndHooks() error {
	raw := c.Conn.Raw()
	registerRollbackWitnessConn(raw, c)
	if err := c.auth.install(raw); err != nil {
		return err
	}
	c.setAuthorizerCount.Add(1)
	c.rowID.install(raw)
	return nil
}

func (c *rollbackWitnessConn) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	closeErr := c.invalidateStmtCache()
	if c.schemaVersionStmt != nil {
		closeErr = errors.Join(closeErr, c.schemaVersionStmt.Close())
		c.schemaVersionStmt = nil
	}
	unregisterRollbackWitnessConn(c.Conn.Raw())
	return errors.Join(c.Conn.Close(), closeErr)
}

func (c *rollbackWitnessConn) invalidateStmtCache() error {
	c.mu.Lock()
	c.cacheGen++
	var stmts []driver.Stmt
	if len(c.cachedStmts) > 0 {
		stmts = make([]driver.Stmt, 0, len(c.cachedStmts))
		for _, entry := range c.cachedStmts {
			stmts = append(stmts, entry.stmt)
		}
		clear(c.cachedStmts)
		c.stmtLRU.Init()
	}
	c.mu.Unlock()
	var err error
	for _, stmt := range stmts {
		err = errors.Join(err, stmt.Close())
	}
	return err
}

func (c *rollbackWitnessConn) popCachedStmt(query string) (driver.Stmt, uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	gen := c.cacheGen
	if c.closed {
		return nil, gen, false
	}
	entry, ok := c.cachedStmts[query]
	if !ok {
		return nil, gen, false
	}
	delete(c.cachedStmts, query)
	c.stmtLRU.Remove(entry.elem)
	return entry.stmt, gen, true
}

func (c *rollbackWitnessConn) putCachedStmt(query string, gen uint64, stmt driver.Stmt) (bool, error) {
	var evicted driver.Stmt
	c.mu.Lock()
	if c.closed || c.retire || c.stmtFailed || gen != c.cacheGen {
		c.mu.Unlock()
		return false, nil
	}
	if _, exists := c.cachedStmts[query]; exists {
		c.mu.Unlock()
		return false, nil
	}
	if c.stmtLRU.Len() >= maxWriterCachedStmts {
		if back := c.stmtLRU.Back(); back != nil {
			old := back.Value.(*cachedDriverStmt)
			delete(c.cachedStmts, old.query)
			c.stmtLRU.Remove(back)
			evicted = old.stmt
		}
	}
	entry := &cachedDriverStmt{query: query, stmt: stmt}
	entry.elem = c.stmtLRU.PushFront(entry)
	c.cachedStmts[query] = entry
	c.mu.Unlock()
	if evicted != nil {
		return true, evicted.Close()
	}
	return true, nil
}

type rollbackWitnessTx struct {
	driver.Tx
	catalog         applyCatalog
	owner           *rollbackWitnessConn
	hasReset        bool
	armed           bool
	commitAttempted bool
	done            bool
}

func (c *rollbackWitnessConn) Begin() (driver.Tx, error) {
	tx, err := c.Conn.Begin()
	if err != nil {
		return nil, err
	}
	return c.track(tx, false), nil
}

func (c *rollbackWitnessConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.Conn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return c.track(tx, opts.ReadOnly), nil
}

func (c *rollbackWitnessConn) track(tx driver.Tx, hasReset bool) driver.Tx {
	wrapped := &rollbackWitnessTx{Tx: tx, owner: c, hasReset: hasReset}
	c.mu.Lock()
	c.tx = wrapped
	c.mu.Unlock()
	return wrapped
}

// armAutoRollback records the exact owned transaction only after an apply
// failure and before Go cleanup. A missing or active native transaction never
// authorizes skipping ROLLBACK.
func (c *rollbackWitnessConn) armAutoRollback() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	tx := c.tx
	if tx == nil || tx.done || tx.commitAttempted || tx.hasReset {
		return false
	}
	tx.armed = c.Conn.Raw().GetAutocommit()
	return tx.armed
}

func (c *rollbackWitnessConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	exec, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	return exec.ExecContext(ctx, query, args)
}

func (c *rollbackWitnessConn) CheckNamedValue(value *driver.NamedValue) error {
	checker, ok := c.Conn.(driver.NamedValueChecker)
	if !ok {
		return driver.ErrSkip
	}
	return checker.CheckNamedValue(value)
}

func isCacheableWriterStmt(query string) bool {
	if query == "SAVEPOINT rhiza_command" || query == "RELEASE rhiza_command" {
		return true
	}
	if stringsContainsAny(query) {
		return false
	}
	switch firstSQLKeyword(query) {
	case "INSERT", "UPDATE", "DELETE", "REPLACE", "SELECT", "WITH":
		return true
	default:
		return false
	}
}

func stringsContainsAny(query string) bool {
	for i := 0; i < len(query); i++ {
		if query[i] == ';' || query[i] == 0 {
			return true
		}
	}
	return false
}

func isSchemaChangingKeyword(query string) bool {
	switch firstSQLKeyword(query) {
	case "CREATE", "DROP", "ALTER", "VACUUM", "REINDEX":
		return true
	default:
		return false
	}
}

func (c *rollbackWitnessConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if query == "SAVEPOINT rhiza_command" {
		c.savepointCount.Add(1)
	}
	// Both command rejection paths prepare this once per ApplyBatch.
	// Disable reuse permanently, including later executions of the same stmt.
	if query == "ROLLBACK TO rhiza_command" {
		c.mu.Lock()
		if c.tx != nil {
			c.tx.catalog = applyCatalog{disabled: true}
		}
		c.schemaDirty = true
		c.mu.Unlock()
		_ = c.invalidateStmtCache()
	} else if isSchemaChangingKeyword(query) {
		c.mu.Lock()
		c.schemaDirty = true
		c.mu.Unlock()
		_ = c.invalidateStmtCache()
	}
	cacheable := isCacheableWriterStmt(query)
	if cacheable {
		if stmt, gen, ok := c.popCachedStmt(query); ok {
			c.stmtCacheHits.Add(1)
			return &rollbackWitnessStmt{Stmt: stmt, owner: c, query: query, gen: gen, cacheable: true}, nil
		}
	}
	c.stmtCacheMisses.Add(1)
	c.mu.Lock()
	gen := c.cacheGen
	c.mu.Unlock()
	stmt, err := c.Conn.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	return &rollbackWitnessStmt{Stmt: stmt, owner: c, query: query, gen: gen, cacheable: cacheable}, nil
}

func (c *rollbackWitnessConn) takeRetire() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	retire := c.retire
	c.retire = false
	return retire
}

func (c *rollbackWitnessConn) takeStatementCloseError() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	err := c.stmtErr
	c.stmtErr = nil
	if err != nil {
		c.stmtFailed = true
	}
	return err
}

func (c *rollbackWitnessConn) statementCloseFailed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stmtFailed
}

func (c *rollbackWitnessConn) autoRollbackSkipped() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.autoSkipped
}

func (c *rollbackWitnessConn) setStatementCloseError(err error) {
	c.mu.Lock()
	c.stmtErr = err
	c.mu.Unlock()
}

type rollbackWitnessStmt struct {
	driver.Stmt
	owner     *rollbackWitnessConn
	query     string
	gen       uint64
	cacheable bool
	failed    bool
}

func (s *rollbackWitnessStmt) Close() error {
	injectErr := s.owner.takeStatementCloseError()
	if s.cacheable && injectErr == nil && !s.failed {
		cached, evictErr := s.owner.putCachedStmt(s.query, s.gen, s.Stmt)
		if cached {
			return evictErr
		}
	}
	return errors.Join(s.Stmt.Close(), injectErr)
}

func (s *rollbackWitnessStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	exec, ok := s.Stmt.(driver.StmtExecContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	res, err := exec.ExecContext(ctx, args)
	if err != nil {
		s.failed = true
	}
	return res, err
}

func (s *rollbackWitnessStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	query, ok := s.Stmt.(driver.StmtQueryContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	rows, err := query.QueryContext(ctx, args)
	if err != nil {
		s.failed = true
	}
	return rows, err
}

func (s *rollbackWitnessStmt) CheckNamedValue(value *driver.NamedValue) error {
	checker, ok := s.Stmt.(driver.NamedValueChecker)
	if !ok {
		return driver.ErrSkip
	}
	return checker.CheckNamedValue(value)
}

func (tx *rollbackWitnessTx) finish() {
	tx.done = true
	if tx.owner.tx == tx {
		tx.owner.tx = nil
	}
}

func (tx *rollbackWitnessTx) Commit() error {
	tx.owner.mu.Lock()
	tx.commitAttempted = true
	tx.finish()
	tx.owner.mu.Unlock()
	return tx.Tx.Commit()
}

func (tx *rollbackWitnessTx) Rollback() error {
	tx.owner.mu.Lock()
	hadSchemaChange := tx.catalog.disabled || tx.owner.auth.schemaChanged
	if hadSchemaChange {
		tx.owner.schemaDirty = true
	}
	if tx.owner.tx == tx && tx.armed && !tx.done && !tx.commitAttempted && !tx.hasReset && tx.owner.Conn.Raw().GetAutocommit() {
		tx.owner.retire = true
		tx.owner.autoSkipped = true
		tx.finish()
		tx.owner.mu.Unlock()
		_ = tx.owner.invalidateStmtCache()
		return nil
	}
	tx.finish()
	tx.owner.mu.Unlock()
	if hadSchemaChange {
		_ = tx.owner.invalidateStmtCache()
	}
	return tx.Tx.Rollback()
}
