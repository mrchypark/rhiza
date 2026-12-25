package materializer

import (
	"database/sql"
	"errors"
	"strings"

	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
)

type writerAuthorizer struct {
	user                 bool
	allowMainMaintenance bool
	mainAlter            bool
	alterTarget          string
	mainDrop             bool
	unsupported          map[string]bool
	schemaChanged        bool
}

func (a *writerAuthorizer) install(conn *sqlite3.Conn) error {
	return conn.SetAuthorizer(a.callback)
}

func (a *writerAuthorizer) reset(unsupported map[string]bool, user, allowMainMaintenance bool) {
	a.user = user
	a.allowMainMaintenance = allowMainMaintenance
	a.mainAlter = false
	a.alterTarget = ""
	a.mainDrop = false
	a.unsupported = unsupported
}

func (a *writerAuthorizer) callback(action sqlite3.AuthorizerActionCode, object, name, database, inner string) sqlite3.AuthorizerReturnCode {
	if action == sqlite3.AUTH_ATTACH || action == sqlite3.AUTH_DETACH {
		return sqlite3.AUTH_DENY
	}
	if action == sqlite3.AUTH_FUNCTION && (strings.EqualFold(name, "load_extension") || nondeterministicSQLFunction(name)) {
		return sqlite3.AUTH_DENY
	}
	if a.user && action == sqlite3.AUTH_PRAGMA {
		// SQLite validates ADD COLUMN constraints with this native
		// check. Bind it to the authorized single ALTER's exact target.
		if a.mainAlter && object == "quick_check" && name == a.alterTarget && database == "main" && inner == "" {
			return sqlite3.AUTH_OK
		}
		return sqlite3.AUTH_DENY
	}
	switch action {
	case sqlite3.AUTH_CREATE_VTABLE, sqlite3.AUTH_ANALYZE:
		return sqlite3.AUTH_DENY
	case sqlite3.AUTH_CREATE_TABLE, sqlite3.AUTH_CREATE_INDEX, sqlite3.AUTH_DROP_INDEX,
		sqlite3.AUTH_CREATE_TRIGGER, sqlite3.AUTH_DROP_TRIGGER, sqlite3.AUTH_CREATE_VIEW, sqlite3.AUTH_DROP_VIEW:
		a.schemaChanged = true
	case sqlite3.AUTH_DROP_TABLE:
		a.mainDrop = a.allowMainMaintenance && database == "main"
		a.schemaChanged = true
	case sqlite3.AUTH_INSERT, sqlite3.AUTH_UPDATE, sqlite3.AUTH_DELETE:
		// A single main-schema ALTER renames AUTOINCREMENT bookkeeping.
		if a.mainAlter && inner == "" && action == sqlite3.AUTH_UPDATE && object == "sqlite_sequence" && name == "name" {
			return sqlite3.AUTH_OK
		}
		if a.mainDrop && inner == "" && action == sqlite3.AUTH_DELETE && object == "sqlite_sequence" {
			return sqlite3.AUTH_OK
		}
		if a.unsupported[object] || strings.HasPrefix(object, "sqlite_") && object != "sqlite_master" && object != "sqlite_schema" && object != "sqlite_temp_master" && object != "sqlite_temp_schema" {
			return sqlite3.AUTH_DENY
		}
	case sqlite3.AUTH_CREATE_TEMP_INDEX, sqlite3.AUTH_CREATE_TEMP_TABLE, sqlite3.AUTH_CREATE_TEMP_TRIGGER, sqlite3.AUTH_CREATE_TEMP_VIEW, sqlite3.AUTH_DROP_TEMP_INDEX, sqlite3.AUTH_DROP_TEMP_TABLE, sqlite3.AUTH_DROP_TEMP_TRIGGER, sqlite3.AUTH_DROP_TEMP_VIEW:
		return sqlite3.AUTH_DENY
	case sqlite3.AUTH_ALTER_TABLE:
		if object != "main" {
			return sqlite3.AUTH_DENY
		}
		a.mainAlter = a.allowMainMaintenance
		a.alterTarget = name
		a.schemaChanged = true
	}
	if strings.EqualFold(database, "temp") {
		// SQLite's main-schema ALTER maintenance reads/updates this catalog.
		// The caller scopes this authorizer to one ALTER, including reprepare.
		if a.mainAlter && (object == "sqlite_temp_master" || object == "sqlite_temp_schema") && (action == sqlite3.AUTH_READ || action == sqlite3.AUTH_UPDATE) {
			return sqlite3.AUTH_OK
		}
		return sqlite3.AUTH_DENY
	}
	return sqlite3.AUTH_OK
}

func loadUnsupportedTables(conn *sqlite3.Conn) (map[string]bool, error) {
	unsupported := map[string]bool{}
	query, _, err := conn.Prepare(`PRAGMA main.table_list`)
	if err != nil {
		return nil, err
	}
	for query.Step() {
		if kind := query.ColumnText(2); kind == "virtual" || kind == "shadow" {
			unsupported[query.ColumnText(1)] = true
		}
	}
	err = query.Err()
	closeErr := query.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return unsupported, nil
}

func (c *rollbackWitnessConn) readSchemaVersion() (int64, error) {
	raw := c.Conn.Raw()
	if c.schemaVersionStmt == nil {
		stmt, _, err := raw.Prepare(`PRAGMA schema_version`)
		if err != nil {
			return 0, err
		}
		c.schemaVersionStmt = stmt
	}
	if !c.schemaVersionStmt.Step() {
		err := c.schemaVersionStmt.Err()
		_ = c.schemaVersionStmt.Close()
		c.schemaVersionStmt = nil
		if err == nil {
			err = errors.New("PRAGMA schema_version returned no rows")
		}
		return 0, err
	}
	version := c.schemaVersionStmt.ColumnInt64(0)
	if err := c.schemaVersionStmt.Err(); err != nil {
		_ = c.schemaVersionStmt.Close()
		c.schemaVersionStmt = nil
		return 0, err
	}
	if err := c.schemaVersionStmt.Reset(); err != nil {
		_ = c.schemaVersionStmt.Close()
		c.schemaVersionStmt = nil
		return 0, err
	}
	return version, nil
}

func (c *rollbackWitnessConn) ensureUnsupported(catalog *applyCatalog) (map[string]bool, error) {
	if catalog != nil && catalog.unsupported != nil {
		return catalog.unsupported, nil
	}
	version, err := c.readSchemaVersion()
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	cached := c.cachedUnsupported
	cachedVersion := c.cachedSchemaVersion
	dirty := c.schemaDirty || c.auth.schemaChanged
	c.mu.Unlock()
	if cached != nil && !dirty && version == cachedVersion && version > 0 {
		if catalog != nil {
			catalog.unsupported = cached
		}
		return cached, nil
	}
	if cachedVersion != 0 && (dirty || version != cachedVersion) {
		if err := c.invalidateStmtCache(); err != nil {
			return nil, err
		}
	}
	unsupported, err := loadUnsupportedTables(c.Conn.Raw())
	if err != nil {
		return nil, err
	}
	c.authRefreshCount.Add(1)
	c.mu.Lock()
	c.cachedUnsupported = unsupported
	c.cachedSchemaVersion = version
	c.schemaDirty = false
	c.auth.schemaChanged = false
	c.mu.Unlock()
	if catalog != nil {
		catalog.unsupported = unsupported
	}
	return unsupported, nil
}

func (c *rollbackWitnessConn) resetAuthorizer(allowMainMaintenance bool) error {
	raw := c.Conn.Raw()
	if err := c.invalidateStmtCache(); err != nil {
		return err
	}
	c.mu.Lock()
	c.cachedUnsupported = nil
	c.cachedSchemaVersion = 0
	c.schemaDirty = true
	c.auth.schemaChanged = false
	c.mu.Unlock()
	if err := c.auth.install(raw); err != nil {
		return err
	}
	c.setAuthorizerCount.Add(1)
	unsupported, err := loadUnsupportedTables(raw)
	if err != nil {
		return err
	}
	c.authRefreshCount.Add(1)
	version, err := c.readSchemaVersion()
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.cachedUnsupported = unsupported
	c.cachedSchemaVersion = version
	c.schemaDirty = false
	c.auth.reset(unsupported, false, allowMainMaintenance)
	c.mu.Unlock()
	return nil
}

func setSQLAuthorizer(conn *sqlite3.Conn, writer, readOnly, allowMainMaintenance bool) error {
	if writer {
		if w := lookupRollbackWitnessConn(conn); w != nil {
			return w.resetAuthorizer(allowMainMaintenance)
		}
	}
	set, err := sqlAuthorizer(conn, writer, readOnly)
	if err != nil {
		return err
	}
	return set(false, allowMainMaintenance)
}

// Catalog discovery runs only under the normal policy. The returned setter
// changes callbacks without SQL, so it can also restore a strict user scope.
func sqlAuthorizer(conn *sqlite3.Conn, writer, readOnly bool) (func(bool, bool) error, error) {
	return authorizerWithCatalog(conn, writer, readOnly, nil)
}

// Only a prefix of plain DML can share catalog discovery. Never re-enable
// after uncertain SQL: a later savepoint rollback could undo earlier DDL.
type applyCatalog struct {
	unsupported map[string]bool
	disabled    bool
}

func (c *applyCatalog) forStatement(query string) *applyCatalog {
	if !c.disabled && !strings.ContainsAny(query, ";\x00") {
		switch firstSQLKeyword(query) {
		case "INSERT", "UPDATE", "DELETE", "REPLACE":
			return c
		}
	}
	*c = applyCatalog{disabled: true}
	return nil
}

func authorizerWithCatalog(conn *sqlite3.Conn, writer, readOnly bool, catalog *applyCatalog) (func(bool, bool) error, error) {
	var unsupported map[string]bool
	if catalog != nil {
		unsupported = catalog.unsupported
	}
	if writer && unsupported == nil {
		var err error
		unsupported, err = loadUnsupportedTables(conn)
		if err != nil {
			return nil, err
		}
		if catalog != nil {
			catalog.unsupported = unsupported
		}
	}
	return func(user, allowMainMaintenance bool) error {
		mainAlter := false
		alterTarget := ""
		mainDrop := false
		return conn.SetAuthorizer(func(action sqlite3.AuthorizerActionCode, object, name, database, inner string) sqlite3.AuthorizerReturnCode {
			if (writer || readOnly) && (action == sqlite3.AUTH_ATTACH || action == sqlite3.AUTH_DETACH) {
				return sqlite3.AUTH_DENY
			}
			if action == sqlite3.AUTH_FUNCTION && (strings.EqualFold(name, "load_extension") || writer && nondeterministicSQLFunction(name)) {
				return sqlite3.AUTH_DENY
			}
			if writer {
				if user && action == sqlite3.AUTH_PRAGMA {
					// SQLite validates ADD COLUMN constraints with this native
					// check. Bind it to the authorized single ALTER's exact target.
					if mainAlter && object == "quick_check" && name == alterTarget && database == "main" && inner == "" {
						return sqlite3.AUTH_OK
					}
					return sqlite3.AUTH_DENY
				}
				switch action {
				case sqlite3.AUTH_CREATE_VTABLE, sqlite3.AUTH_ANALYZE:
					return sqlite3.AUTH_DENY
				case sqlite3.AUTH_DROP_TABLE:
					mainDrop = allowMainMaintenance && database == "main"
				case sqlite3.AUTH_INSERT, sqlite3.AUTH_UPDATE, sqlite3.AUTH_DELETE:
					// A single main-schema ALTER renames AUTOINCREMENT bookkeeping.
					if mainAlter && inner == "" && action == sqlite3.AUTH_UPDATE && object == "sqlite_sequence" && name == "name" {
						return sqlite3.AUTH_OK
					}
					if mainDrop && inner == "" && action == sqlite3.AUTH_DELETE && object == "sqlite_sequence" {
						return sqlite3.AUTH_OK
					}
					if unsupported[object] || strings.HasPrefix(object, "sqlite_") && object != "sqlite_master" && object != "sqlite_schema" && object != "sqlite_temp_master" && object != "sqlite_temp_schema" {
						return sqlite3.AUTH_DENY
					}
				case sqlite3.AUTH_CREATE_TEMP_INDEX, sqlite3.AUTH_CREATE_TEMP_TABLE, sqlite3.AUTH_CREATE_TEMP_TRIGGER, sqlite3.AUTH_CREATE_TEMP_VIEW, sqlite3.AUTH_DROP_TEMP_INDEX, sqlite3.AUTH_DROP_TEMP_TABLE, sqlite3.AUTH_DROP_TEMP_TRIGGER, sqlite3.AUTH_DROP_TEMP_VIEW:
					return sqlite3.AUTH_DENY
				case sqlite3.AUTH_ALTER_TABLE:
					if object != "main" {
						return sqlite3.AUTH_DENY
					}
					mainAlter = allowMainMaintenance
					alterTarget = name
				}
				if strings.EqualFold(database, "temp") {
					// SQLite's main-schema ALTER maintenance reads/updates this catalog.
					// The caller scopes this authorizer to one ALTER, including reprepare.
					if mainAlter && (object == "sqlite_temp_master" || object == "sqlite_temp_schema") && (action == sqlite3.AUTH_READ || action == sqlite3.AUTH_UPDATE) {
						return sqlite3.AUTH_OK
					}
					return sqlite3.AUTH_DENY
				}
			}
			return sqlite3.AUTH_OK
		})
	}, nil
}

var errSQLPolicyState = errors.New("cannot establish SQL authorizer policy")

// Native transitions expire cached statements as well as governing runtime
// preparation inside table-valued PRAGMAs. A failed transition discards the
// physical connection and must never become a durable rejected receipt.
func beginUserSQL(conn *sql.Conn, query string) (func() error, error) {
	maintenance := singleSchemaMaintenanceSQL(query)
	var writer *rollbackWitnessConn
	var set func(bool, bool) error
	var cause error
	err := conn.Raw(func(raw any) error {
		var catalog *applyCatalog
		if w, ok := raw.(*rollbackWitnessConn); ok {
			writer = w
			w.mu.Lock()
			if w.tx != nil {
				catalog = w.tx.catalog.forStatement(query)
			}
			w.mu.Unlock()
			unsupported, err := w.ensureUnsupported(catalog)
			if err != nil {
				cause = err
				return err
			}
			w.auth.reset(unsupported, true, maintenance)
			return nil
		}
		set, cause = authorizerWithCatalog(raw.(sqlite3driver.Conn).Raw(), true, false, catalog)
		if cause == nil {
			cause = set(true, maintenance)
		}
		return cause
	})
	if err != nil {
		return nil, errors.Join(errSQLPolicyState, cause, err)
	}
	if writer != nil {
		return func() error {
			err := conn.Raw(func(any) error {
				writer.auth.user = false
				writer.auth.allowMainMaintenance = false
				writer.auth.mainAlter = false
				writer.auth.alterTarget = ""
				writer.auth.mainDrop = false
				return nil
			})
			if err != nil {
				return errors.Join(errSQLPolicyState, err)
			}
			return nil
		}, nil
	}
	return func() error {
		var cause error
		err := conn.Raw(func(any) error {
			cause = set(false, false)
			return cause
		})
		if err != nil {
			return errors.Join(errSQLPolicyState, cause, err)
		}
		return nil
	}, nil
}
