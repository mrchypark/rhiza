package materializer

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strings"

	"github.com/ncruces/go-sqlite3"
	"github.com/ncruces/go-sqlite3/driver"
)

var errSQLRowIDExhausted = errors.New("maximum SQLite rowid is reserved by execution policy")

type rowIDWatcher struct {
	active        bool
	targets       map[string]bool
	changedTables map[string]struct{}
}

func (w *rowIDWatcher) install(raw *sqlite3.Conn) {
	raw.PreUpdateHook(func(p sqlite3.PreUpdateData) {
		if !w.active {
			return
		}
		if w.changedTables != nil && p.Schema == "main" && !strings.HasPrefix(p.Table, "_rhiza_") {
			w.changedTables[strings.ToLower(p.Table)] = struct{}{}
		}
		if (p.Op == sqlite3.AUTH_INSERT || p.Op == sqlite3.AUTH_UPDATE) && p.NewRowID == math.MaxInt64 {
			if w.targets == nil {
				w.targets = make(map[string]bool)
			}
			w.targets[p.Table] = true
		}
	})
}

func validateRowIDTargets(ctx context.Context, tx *sql.Tx, targets map[string]bool) error {
	if len(targets) == 0 {
		return nil
	}
	rows, err := tx.QueryContext(ctx, "PRAGMA main.table_list")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var schema, name, kind string
		var columns, withoutRowID, strict int
		if err := rows.Scan(&schema, &name, &kind, &columns, &withoutRowID, &strict); err != nil {
			return err
		}
		if targets[name] {
			if kind != "table" || withoutRowID == 0 {
				return errSQLRowIDExhausted
			}
			delete(targets, name)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	// An unknown target cannot establish that the undefined WITHOUT ROWID
	// argument was harmless. Never silently accept unclassified writes.
	if len(targets) != 0 {
		return errSQLRowIDExhausted
	}
	return nil
}

// watchRowID watches effective native writes, including transient trigger writes.
// Classification is needed only for maximum-rowid events: WITHOUT ROWID hook
// arguments are undefined and must never be interpreted as actual rowids.
func watchRowID(ctx context.Context, conn *sql.Conn, tx *sql.Tx, changedTables map[string]struct{}) (func() error, error) {
	return watchRowIDWithReset(ctx, conn, tx, changedTables, false)
}

func watchRowIDWithReset(ctx context.Context, conn *sql.Conn, tx *sql.Tx, changedTables map[string]struct{}, resetLastInsertRowID bool) (func() error, error) {
	var writer *rollbackWitnessConn
	var targets map[string]bool
	if err := conn.Raw(func(raw any) error {
		if resetLastInsertRowID {
			raw.(driver.Conn).Raw().SetLastInsertRowID(0)
		}
		if w, ok := raw.(*rollbackWitnessConn); ok {
			writer = w
			clear(w.rowID.targets)
			w.rowID.changedTables = changedTables
			w.rowID.active = true
			return nil
		}
		raw.(driver.Conn).Raw().PreUpdateHook(func(p sqlite3.PreUpdateData) {
			if changedTables != nil && p.Schema == "main" && !strings.HasPrefix(p.Table, "_rhiza_") {
				changedTables[strings.ToLower(p.Table)] = struct{}{}
			}
			if (p.Op == sqlite3.AUTH_INSERT || p.Op == sqlite3.AUTH_UPDATE) && p.NewRowID == math.MaxInt64 {
				if targets == nil {
					targets = make(map[string]bool)
				}
				targets[p.Table] = true
			}
		})
		return nil
	}); err != nil {
		return nil, err
	}
	if writer != nil {
		return func() error {
			var hasTargets bool
			if err := conn.Raw(func(any) error {
				writer.rowID.active = false
				writer.rowID.changedTables = nil
				hasTargets = len(writer.rowID.targets) > 0
				return nil
			}); err != nil {
				return err
			}
			if !hasTargets {
				return nil
			}
			defer clear(writer.rowID.targets)
			return validateRowIDTargets(ctx, tx, writer.rowID.targets)
		}, nil
	}
	return func() error {
		if err := conn.Raw(func(raw any) error {
			raw.(driver.Conn).Raw().PreUpdateHook(nil)
			return nil
		}); err != nil {
			return err
		}
		return validateRowIDTargets(ctx, tx, targets)
	}, nil
}
