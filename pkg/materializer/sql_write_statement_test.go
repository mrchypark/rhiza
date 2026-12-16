package materializer

import (
	"crypto/sha256"
	"database/sql"
	"errors"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
)

func TestSQLWriteBatchStatementReuse(t *testing.T) {
	for _, mode := range []string{"bound", "literal"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			m, err := Open(filepath.Join(t.TempDir(), "sql.db"), 1)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			m.mu.Lock()
			defer m.mu.Unlock()
			conn, err := m.writer.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if _, err := conn.ExecContext(ctx, "CREATE TABLE probe(id INTEGER PRIMARY KEY)"); err != nil {
				t.Fatal(err)
			}
			tx, err := conn.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			const n = 16
			want := map[string]int{
				"SAVEPOINT rhiza_command":         n,
				"RELEASE rhiza_command":           n,
				"DELETE FROM _rhiza_meta WHERE 0": n,
			}
			commands := make([]types.SQLCommand, n)
			for i := range commands {
				id := strconv.Itoa(i + 1)
				command := types.SQLCommand{RequestID: id, SQL: "INSERT INTO probe(id) VALUES(?)", Args: []any{int64(i + 1)}}
				if mode == "literal" {
					command.SQL, command.Args = "INSERT INTO probe(id) VALUES("+id+")", nil
				}
				commands[i] = command
				want[command.SQL]++
			}
			value, err := types.EncodeSQLBatch(commands)
			if err != nil {
				t.Fatal(err)
			}
			// Inspect before ApplyBatch closes its transaction-owned statements.
			prepared := make(map[string]*sql.Stmt)
			var pending []pendingNotification
			if err := m.applyValueLocked(ctx, conn, tx, prepared, 1, value, sha256.Sum256(value), 0, &pending, nil); err != nil {
				t.Fatal(err)
			}
			var count int
			if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM probe").Scan(&count); err != nil || count != n {
				t.Fatalf("rows=%d err=%v", count, err)
			}
			if err := conn.Raw(func(raw any) error {
				for s := range raw.(sqlite3driver.Conn).Raw().Stmts() {
					if runs, ok := want[s.SQL()]; ok {
						got := s.Status(sqlite3.STMTSTATUS_RUN, false)
						replans := s.Status(sqlite3.STMTSTATUS_REPREPARE, false)
						if got != runs || replans != 0 {
							t.Errorf("%s: runs=%d reprepare=%d, want %d and 0", s.SQL(), got, replans, runs)
						}
						delete(want, s.SQL())
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if len(want) != 0 {
				t.Fatalf("missing prepared statements: %v", want)
			}
			rows, err := tx.QueryContext(ctx, "PRAGMA main.table_list")
			if err != nil {
				t.Fatalf("normal authorizer not restored: %v", err)
			}
			rows.Close()
		})
	}
}

func TestSQLWriteBatchPolicyBoundaries(t *testing.T) {
	ctx := t.Context()
	m, err := Open(filepath.Join(t.TempDir(), "sql.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	apply := func(slot uint64, commands ...types.SQLCommand) {
		t.Helper()
		value, err := types.EncodeSQLBatch(commands)
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, slot, value); err != nil {
			t.Fatal(err)
		}
	}
	apply(1, types.SQLCommand{RequestID: "table", SQL: "CREATE TABLE probe(id INTEGER PRIMARY KEY)"})
	apply(2, types.SQLCommand{RequestID: "trigger", SQL: "CREATE TRIGGER high AFTER INSERT ON probe WHEN new.id=2 BEGIN INSERT INTO probe VALUES(9223372036854775807); DELETE FROM probe WHERE id=9223372036854775807; END"})
	const insert = "INSERT INTO probe VALUES(?)"
	const pragma = "INSERT INTO probe SELECT cid+10 FROM pragma_table_info('probe')"
	// Probe before any rollback can end the shared strict scope.
	apply(3, types.SQLCommand{RequestID: "first", SQL: insert, Args: []any{int64(1)}},
		types.SQLCommand{RequestID: "strict-pragma", SQL: pragma})
	for id, want := range map[string]types.MutationStatus{"first": types.MutationCommitted, "strict-pragma": types.MutationRejected} {
		r, found, err := m.MutationReceipt(ctx, types.MutationSQL, id)
		if err != nil || !found || r.Status != want || r.Slot != 3 {
			t.Fatalf("%s receipt=%+v found=%v err=%v", id, r, found, err)
		}
	}
	batch := []types.SQLCommand{
		{RequestID: "high", SQL: insert, Args: []any{int64(2)}},
		{RequestID: "duplicate", SQL: insert, Args: []any{int64(1)}},
		{RequestID: "pragma", SQL: pragma},
		{RequestID: "last", SQL: insert, Args: []any{int64(3)}},
	}
	apply(4, batch...)
	for _, cmd := range batch {
		want := types.MutationRejected
		if cmd.RequestID == "last" {
			want = types.MutationCommitted
		}
		r, found, err := m.MutationReceipt(ctx, types.MutationSQL, cmd.RequestID)
		if err != nil || !found || r.Status != want || r.Slot != 4 {
			t.Fatalf("%s receipt=%+v found=%v err=%v", cmd.RequestID, r, found, err)
		}
	}
	rows, err := m.QueryResult(ctx, "SELECT id FROM probe ORDER BY id", nil)
	if err != nil || len(rows.Rows) != 2 || rows.Rows[0][0] != int64(1) || rows.Rows[1][0] != int64(3) {
		t.Fatalf("rows=%v err=%v", rows, err)
	}
	// With no request ID a rejection escapes apply, exposing its exact
	// cause. A denied internal table_list must not pass as a rowid rejection.
	value, err := types.EncodeSQLBatch([]types.SQLCommand{
		{RequestID: "rolled-back", SQL: insert, Args: []any{int64(4)}},
		{SQL: insert, Args: []any{int64(2)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 5, value); !errors.Is(err, errSQLRowIDExhausted) || m.Tip() != 4 {
		t.Fatalf("trigger classification: tip=%d err=%v", m.Tip(), err)
	}
	if _, found, err := m.MutationReceipt(ctx, types.MutationSQL, "rolled-back"); err != nil || found {
		t.Fatalf("aborted receipt found=%v err=%v", found, err)
	}
}
