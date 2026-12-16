package materializer

import (
	"database/sql"
	"testing"
)

func TestApplyCatalogScope(t *testing.T) {
	ctx := t.Context()
	db, err := openSQLite(":memory:", true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "CREATE TABLE items(id)"); err != nil {
		t.Fatal(err)
	}
	for _, boundary := range []string{"ALTER TABLE items ADD COLUMN extra", "ROLLBACK TO rhiza_command"} {
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		check := func(disabled, populated bool) {
			t.Helper()
			if err := conn.Raw(func(raw any) error {
				c := raw.(*rollbackWitnessConn).tx.catalog
				if c.disabled != disabled || (c.unsupported != nil) != populated {
					t.Errorf("catalog after %s: %+v", boundary, c)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		run := func(query string) {
			t.Helper()
			restore, err := beginUserSQL(conn, query)
			if err != nil {
				t.Fatal(err)
			}
			_, err = tx.ExecContext(ctx, query)
			if restoreErr := restore(); restoreErr != nil {
				t.Fatal(restoreErr)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		check(false, false)
		run("INSERT INTO items(id) VALUES(1)")
		check(false, true)
		run("UPDATE items SET id=2")
		check(false, true)
		if boundary == "ROLLBACK TO rhiza_command" {
			if _, err := tx.ExecContext(ctx, "SAVEPOINT rhiza_command"); err != nil {
				t.Fatal(err)
			}
			if _, err := execPrepared(ctx, tx, make(map[string]*sql.Stmt), boundary); err != nil {
				t.Fatal(err)
			}
		} else {
			run(boundary)
		}
		check(true, false)
		run("DELETE FROM items")
		check(true, false)
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
	}
}
