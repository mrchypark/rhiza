package materializer

import "testing"

// Pin the writer driver contract independently of the zero-row DELETE in
// executeSQLCommand, which would otherwise mask a missing ExecContext reset.
func TestSQLWriterPreparedExecResetsLastInsertID(t *testing.T) {
	db, err := openSQLite(":memory:", true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "CREATE TABLE items(id INTEGER PRIMARY KEY, v INTEGER)"); err != nil {
		t.Fatal(err)
	}
	update, err := tx.PrepareContext(ctx, "UPDATE items SET v=v+1 WHERE id=?")
	if err != nil {
		t.Fatal(err)
	}
	defer update.Close()
	for _, id := range []int64{42, 77} {
		insert, err := tx.ExecContext(ctx, "INSERT INTO items VALUES(?, 0)", id)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := insert.LastInsertId(); err != nil || got != id {
			t.Fatalf("insert ID=%d, want %d, err=%v", got, id, err)
		}
		result, err := update.ExecContext(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			t.Fatalf("updated rows=%d, err=%v", n, err)
		}
		if got, err := result.LastInsertId(); err != nil || got != 0 {
			t.Fatalf("update inherited insert ID=%d, err=%v", got, err)
		}
	}
}
