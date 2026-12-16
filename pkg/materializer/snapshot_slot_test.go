package materializer

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
)

func TestPreparedSlotSnapshot(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "read.db")
	m, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	for i, q := range []string{"CREATE TABLE data_at (v TEXT)", "INSERT INTO data_at VALUES ('old')"} {
		if err := m.Apply(ctx, uint64(i+1), policySQL(t, q)); err != nil {
			t.Fatal(err)
		}
	}
	files, _, cleanup, err := m.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	const query = "SELECT v FROM data_at"
	check := func(want string, index uint64) {
		t.Helper()
		result, slot, err := m.QueryResultAt(ctx, query, nil)
		if err != nil || slot != index || len(result.Rows) != 1 || result.Rows[0][0] != want {
			t.Fatalf("read %v at %d: %v", result.Rows, slot, err)
		}
	}
	check("old", 2)
	var first *sqlite3.Stmt
	for i := range 2 {
		req, cancel := context.WithCancel(ctx)
		defer cancel()
		s, err := m.beginSQLiteReadSnapshot(req)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		if s.tx == nil {
			t.Fatal("missing prepared transaction")
		}
		count := 0
		err = s.conn.Raw(func(raw any) error {
			for stmt := range raw.(sqlite3driver.Conn).Raw().Stmts() {
				if stmt.SQL() == snapshotSlotSQL {
					count++
					if stmt.Busy() || (first != nil && first != stmt) {
						t.Error("slot statement busy or replaced")
					}
					first = stmt
				}
			}
			return nil
		})
		if err != nil || count != 1 {
			t.Fatalf("slot statements=%d: %v", count, err)
		}
		if i == 0 {
			if err := m.Apply(ctx, 3, policySQL(t, "UPDATE data_at SET v='new'")); err != nil {
				t.Fatal(err)
			}
			var v string
			if err := s.tx.QueryRowContext(s.relay.ctx, query).Scan(&v); err != nil || v != "old" || s.index != 2 {
				t.Fatalf("snapshot %q at %d: %v", v, s.index, err)
			}
		} else {
			cancel()
			<-s.relay.ctx.Done()
			var v string
			if err := s.tx.QueryRowContext(s.relay.ctx, query).Scan(&v); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled read: %v", err)
			}
		}
		if err := s.Close(); err != nil || m.readers[0].Stats().InUse != 0 {
			t.Fatalf("release snapshot: %v", err)
		}
		check("new", 3)
	}
	held, err := m.beginSQLiteReadSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	oldPool, old := m.readers[0], m.kvRead.slot
	if err := m.RestoreCheckpoint(ctx, files); err != nil {
		t.Fatal(err)
	}
	if old == m.kvRead.slot || old.QueryRowContext(ctx).Scan(new(string)) == nil {
		t.Fatal("old slot statement survived restore")
	}
	check("old", 2)
	// The restored database and the held snapshot now have different
	// histories at the same slot. Neither may read the other's payload.
	if err := m.Apply(ctx, 3, policySQL(t, "UPDATE data_at SET v='restored'")); err != nil {
		t.Fatal(err)
	}
	check("restored", 3)
	var v string
	if err := held.tx.QueryRowContext(held.relay.ctx, query).Scan(&v); err != nil || v != "new" || held.index != 3 {
		t.Fatalf("held snapshot %q at %d: %v", v, held.index, err)
	}
	if err := held.Close(); err != nil || oldPool.Stats().OpenConnections != 0 {
		t.Fatalf("retired pool %+v: %v", oldPool.Stats(), err)
	}
	check("restored", 3)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m, err = Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	check("restored", 3)
}

func TestPreparedSlotPoolRetirement(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "retire.db"), 2)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	pool := m.readers[0]
	var snapshots [2]*sqliteSnapshot
	for i, q := range []string{"CREATE TABLE entries (v TEXT)", "INSERT INTO entries VALUES ('x')"} {
		if err := m.Apply(t.Context(), uint64(i+1), policySQL(t, q)); err != nil {
			t.Fatal(err)
		}
		s, err := m.beginSQLiteReadSnapshot(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		snapshots[i] = s
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	for i, s := range snapshots {
		var n int
		if err := s.tx.QueryRowContext(s.relay.ctx, "SELECT count(*) FROM entries").Scan(&n); err != nil || n != i || s.index != uint64(i+1) {
			t.Fatalf("snapshot %d: count=%d slot=%d err=%v", i, n, s.index, err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if stats := pool.Stats(); stats.OpenConnections != 0 {
		t.Fatalf("retired reader pool: %+v", stats)
	}
}
