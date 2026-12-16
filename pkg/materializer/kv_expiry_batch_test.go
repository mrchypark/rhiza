package materializer

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
)

func TestKVExpiryBatchEligibility(t *testing.T) {
	plain := types.KVCommand{Operation: "put", ObservedAtUnixMS: 10}
	if newKVBatchExpiry([]types.KVCommand{plain}) != nil {
		t.Fatal("singleton probed")
	}
	for _, other := range []types.KVCommand{{Operation: "delete"}, {Operation: "cas"}, {Operation: "put", TTLMS: 1}, {Operation: "put", ExpiresAtUnixMS: 1}} {
		if newKVBatchExpiry([]types.KVCommand{plain, other}) != nil {
			t.Fatalf("unsafe batch: %+v", other)
		}
	}
}

func kvExpiryState(t *testing.T, db interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}) []string {
	t.Helper()
	var state []string
	for _, q := range []string{
		"SELECT printf('%d:%Q:%Q:%d',rowid,key,hex(value),expires_at_unix_ms) FROM _rhiza_kv ORDER BY key",
		"SELECT printf('%d:%Q:%Q:%d:%Q:%Q:%d:%d:%d:%Q',kind,request_id,hex(fingerprint),commit_slot,status,error_code,rows_affected,last_insert_id,applied,hex(sql_result)) FROM _rhiza_idempotency ORDER BY kind,request_id",
	} {
		rows, err := db.QueryContext(t.Context(), q)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var row string
			if err := rows.Scan(&row); err != nil {
				t.Fatal(err)
			}
			state = append(state, row)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
	}
	return state
}

func TestKVExpiryBatchDifferential(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "expiry.db")
	m, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Close() }()
	if _, err := m.writer.ExecContext(ctx, "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<257) INSERT INTO _rhiza_kv SELECT printf('old-%d',i),X'01',10 FROM n"); err != nil {
		t.Fatal(err)
	}
	put := func(id string, at int64) types.KVCommand {
		return types.KVCommand{RequestID: id, Key: id, Operation: "put", ObservedAtUnixMS: at, Value: []byte(id)}
	}
	// Run the original per-command path on identical state and roll it back
	// before applying the real encoded batch at the same receipt slot.
	check := func(slot uint64, commands ...types.KVCommand) {
		t.Helper()
		tx, err := m.writer.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		for i, c := range commands {
			if err := m.applyKV(ctx, tx, nil, slot, c, uint32(i)); err != nil {
				t.Fatal(err)
			}
		}
		want := kvExpiryState(t, tx)
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, slot, encodeKVTestBatch(t, commands)); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(kvExpiryState(t, m.writer), want) {
			t.Fatalf("slot %d: physical rows or receipts diverged", slot)
		}
	}
	check(1, put("a", 9), put("b", 3), put("a", 9))
	// A duplicate with a later timestamp must not cause early cleanup.
	check(2, put("a", 11), put("c", 8))
	check(3, put("d", 8), put("e", 10), put("e", 10), put("f", 7))
	if got := expiredKVRows(t, m); got != 1 {
		t.Fatalf("expected one row after bounded prune, got %d", got)
	}
	check(4, put("g", 11), put("h", 9))
	before := kvExpiryState(t, m.writer)
	if _, err := m.writer.ExecContext(ctx, "CREATE TRIGGER fail_put BEFORE INSERT ON _rhiza_kv WHEN NEW.key='bad' BEGIN SELECT RAISE(ABORT,'forced rollback'); END"); err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, 5, encodeKVTestBatch(t, []types.KVCommand{put("first", 12), put("bad", 12)})); err == nil || !strings.Contains(err.Error(), "forced rollback") {
		t.Fatalf("rollback: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	m = reopened
	if m.Tip() != 4 || !slices.Equal(before, kvExpiryState(t, m.writer)) {
		t.Fatal("rollback or reopen changed state")
	}
}

func TestKVExpiryBatchProbeAfterClaim(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "proof.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	ctx := t.Context()
	c := types.KVCommand{Operation: "put", RequestID: "dup", Key: "k", ObservedAtUnixMS: 1}
	if err := m.Apply(ctx, 1, mustKVValue(t, c)); err != nil {
		t.Fatal(err)
	}
	tx, err := m.writer.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	commands := []types.KVCommand{c, c, c}
	commands[1].ObservedAtUnixMS = 12
	commands[2].ObservedAtUnixMS = 4
	for i := 1; i < len(commands); i++ {
		commands[i].RequestID = fmt.Sprint(i)
	}
	expiry := newKVBatchExpiry(commands)
	stmts := make(map[string]*sql.Stmt)
	for i, c := range commands {
		if err := m.applyKVWithExpiry(ctx, tx, stmts, 2, c, uint32(i), expiry); err != nil {
			t.Fatal(err)
		}
		if expiry == nil || expiry.checked != (i > 0) || expiry.due || expiry.through != 12 {
			t.Fatalf("command %d: %+v", i, expiry)
		}
	}
	for q := range stmts {
		if strings.HasPrefix(q, "DELETE FROM _rhiza_kv") {
			t.Fatal("prepared redundant cleanup")
		}
	}
}
