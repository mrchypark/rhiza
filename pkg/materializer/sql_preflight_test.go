package materializer

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/mrchypark/rhiza/internal/safeapply"
	"github.com/mrchypark/rhiza/internal/types"
)

func TestTrustedSQLPreflight(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "apply.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	root := safeapply.NewRoot()
	defer root.Cancel()
	ctx, cancel := root.WithCancel()
	defer cancel()
	if !safeapply.IsTrusted(ctx) {
		t.Fatal("test requires the trusted apply path")
	}
	encode := func(commands ...types.SQLCommand) []byte {
		t.Helper()
		value, err := types.EncodeSQLBatch(commands)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	setup := types.SQLCommand{RequestID: "setup", SQL: "CREATE TABLE sample (id INTEGER PRIMARY KEY, v BLOB)"}
	insert := types.SQLCommand{RequestID: "insert", SQL: "INSERT INTO sample VALUES (1, ?)", Args: []any{[]byte{0, 255}}}
	value := encode(setup, insert, insert)
	if err := m.Apply(ctx, 1, append(bytes.Clone(value), 1)); err == nil || m.Tip() != 0 {
		t.Fatalf("malformed batch: tip=%d err=%v", m.Tip(), err)
	}
	if err := m.Apply(ctx, 1, value); err != nil {
		t.Fatal(err)
	}
	clear(value)
	if err := m.Apply(ctx, 2, encode(types.SQLCommand{SQL: "DELETE FROM sample"}, types.SQLCommand{SQL: "DROP TABLE _rhiza_meta"})); err == nil || m.Tip() != 1 {
		t.Fatalf("invalid SQL did not roll back: tip=%d err=%v", m.Tip(), err)
	}
	var blob []byte
	if err := m.queryRow(ctx, "SELECT v FROM sample WHERE id=1").Scan(&blob); err != nil || !bytes.Equal(blob, []byte{0, 255}) {
		t.Fatalf("blob=%x err=%v", blob, err)
	}
	if receipt, found, err := m.MutationReceipt(ctx, types.MutationSQL, "insert"); err != nil || !found || receipt.RowsAffected != 1 {
		t.Fatalf("receipt=%+v found=%v err=%v", receipt, found, err)
	}
	if err := m.Apply(ctx, 2, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{1})); err != nil {
		t.Fatal(err)
	}
}
