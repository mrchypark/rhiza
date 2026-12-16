package materializer

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
	"github.com/mrchypark/rhiza/internal/types"
)

// Run by scripts/graph-sdk-format-contract.sh with two exact SDK binaries.
func TestGraphSDKFormatContract(t *testing.T) {
	mode, dir := os.Getenv("RHIZA_SDK_FORMAT_MODE"), os.Getenv("RHIZA_SDK_FORMAT_DIR")
	if mode == "" {
		t.Skip("cross-version subprocess fixture")
	}
	if dir == "" {
		t.Fatal("missing fixture directory")
	}
	ctx := context.Background()
	path := filepath.Join(dir, "materialized.db")
	if mode == "reject" {
		for _, graphDir := range []string{filepath.Join(dir, "native")} {
			before := graphSDKFileHashes(t, graphDir)
			for _, readOnly := range []bool{true, false} {
				db, err := latticedb.Open(filepath.Join(graphDir, "graph.ltdb"), latticedb.OpenOptions{ReadOnly: readOnly})
				if db != nil {
					_ = db.Close()
				}
				if err == nil || !strings.Contains(err.Error(), "invalid page catalog record") {
					t.Fatalf("old SDK open readOnly=%v: %v, want native catalog rejection", readOnly, err)
				}
				if after := graphSDKFileHashes(t, graphDir); !reflect.DeepEqual(before, after) {
					t.Fatalf("rejected open changed native files: before=%v after=%v", before, after)
				}
			}
		}
		// Snapshot export is a distinct format boundary, not the writable catalog.
		graphDir := filepath.Join(dir, "snapshot")
		before := graphSDKFileHashes(t, graphDir)
		db, err := latticedb.Open(filepath.Join(graphDir, "graph.ltdb"), latticedb.OpenOptions{ReadOnly: true})
		if err == nil {
			result, queryErr := db.Query("MATCH (n:SDKContract) RETURN n.id ORDER BY n.id", nil)
			t.Logf("old SDK snapshot read: rows=%v error=%v; not a supported downgrade contract", result.Rows, queryErr)
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
		} else {
			t.Logf("old SDK snapshot open: %v", err)
		}
		if after := graphSDKFileHashes(t, graphDir); !reflect.DeepEqual(before, after) {
			t.Fatal("old SDK read-only snapshot probe changed files")
		}
		return
	}
	m, err := Open(path, 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	graphDir := filepath.Dir(m.graph.db.Path())
	t.Cleanup(func() { _ = m.Close() })
	apply := func(slot uint64, id string) {
		t.Helper()
		value, err := types.EncodeGraphCommand(types.GraphCommand{RequestID: id, Cypher: fmt.Sprintf("CREATE (:SDKContract {id: '%s'})", id)})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(ctx, slot, value); err != nil {
			t.Fatal(err)
		}
		receipt, found, err := m.GraphMutationReceipt(ctx, id)
		if err != nil || !found {
			t.Fatalf("initial receipt %s: %+v found=%v error=%v", id, receipt, found, err)
		}
		if receipt.Status != types.MutationCommitted {
			t.Fatalf("initial receipt %s status=%s, want committed", id, receipt.Status)
		}
		data, err := json.Marshal(receipt)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, id+"-receipt.json"), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	check := func(db *Materializer, count int, slot uint64) {
		t.Helper()
		result, err := db.GraphQuery(ctx, "MATCH (n:SDKContract) RETURN n.id ORDER BY n.id", nil)
		wantRows := [][]any{{"old"}}
		if count == 2 {
			wantRows = [][]any{{"new"}, {"old"}}
		}
		if err != nil || !reflect.DeepEqual(result.Rows, wantRows) || result.AppliedSlot != slot {
			t.Fatalf("graph rows=%v slot=%d error=%v", result.Rows, result.AppliedSlot, err)
		}
		old, err := db.GraphQuery(ctx, "MATCH (n:SDKContract {id: 'old'}) RETURN id(n), n.id", nil)
		if err != nil || len(old.Rows) != 1 {
			t.Fatalf("old graph identity: %v error=%v", old.Rows, err)
		}
		identityPath := filepath.Join(dir, "old-identity.txt")
		if mode == "create" {
			if err := os.WriteFile(identityPath, []byte(fmt.Sprint(old.Rows)), 0600); err != nil {
				t.Fatal(err)
			}
		}
		identity, err := os.ReadFile(identityPath)
		if err != nil || string(identity) != fmt.Sprint(old.Rows) {
			t.Fatalf("old node ID/value changed: before=%s after=%v error=%v", identity, old.Rows, err)
		}
		for i, id := range []string{"old", "new"}[:count] {
			receipt, found, err := db.GraphMutationReceipt(ctx, id)
			if err != nil || !found || receipt.Slot != uint64(i+1) || !receipt.Applied {
				t.Fatalf("receipt %s: %+v found=%v error=%v", id, receipt, found, err)
			}
			if receipt.Status != types.MutationCommitted {
				t.Fatalf("receipt %s status=%s, want committed", id, receipt.Status)
			}
			data, err := os.ReadFile(filepath.Join(dir, id+"-receipt.json"))
			if err != nil {
				t.Fatal(err)
			}
			var want types.MutationReceipt
			if err := json.Unmarshal(data, &want); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(receipt, want) {
				t.Fatalf("receipt %s changed: before=%+v after=%+v", id, want, receipt)
			}
		}
		if err := db.graph.db.CreateNodePropertyIndex("SDKContract", "id"); !errors.Is(err, latticedb.ErrAlreadyExists) {
			t.Fatalf("persisted index: %v, want already exists", err)
		}
	}
	switch mode {
	case "create":
		apply(1, "old")
		if err := m.graph.db.CreateNodePropertyIndex("SDKContract", "id"); err != nil {
			t.Fatal(err)
		}
		check(m, 1, 1)
	case "upgrade":
		check(m, 1, 1)
		apply(2, "new")
		check(m, 2, 2)
		files, _, cleanup, err := m.CheckpointFilesAt(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanup()
		target, err := Open(filepath.Join(t.TempDir(), "restore.db"), 1, 1024)
		if err != nil {
			t.Fatal(err)
		}
		defer target.Close()
		if err := target.RestoreCheckpoint(ctx, files); err != nil {
			t.Fatal(err)
		}
		check(target, 2, 2)
		if err := os.Mkdir(filepath.Join(dir, "snapshot"), 0700); err != nil {
			t.Fatal(err)
		}
		snapshot, err := m.beginGraphSnapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		// Release the native snapshot before the explicit materializer close below.
		backupErr := snapshot.Backup(filepath.Join(dir, "snapshot", "graph.ltdb"))
		if err := errors.Join(backupErr, snapshot.Close()); err != nil {
			t.Fatal(err)
		}
	case "reopen":
		check(m, 2, 2)
	default:
		t.Fatalf("unknown mode %q", mode)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if mode == "reopen" {
		if err := os.Rename(graphDir, filepath.Join(dir, "native")); err != nil {
			t.Fatal(err)
		}
	}
}

func graphSDKFileHashes(t *testing.T, dir string) map[string][32]byte {
	t.Helper()
	hashes := make(map[string][32]byte)
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		name, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		hashes[name] = sha256.Sum256(data)
		return nil
	})
	if err != nil || len(hashes) == 0 {
		t.Fatalf("hash native files: %v, files=%d", err, len(hashes))
	}
	return hashes
}
