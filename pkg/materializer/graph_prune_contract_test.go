package materializer

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
	"github.com/mrchypark/rhiza/internal/types"
)

func graphPruneMaterializer(t *testing.T, originals bool) *Materializer {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db")
	var m *Materializer
	var err error
	if originals {
		m, err = OpenManagedSQLKVGraphWithOriginals(path, 1, 1024)
	} else {
		m, err = Open(path, 1, 1024)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	return m
}

func TestGraphPruneContractSlotBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		slot, durable, lo, hi uint64
	}{
		{name: "no-durable-tip", slot: 1029},
		{name: "inclusive-window", slot: 1024, durable: 1023},
		{name: "first-expired-slot", slot: 1025, durable: 1023, lo: 1, hi: 1},
		{name: "before-upper-boundary", slot: 2048, durable: 1026, lo: 3, hi: 1024},
		{name: "through-upper-boundary", slot: 2049, durable: 1026, lo: 3, hi: 1025},
		{name: "durable-tip-cap", slot: 4096, durable: 1026, lo: 3, hi: 1026},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := graphPruneMaterializer(t, false)
			slots := []uint64{1, 2, 3, 1023, 1023, 1024, 1025, 1026}
			commands := make([]types.GraphCommand, len(slots))
			if err := m.graph.db.Update(func(tx *latticedb.Tx) error {
				for i, slot := range slots {
					commands[i] = types.GraphCommand{RequestID: fmt.Sprintf("request-%d", i), Cypher: "CREATE (:Item)"}
					fp, err := types.GraphFingerprint(commands[i])
					if err != nil {
						return err
					}
					receipt := types.MutationReceipt{Slot: slot, Status: types.MutationCommitted, Applied: true}
					if i == 4 {
						receipt.Status, receipt.Applied = types.MutationRejected, false
						receipt.ErrorCode = types.MutationErrorCodeResourceLimit
					}
					if err := putRequest(tx, commands[i].RequestID, graphRequest{Fingerprint: fp, Receipt: receipt}); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := m.graph.db.Update(func(tx *latticedb.Tx) error {
				return pruneGraphRequestsForApply(tx, tc.slot, tc.durable, 1024)
			}); err != nil {
				t.Fatal(err)
			}
			for i, command := range commands {
				pruned := tc.lo != 0 && slots[i] >= tc.lo && slots[i] <= tc.hi
				receipt, found, matches, err := m.GraphRequestStatus(context.Background(), command)
				if err != nil || found == pruned || !matches {
					t.Fatalf("id=%s receipt=%+v found=%t matches=%t pruned=%t error=%v", command.RequestID, receipt, found, matches, pruned, err)
				}
				if found && (receipt.Slot != slots[i] || receipt.RetryThroughSlot != slots[i]+1023 || receipt.Applied != (i != 4)) {
					t.Fatalf("retained receipt changed: %+v", receipt)
				}
				if found && (i == 4 && (receipt.Status != types.MutationRejected || receipt.ErrorCode != types.MutationErrorCodeResourceLimit) || i != 4 && receipt.Status != types.MutationCommitted) {
					t.Fatalf("retained outcome changed: %+v", receipt)
				}
				index, err := m.graph.getMetadata(graphSlotKey(slots[i]))
				if err != nil || (index == nil) != pruned {
					t.Fatalf("slot=%d index=%x pruned=%t error=%v", slots[i], index, pruned, err)
				}
			}
		})
	}
}

func TestGraphPruneContractRetainedRetryAndOriginalAccounting(t *testing.T) {
	m := graphPruneMaterializer(t, true)
	ctx := context.Background()
	command := types.GraphCommand{RequestID: "original", Cypher: "CREATE (:Item {id: 'original'})"}
	value := graphOriginalValue(t, command)
	if err := m.Apply(ctx, 1, value); err != nil {
		t.Fatal(err)
	}
	first := retainedOriginal(t, m, types.MutationGraph, command.RequestID)
	initialCharge, err := m.graph.getMetadata(graphOriginalBytesKey)
	if err != nil {
		t.Fatal(err)
	}
	conflict := command
	conflict.Cypher = "CREATE (:Item {id: 'conflict'})"
	for i, next := range []types.GraphCommand{command, conflict, command} {
		slot := []uint64{2, 3, 1024}[i]
		if slot == 1024 {
			for barrier := uint64(4); barrier < slot; barrier++ {
				if err := m.Apply(ctx, barrier, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{})); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := m.Apply(ctx, slot, graphOriginalValue(t, next)); err != nil {
			t.Fatal(err)
		}
		receipt, found, matches, err := m.GraphRequestStatus(ctx, next)
		if err != nil || !found || matches != (i != 1) || receipt.Slot != 1 || receipt.Status != types.MutationCommitted || !receipt.Applied || receipt.ErrorCode != "" {
			t.Fatalf("retry/conflict status at slot %d: receipt=%+v found=%t matches=%t error=%v", slot, receipt, found, matches, err)
		}
		if got := retainedOriginal(t, m, types.MutationGraph, command.RequestID); !reflect.DeepEqual(got, first) {
			t.Fatalf("retry/conflict replaced retained original at slot %d", slot)
		}
		charge, err := m.graph.getMetadata(graphOriginalBytesKey)
		if err != nil || !bytes.Equal(charge, initialCharge) {
			t.Fatalf("retry/conflict changed original byte charge: %x -> %x error=%v", initialCharge, charge, err)
		}
	}
	if receipt, found, matches, err := m.GraphRequestStatus(ctx, command); err != nil || !found || !matches || receipt.Slot != 1 || receipt.RetryThroughSlot != 1024 {
		t.Fatalf("inclusive boundary receipt=%+v found=%t matches=%t error=%v", receipt, found, matches, err)
	}
	next := types.GraphCommand{RequestID: "next", Cypher: "CREATE (:Item {id: 'next'})"}
	if err := m.Apply(ctx, 1025, graphOriginalValue(t, next)); err != nil {
		t.Fatal(err)
	}
	if _, found, _, err := m.GraphRequestStatus(ctx, command); err != nil || found {
		t.Fatalf("expired request remains visible: found=%t error=%v", found, err)
	}
	if _, found, err := m.RetainedRequestOriginal(ctx, types.MutationGraph, command.RequestID); err != nil || found {
		t.Fatalf("expired original remains visible: found=%t error=%v", found, err)
	}
	if data, err := m.graph.getMetadata(graphRequestKey(command.RequestID)); err != nil || data != nil {
		t.Fatalf("expired original remains stored: bytes=%d error=%v", len(data), err)
	}
	if err := m.graph.validateOriginalAccounting(); err != nil {
		t.Fatal(err)
	}
	charge, err := m.graph.getMetadata(graphOriginalBytesKey)
	if err != nil {
		t.Fatal(err)
	}
	n, err := decodeGraphTip(charge)
	stored, storedErr := m.graph.getMetadata(graphRequestKey(next.RequestID))
	if err != nil || storedErr != nil || n != uint64(len(stored)) || n == 0 {
		t.Fatalf("original charge=%d stored=%d errors=%v/%v", n, len(stored), err, storedErr)
	}
	rows, err := m.GraphQuery(ctx, "MATCH (n:Item) RETURN n.id", nil)
	if err != nil || len(rows.Rows) != 2 {
		t.Fatalf("retry/conflict duplicated an effect: rows=%v error=%v", rows.Rows, err)
	}
}

// Direct storage transactions prove prune atomicity, not Materializer.Apply error propagation.
func TestGraphPruneContractTransactionRollback(t *testing.T) {
	for _, corruption := range []string{"none", "index-tail", "original-record"} {
		t.Run(corruption, func(t *testing.T) {
			m := graphPruneMaterializer(t, true)
			for i, id := range []string{"first", "second"} {
				command := types.GraphCommand{RequestID: id, Cypher: "CREATE (:Item)"}
				if err := m.Apply(context.Background(), uint64(i+1), graphOriginalValue(t, command)); err != nil {
					t.Fatal(err)
				}
			}
			if err := m.graph.db.Update(func(tx *latticedb.Tx) error {
				var key []byte
				switch corruption {
				case "none":
					return nil
				case "index-tail":
					key = graphSlotKey(2)
				case "original-record":
					key = graphRequestKey("second")
				}
				data, _, err := tx.GetAppMetadata(key)
				if err != nil {
					return err
				}
				data = bytes.Clone(data)
				if corruption == "index-tail" {
					data = append(data, 0x80)
				} else {
					data[4] ^= 1
				}
				return tx.PutAppMetadata(key, data)
			}); err != nil {
				t.Fatal(err)
			}
			keys := [][]byte{graphRequestKey("first"), graphRequestKey("second"), graphSlotKey(1), graphSlotKey(2), graphOriginalBytesKey, []byte("prune-contract-marker")}
			before := make([][]byte, len(keys))
			for i, key := range keys {
				data, err := m.graph.getMetadata(key)
				if err != nil {
					t.Fatal(err)
				}
				before[i] = bytes.Clone(data)
			}
			err := m.graph.db.Update(func(tx *latticedb.Tx) error {
				if _, err := tx.QueryContext(context.Background(), "CREATE (:PruneAtomicity)", nil, graphQueryOptions()); err != nil {
					return err
				}
				if err := tx.PutAppMetadata(keys[len(keys)-1], []byte("committed")); err != nil {
					return err
				}
				return pruneGraphRequestsForApply(tx, 1026, 2, 1024)
			})
			if (err == nil) != (corruption == "none") {
				t.Fatalf("corruption=%s prune error=%v", corruption, err)
			}
			for i, key := range keys {
				data, readErr := m.graph.getMetadata(key)
				if readErr != nil {
					t.Fatal(readErr)
				}
				if corruption != "none" {
					if !bytes.Equal(data, before[i]) {
						t.Fatalf("failed prune committed partial changes to %q", key)
					}
				} else if i < 4 && data != nil || i == 4 && !bytes.Equal(data, encodeGraphTip(0)) || i == 5 && !bytes.Equal(data, []byte("committed")) {
					t.Fatalf("successful prune did not atomically commit %q: %x", key, data)
				}
			}
			rows, err := m.GraphQuery(context.Background(), "MATCH (n:PruneAtomicity) RETURN n", nil)
			wantRows := 0
			if corruption == "none" {
				wantRows = 1
			}
			if err != nil || len(rows.Rows) != wantRows {
				t.Fatalf("transaction graph effects=%v want=%d error=%v", rows.Rows, wantRows, err)
			}
		})
	}
}
