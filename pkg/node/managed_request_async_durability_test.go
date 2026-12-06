//go:build rhiza_local_testhooks

package node

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestManagedRequestResolveGeneralAsyncWithoutStorageIsNotAuthorized(t *testing.T) {
	n := New(&types.ExecutionConfig{ObjStoreDurability: types.ObjectStoreDurabilityAsync})
	for _, kind := range []string{"sql", "kv", "graph"} {
		resolved, err := n.ResolveRequest(context.Background(), kind, "not-a-managed-original")
		if err == nil || resolved.Receipt.Slot != 0 {
			t.Fatal("ordinary unconfigured Async runtime gained managed resolution authority", kind, resolved, err)
		}
	}
}

// A nil barrier is not generally confirmation. The SQL/KV fixtures configure
// BeforeAck; the Graph fixture leaves mode unspecified. Neither is explicit
// Async. Actual Async Host positives live in managedsql.
func TestManagedRequestResolveNonAsyncWithoutBarrierRemainsUnknown(t *testing.T) {
	for _, name := range []string{"sql", "sql-rejected", "kv", "graph"} {
		t.Run(name, func(t *testing.T) {
			kind := name
			if name == "sql-rejected" {
				kind = "sql"
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var n *Node
			var id string
			if kind == "graph" {
				fixture, command, _ := managedGraphCommittedResolutionFixture(t, ctx)
				n, id = fixture.node, command.RequestID
			} else {
				n, _, _ = newKVWrapperFixture(t)
				id = "before-ack-no-barrier-" + kind
				if kind == "sql" {
					sql := "CREATE TABLE before_ack_barrier_required(id INTEGER)"
					if name == "sql-rejected" {
						sql = "INSERT INTO missing_rejection_table VALUES(1)"
					}
					if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{RequestID: id, SQL: sql}); err != nil {
						t.Fatal(err)
					}
				} else if _, err := n.ExecuteManagedKV(ctx, "put", network.KVMutationRequest{RequestID: id, Key: id, Value: []byte("retained")}); err != nil {
					t.Fatal(err)
				}
			}
			if mode := n.config.ObjStoreDurability; mode != types.ObjectStoreDurabilityBeforeAck && mode != "" {
				t.Fatal("fixture did not configure a non-Async mode", mode)
			}
			before, found, err := n.RetainedRequest(ctx, kind, id)
			if err != nil || !found {
				t.Fatal("actual retained original", err)
			}
			if name == "sql-rejected" && before.Receipt.Status != types.MutationRejected {
				t.Fatal("fixture did not retain actual rejection", before.Receipt)
			}
			values, tip, err := n.core.DecisionsFrom(1, 256)
			if err != nil {
				t.Fatal(err)
			}
			n.server.SetDurabilityBarrier(nil)
			resolved, err := n.ResolveRequest(ctx, kind, id)
			if !errors.Is(err, network.ErrCommitUnknown) || resolved.Receipt.Slot != 0 {
				t.Fatal("BeforeAck accepted not_configured instead of confirmed", resolved, err)
			}
			after, found, err := n.RetainedRequest(ctx, kind, id)
			afterValues, afterTip, valuesErr := n.core.DecisionsFrom(1, 256)
			if err != nil || !found || !reflect.DeepEqual(before, after) || valuesErr != nil || tip != afterTip || !reflect.DeepEqual(values, afterValues) {
				t.Fatal("refused resolution changed retained original or decisions", err, valuesErr)
			}
		})
	}
}
