//go:build rhiza_local_testhooks

package managedsql

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

// Real managed Hosts, QUIC recorder quorum and S3 adapter; only publication is held.
func TestManagedSQLDurabilityACKBeforePublication(t *testing.T) {
	for _, mode := range []types.ObjectStoreDurability{types.ObjectStoreDurabilityAsync, types.ObjectStoreDurabilityBeforeAck} {
		t.Run(string(mode), func(t *testing.T) {
			paused := pauseCertifiedRecoveryBackground(t)
			configs, fixture := sqlClusterWithPeerReservation(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, 3, false, func(f *sqlStatusFixture, id types.NodeID, _ int) string {
				return f.reservePeer(t, id)
			}, mode)
			var armed atomic.Bool
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { armed.Store(false); once.Do(func() { close(release) }) }
			fixture.source.putReady = make(chan string, 32)
			fixture.source.putRelease = release
			fixture.source.putPrefix = "/archive/"
			fixture.source.putEnabled = &armed
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			defer unblock()
			hosts := make([]*Host, len(configs))
			for i := range configs {
				host, err := fixture.open(ctx, configs[i])
				if host != nil {
					hosts[i] = host
					t.Cleanup(func() {
						unblock()
						if err := fixture.closeHost(host); err != nil {
							t.Error(err)
						}
					})
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			for _, host := range hosts {
				readySQL(t, host)
			}
			paused(ctx, len(hosts))
			if _, err := hosts[0].Execute(ctx, ExecuteRequest{RequestID: "async-schema", SQL: "CREATE TABLE async_ack(v INTEGER)"}); err != nil {
				t.Fatal(err)
			}
			cfg := configs[0].Runtime
			bucket, err := objectstore.NewBucketForNamespace(ctx, objectstore.Config{Provider: objectstore.ProviderS3, Endpoint: cfg.ObjStoreEndpoint, Bucket: cfg.ObjStoreBucket, Region: cfg.ObjStoreRegion, Insecure: cfg.ObjStoreInsecure, AccessKey: cfg.ObjStoreAccessKey, SecretKey: cfg.ObjStoreSecretKey}, fixture.source.finalPrefix)
			if err != nil {
				t.Fatal(err)
			}
			defer bucket.Close()
			readHead := func() []byte {
				t.Helper()
				r, err := bucket.Get(ctx, fixture.source.finalPrefix+"/archive/head.bin")
				if err != nil {
					if bucket.IsObjNotFoundErr(err) {
						return nil
					}
					t.Fatal(err)
				}
				defer r.Close()
				data, err := io.ReadAll(r)
				if err != nil {
					t.Fatal(err)
				}
				return data
			}
			before := readHead()
			armed.Store(true)
			writeCtx, stop := context.WithTimeout(ctx, 2*time.Second)
			ack, writeErr := hosts[0].Execute(writeCtx, ExecuteRequest{RequestID: "async-first", SQL: "INSERT INTO async_ack VALUES(1)"})
			stop()
			if mode == types.ObjectStoreDurabilityBeforeAck {
				if writeErr == nil {
					t.Fatal("BeforeAck acknowledged blocked archive publication", ack)
				}
				select {
				case <-fixture.source.putReady:
				default:
					t.Fatal("BeforeAck did not reach the actual archive PUT gate", writeErr)
				}
			} else {
				if writeErr != nil || ack.Slot == 0 || ack.Status != types.MutationCommitted {
					t.Fatal("actual Async ACK failed", ack, writeErr)
				}
				state, err := hosts[0].node.ManagedState()
				if err != nil || state.CertifiedTip < ack.Slot || state.AppliedTip < ack.Slot {
					t.Fatal("ACK precedes certified/applied history", state, err)
				}
				if !armed.Load() {
					t.Fatal("publication gate was not armed for original recovery")
				}
				select {
				case <-release:
					t.Fatal("publication gate released before original recovery")
				default:
				}
				resolveCtx, stopResolve := context.WithTimeout(ctx, 2*time.Second)
				resolved, resolveErr := hosts[0].RecoverRequest(resolveCtx, network.RequestStatusRequest{Kind: "sql", RequestID: "async-first"})
				stopResolve()
				if resolveErr != nil || resolved.SQL == nil || resolved.SQL.MutationReceipt != ack.MutationReceipt {
					t.Fatal("unpublished Async SQL original receipt unavailable", resolved, ack, resolveErr)
				}
				afterResolve := readHead()
				if !armed.Load() || !bytes.Equal(before, afterResolve) {
					t.Fatal("unpublished SQL recovery changed remote HEAD or released gate")
				}
				t.Logf("unpublished Async SQL recovery retained exact receipt=%+v HEAD_equal=true HEAD_sha256=%x gate_armed=true", resolved.SQL.MutationReceipt, sha256.Sum256(afterResolve))
			}
			// The SQL transaction rolls its first statement back and retains a
			// terminal rejection at the actual certified slot.
			rejectedRequest := ExecuteRequest{RequestID: "async-rejected", Statements: []types.SQLStatement{
				{SQL: "INSERT INTO async_ack VALUES(99)"},
				{SQL: "INSERT INTO missing_async_table VALUES(1)"},
			}}
			rejectCtx, stopReject := context.WithTimeout(ctx, 2*time.Second)
			rejected, rejectErr := hosts[0].Execute(rejectCtx, rejectedRequest)
			stopReject()
			original, found, originalErr := hosts[0].node.RetainedRequest(ctx, "sql", rejectedRequest.RequestID)
			if originalErr != nil || !found || original.Receipt.Status != types.MutationRejected || original.Receipt.ErrorCode != types.MutationErrorCodeExecutionFailed {
				t.Fatal("actual rejected original unavailable", original, found, originalErr)
			}
			selector := network.RequestStatusRequest{Kind: "sql", RequestID: rejectedRequest.RequestID}
			if mode == types.ObjectStoreDurabilityBeforeAck {
				if !errors.Is(rejectErr, network.ErrCommitUnknown) {
					t.Fatal("BeforeAck returned unconfirmed rejected result", rejected, rejectErr)
				}
				recoverCtx, stopRecover := context.WithTimeout(ctx, 300*time.Millisecond)
				resolved, recoverErr := hosts[0].RecoverRequest(recoverCtx, selector)
				stopRecover()
				if !errors.Is(recoverErr, network.ErrCommitUnknown) || resolved.SQL != nil {
					t.Fatal("BeforeAck recovered rejected receipt without publication", resolved, recoverErr)
				}
			} else {
				if rejectErr != nil || rejected.MutationReceipt != original.Receipt {
					t.Fatal("actual Async rejection failed", rejected, original, rejectErr)
				}
				// Model a lost response hint, not a synthetic receipt or certificate.
				hosts[0].rememberRequestOutcome(applicationOriginal{kind: "sql", sql: rejectedRequest}, &network.CommitUnknownError{RequestID: selector.RequestID}, types.MutationReceipt{})
				canceled, stopCanceled := context.WithCancel(ctx)
				stopCanceled()
				if _, err := hosts[0].RecoverRequest(canceled, selector); !errors.Is(err, network.ErrCommitUnknown) {
					t.Fatal("canceled rejection recovery succeeded", err)
				}
				hosts[0].recoveryMu.Lock()
				_, pending := hosts[0].recoveryTargets[selector]
				hosts[0].recoveryMu.Unlock()
				if !pending {
					t.Fatal("canceled recovery cleared rejection hint")
				}
				resolved, recoverErr := hosts[0].RecoverRequest(ctx, selector)
				if recoverErr != nil || resolved.SQL == nil || resolved.SQL.MutationReceipt != original.Receipt {
					t.Fatal("unpublished Async rejected receipt unavailable", resolved, original.Receipt, recoverErr)
				}
				hosts[0].recoveryMu.Lock()
				_, pending = hosts[0].recoveryTargets[selector]
				hosts[0].recoveryMu.Unlock()
				if pending {
					t.Fatal("terminal rejection recovery left pending hint")
				}
				duplicate, duplicateErr := hosts[0].Execute(ctx, rejectedRequest)
				if duplicateErr != nil || duplicate.MutationReceipt != original.Receipt {
					t.Fatal("duplicate rejected request changed canonical receipt", duplicate, duplicateErr)
				}
				t.Logf("unpublished Async rejected recovery exact receipt=%+v hint_cleared=true duplicate_same=true gate_armed=%t", resolved.SQL.MutationReceipt, armed.Load())
			}
			if !armed.Load() || !bytes.Equal(before, readHead()) {
				t.Fatal("blocked publication changed the actual remote HEAD")
			}
			unblock()
			if mode != types.ObjectStoreDurabilityAsync {
				return
			}
			if err := fixture.closeHost(hosts[2]); err != nil {
				t.Fatal(err)
			}
			second, err := hosts[0].Execute(ctx, ExecuteRequest{RequestID: "async-single-fault", SQL: "INSERT INTO async_ack VALUES(2)"})
			if err != nil || second.Status != types.MutationCommitted {
				t.Fatal("surviving quorum lost Async availability", second, err)
			}
			rows, err := hosts[1].Query(ctx, QueryRequest{SQL: "SELECT v FROM async_ack ORDER BY v", Consistency: "linearizable"})
			if err != nil || !reflect.DeepEqual(rows.Rows, [][]any{{int64(1)}, {int64(2)}}) {
				t.Fatal("ACK data lost after one voter stopped", rows, err)
			}
			for _, original := range []struct {
				id      string
				receipt types.MutationReceipt
			}{{"async-first", ack.MutationReceipt}, {"async-single-fault", second.MutationReceipt}} {
				resolved, err := hosts[0].RecoverRequest(ctx, network.RequestStatusRequest{Kind: "sql", RequestID: original.id})
				if err != nil || resolved.SQL == nil || resolved.SQL.MutationReceipt != original.receipt {
					t.Fatal("Async original SQL receipt changed after single Host outage", original.id, resolved, err)
				}
			}
			if _, err := hosts[0].RecoverRequest(ctx, network.RequestStatusRequest{Kind: "sql", RequestID: "missing-async-original"}); !errors.Is(err, network.ErrCommitUnknown) {
				t.Fatal("Async manufactured a missing SQL original", err)
			}
			if err := fixture.closeHost(hosts[1]); err != nil {
				t.Fatal(err)
			}
			noQuorum, stop := context.WithTimeout(ctx, 300*time.Millisecond)
			defer stop()
			if result, err := hosts[0].Execute(noQuorum, ExecuteRequest{RequestID: "async-no-quorum", SQL: "INSERT INTO async_ack VALUES(3)"}); err == nil {
				t.Fatal("Async acknowledged without quorum", result)
			}
			resolveCtx, stopResolve := context.WithTimeout(ctx, 300*time.Millisecond)
			defer stopResolve()
			if _, err := hosts[0].RecoverRequest(resolveCtx, network.RequestStatusRequest{Kind: "sql", RequestID: "async-first"}); !errors.Is(err, network.ErrCommitUnknown) {
				t.Fatal("Async resolved SQL original without live quorum", err)
			}
			minorityCtx, stopMinority := context.WithTimeout(ctx, 300*time.Millisecond)
			defer stopMinority()
			if result, err := hosts[0].RecoverRequest(minorityCtx, selector); !errors.Is(err, network.ErrCommitUnknown) || result.SQL != nil {
				t.Fatal("Async resolved rejected original without live quorum", result, err)
			}
		})
	}
}
