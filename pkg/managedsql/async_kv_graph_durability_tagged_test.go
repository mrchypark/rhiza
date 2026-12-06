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

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

// Actual managed Host APIs, QUIC quorum and S3 adapter. Not a provider matrix,
// Kubernetes qualification, restart test or throughput measurement.
func TestManagedKVGraphDurabilityACKBeforePublication(t *testing.T) {
	for _, kind := range []string{"kv", "graph"} {
		for _, mode := range []types.ObjectStoreDurability{types.ObjectStoreDurabilityAsync, types.ObjectStoreDurabilityBeforeAck} {
			t.Run(kind+"/"+string(mode), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
				t.Cleanup(cancel)
				// Reuse the existing background hook, but hold only archive workers:
				// pausing checkpoint workers would prevent Graph's initial root.
				var archiveWorkers atomic.Int32
				archiveRelease := make(chan struct{})
				var archiveOnce sync.Once
				allowArchive := func() { archiveOnce.Do(func() { close(archiveRelease) }) }
				restore := localtesthooks.SetBackgroundPublication(func(worker context.Context, phase string) {
					if phase == "archive" {
						archiveWorkers.Add(1)
						select {
						case <-archiveRelease:
						case <-worker.Done():
						}
					}
				})
				t.Cleanup(restore)
				protocol := sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
				if kind == "graph" {
					protocol = sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol
				}
				configs, fixture := sqlClusterWithPeerReservation(t, protocol, 3, false, func(f *sqlStatusFixture, id types.NodeID, _ int) string {
					return f.reservePeer(t, id)
				}, mode)
				(&sqlWireCloseLifecycle{acceptedPUT: make(chan string, 16)}).observePUTFailures(t, fixture)
				// Install the existing wire control before workers start; arm it only
				// after real Graph root/bootstrap and a public warmup have completed.
				var armed atomic.Bool
				release := make(chan struct{})
				var once sync.Once
				unblock := func() { armed.Store(false); once.Do(func() { close(release) }) }
				fixture.source.putReady = make(chan string, 32)
				fixture.source.putRelease = release
				fixture.source.putPrefix = "/archive/"
				fixture.source.putEnabled = &armed
				t.Cleanup(unblock)
				hosts := make([]*Host, len(configs))
				for i := range configs {
					// Existing functional-fixture cadence, not a product timeout change.
					configs[i].Runtime.ObjStoreSyncInterval = 10 * time.Millisecond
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
						t.Fatal("open", err)
					}
				}
				write := func(operation context.Context, host *Host, id, payload string) (types.MutationReceipt, error) {
					if kind == "kv" {
						response, err := host.KVMutate(operation, "put", network.KVMutationRequest{RequestID: id, Key: id, Value: []byte(payload)})
						return response.MutationReceipt, err
					}
					response, err := host.GraphExecute(operation, types.GraphCommand{RequestID: id, Cypher: "CREATE (:AsyncGate {id:$id,payload:$payload})", Args: map[string]any{"id": id, "payload": payload}})
					return response.MutationReceipt, err
				}
				warm, err := write(ctx, hosts[0], "gate-warmup", "warmup")
				if err != nil || warm.Status != types.MutationCommitted {
					t.Fatal("public warmup before publication gate", warm, err)
				}
				for _, host := range hosts {
					readySQL(t, host)
				}
				for archiveWorkers.Load() < int32(len(hosts)) {
					select {
					case <-ctx.Done():
						t.Fatal("archive workers did not enter the existing hook", ctx.Err())
					case <-time.After(10 * time.Millisecond):
					}
				}
				cfg := configs[0].Runtime
				bucket, err := objectstore.NewBucketForNamespace(ctx, objectstore.Config{Provider: objectstore.ProviderS3, Endpoint: cfg.ObjStoreEndpoint, Bucket: cfg.ObjStoreBucket, Region: cfg.ObjStoreRegion, Insecure: cfg.ObjStoreInsecure, AccessKey: cfg.ObjStoreAccessKey, SecretKey: cfg.ObjStoreSecretKey}, fixture.source.finalPrefix)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := bucket.Close(); err != nil {
						t.Error(err)
					}
				})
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
				armed.Store(true)
				before := readHead()
				operation, stop := context.WithTimeout(ctx, 2*time.Second)
				ack, writeErr := write(operation, hosts[0], "gate-first", "exact-first-payload")
				stop()
				t.Logf("first ACK mode=%s kind=%s receipt=%+v error=%v", mode, kind, ack, writeErr)
				if !bytes.Equal(before, readHead()) {
					t.Fatal("armed publication gate changed remote HEAD")
				}
				if mode == types.ObjectStoreDurabilityBeforeAck {
					if writeErr == nil {
						t.Fatal("BeforeAck acknowledged blocked archive publication", ack)
					}
					select {
					case <-fixture.source.putReady:
						t.Log("BeforeAck actual archive PUT gate observed; error is not proof of noncommit")
					default:
						t.Fatal("BeforeAck failed without reaching actual archive PUT gate", writeErr)
					}
					return
				}
				if writeErr != nil || ack.Status != types.MutationCommitted || ack.Slot == 0 {
					t.Fatal("Async did not ACK while publication was held", ack, writeErr)
				}
				state, err := hosts[0].node.ManagedState()
				if err != nil || state.CertifiedTip < ack.Slot || state.AppliedTip < ack.Slot {
					t.Fatal("Async ACK lacks certified/applied history", state, err)
				}
				// Release the actual archive workers only after the ACK, while the
				// S3 PUT gate remains armed. No managed raw Server API is exposed.
				allowArchive()
				select {
				case <-fixture.source.putReady:
					t.Log("Async ACK preceded actual archive PUT gate; remote HEAD still unchanged")
				case <-ctx.Done():
					t.Fatal("actual archive publication never reached the gate", ctx.Err())
				}
				if !bytes.Equal(before, readHead()) {
					t.Fatal("blocked actual publisher changed remote HEAD")
				}
				if !armed.Load() {
					t.Fatal("actual publication gate disarmed before original recovery")
				}
				select {
				case <-release:
					t.Fatal("actual publication gate released before original recovery")
				default:
				}
				resolveCtx, stopResolve := context.WithTimeout(ctx, 2*time.Second)
				resolved, resolveErr := hosts[0].RecoverRequest(resolveCtx, network.RequestStatusRequest{Kind: kind, RequestID: "gate-first"})
				stopResolve()
				var unpublishedReceipt types.MutationReceipt
				if kind == "kv" && resolved.KV != nil {
					unpublishedReceipt = resolved.KV.MutationReceipt
				} else if kind == "graph" && resolved.Graph != nil {
					unpublishedReceipt = resolved.Graph.MutationReceipt
				}
				if resolveErr != nil || unpublishedReceipt != ack {
					t.Fatal("unpublished Async original receipt unavailable", kind, unpublishedReceipt, ack, resolveErr)
				}
				afterResolve := readHead()
				if !armed.Load() || !bytes.Equal(before, afterResolve) {
					t.Fatal("unpublished recovery changed remote HEAD or released gate", kind)
				}
				t.Logf("unpublished Async %s recovery retained exact receipt=%+v HEAD_equal=true HEAD_sha256=%x gate_armed=true", kind, unpublishedReceipt, sha256.Sum256(afterResolve))
				unblock()
				if err := fixture.closeHost(hosts[2]); err != nil {
					t.Fatal(err)
				}
				second, err := write(ctx, hosts[0], "gate-second", "exact-second-payload")
				if err != nil || second.Status != types.MutationCommitted {
					t.Fatal("surviving quorum did not ACK", second, err)
				}
				for i, host := range hosts[:2] {
					for _, original := range []struct {
						id, payload string
						receipt     types.MutationReceipt
					}{{"gate-first", "exact-first-payload", ack}, {"gate-second", "exact-second-payload", second}} {
						if kind == "kv" {
							value, err := host.KVGet(ctx, network.KVGetRequest{Key: original.id, Consistency: "linearizable"})
							if err != nil || !value.Found || !bytes.Equal(value.Value, []byte(original.payload)) {
								t.Fatal("surviving KV payload", i, value, err)
							}
						} else {
							value, err := host.GraphQuery(ctx, network.GraphQueryRequest{Cypher: "MATCH (n:AsyncGate {id:$id}) RETURN n.payload", Args: map[string]any{"id": original.id}, Consistency: "linearizable"})
							if err != nil || !reflect.DeepEqual(value.Rows, [][]any{{original.payload}}) {
								t.Fatal("surviving Graph payload or duplicate", i, value, err)
							}
						}
						retained, err := host.RecoverRequest(ctx, network.RequestStatusRequest{Kind: kind, RequestID: original.id})
						var receipt types.MutationReceipt
						if kind == "kv" && retained.KV != nil {
							receipt = retained.KV.MutationReceipt
						} else if kind == "graph" && retained.Graph != nil {
							receipt = retained.Graph.MutationReceipt
						}
						if err != nil || receipt != original.receipt {
							t.Fatal("surviving original receipt changed", i, original.id, receipt, original.receipt, err)
						}
					}
				}
				missing, missingErr := hosts[0].RecoverRequest(ctx, network.RequestStatusRequest{Kind: kind, RequestID: "never-submitted"})
				if !errors.Is(missingErr, network.ErrCommitUnknown) || missing.KV != nil || missing.Graph != nil {
					t.Fatal("Async manufactured a missing original", missing, missingErr)
				}
				if err := fixture.closeHost(hosts[1]); err != nil {
					t.Fatal(err)
				}
				minority, stop := context.WithTimeout(ctx, 300*time.Millisecond)
				defer stop()
				result, err := write(minority, hosts[0], "gate-no-quorum", "must-not-ack")
				if err == nil {
					t.Fatal("Async acknowledged without quorum", result)
				}
				resolution, stopResolution := context.WithTimeout(ctx, 300*time.Millisecond)
				retained, resolveErr := hosts[0].RecoverRequest(resolution, network.RequestStatusRequest{Kind: kind, RequestID: "gate-first"})
				stopResolution()
				if !errors.Is(resolveErr, network.ErrCommitUnknown) || retained.KV != nil || retained.Graph != nil {
					t.Fatal("minority resolved a retained original without live quorum", retained, resolveErr)
				}
				t.Logf("single-host outage preserved both exact payloads/receipts on survivors; true minority rejected: %v", err)
			})
		}
	}
}
