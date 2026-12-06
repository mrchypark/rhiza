//go:build rhiza_local_testhooks

package managedsql

import (
	"bytes"
	"context"
	"io"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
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
			}
			if !bytes.Equal(before, readHead()) {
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
			if err := fixture.closeHost(hosts[1]); err != nil {
				t.Fatal(err)
			}
			noQuorum, stop := context.WithTimeout(ctx, 300*time.Millisecond)
			defer stop()
			if result, err := hosts[0].Execute(noQuorum, ExecuteRequest{RequestID: "async-no-quorum", SQL: "INSERT INTO async_ack VALUES(3)"}); err == nil {
				t.Fatal("Async acknowledged without quorum", result)
			}
		})
	}
}
