package managedsql_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/mrchypark/rhiza"
	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

// Run against a fresh disposable Floci S3 instance. Only Kubernetes status
// is simulated: both quorums, WALs, SQL projections and object CAS are real.
func TestEmbeddedGuardedGenerationTransition(t *testing.T) {
	endpoint, set := os.LookupEnv("RHIZA_EMBEDDED_GUARD_S3_ENDPOINT")
	if !set {
		t.Skip("requires isolated Floci RHIZA_EMBEDDED_GUARD_S3_ENDPOINT")
	}
	addr, err := netip.ParseAddrPort(endpoint)
	if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 {
		t.Fatal("requires loopback Floci host:port")
	}
	client, err := minio.New(endpoint, &minio.Options{Creds: credentials.NewStaticV4("test", "test", ""), Region: "us-east-1", BucketLookup: minio.BucketLookupPath})
	if err != nil {
		t.Fatal(err)
	}
	// The existing cluster fixture binds this exact bucket into genesis.
	const bucket = "bucket"
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if exists, err := client.BucketExists(ctx, bucket); err != nil || exists {
		t.Fatalf("expected unused fixture bucket: exists=%v err=%v", exists, err)
	}
	if err := client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := client.RemoveBucket(ctx, bucket); err != nil {
			t.Error(err)
		}
	})
	for _, mode := range []types.ObjectStoreDurability{types.ObjectStoreDurabilityBeforeAck, types.ObjectStoreDurabilityAsync} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer cancel()
			id := fmt.Sprintf("%x-", rand.Text()[:8])
			src, from, openSource, rejectSourceRestart := managedsql.EmbeddedGuardFixture(t, endpoint, id, mode)
			dst, to, openTarget, _ := managedsql.EmbeddedGuardFixture(t, endpoint, "restored-"+id, mode)
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				for _, prefix := range []string{from, to} {
					for item := range client.ListObjects(ctx, bucket, minio.ListObjectsOptions{Prefix: prefix + "/", Recursive: true}) {
						if item.Err != nil {
							t.Error(item.Err)
							return
						}
						if err := client.RemoveObject(ctx, bucket, item.Key, minio.RemoveObjectOptions{}); err != nil {
							t.Error(err)
						}
					}
				}
			})
			store, err := objectstore.NewBucketWithoutProvisioning(ctx, objectstore.Config{
				Provider: objectstore.ProviderS3, Endpoint: endpoint, Bucket: bucket, Region: "us-east-1", Insecure: true, AccessKey: "test", SecretKey: "test",
			})
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			sealer, err := recovery.NewAppendOnlyManager(store, from, 1)
			if err != nil {
				t.Fatal(err)
			}
			defer sealer.Close()
			startApps := func(hosts []*managedsql.Host) []managedruntime.App {
				t.Helper()
				var apps []managedruntime.App
				for _, h := range hosts {
					var app managedruntime.App = embeddedGuardApp{h}
					plan := []rhiza.Migration{{Version: 1, Name: "create-items", Statements: []rhiza.SQLStatement{{SQL: "CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT NOT NULL)"}}}}
					if err := app.Migrate(ctx, plan); err != nil {
						t.Fatal("embedded application migration", err)
					}
					apps = append(apps, app)
				}
				return apps
			}
			old := startApps(openSource(ctx, [32]byte{}))
			write := func(h managedruntime.App, requestID, sql string) uint64 {
				t.Helper()
				ack, err := h.Execute(ctx, managedsql.ExecuteRequest{RequestID: requestID, SQL: sql})
				if err != nil || ack.Status != types.MutationCommitted {
					t.Fatalf("write %s: %s %v", requestID, ack.Status, err)
				}
				return uint64(ack.Slot)
			}
			slot := write(old[1], "seed", "INSERT INTO items VALUES(1,'before')")
			checkEmbeddedProbe(t, ctx, old[0], src, slot, http.StatusOK)

			// Async ACK alone doesn't guarantee publication. Recover only the
			// independently observed published prefix, not an assumed WAL tip.
			for {
				tip, err := sealer.CheckUnsealedTip(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if uint64(tip) >= slot {
					break
				}
				if mode != types.ObjectStoreDurabilityAsync {
					t.Fatal("BeforeAck returned before publication")
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(50 * time.Millisecond):
				}
			}
			if err := sealer.SealForRecovery(ctx, id); err != nil {
				t.Fatal(err)
			}
			cut, err := recovery.Fork(ctx, store, recovery.ForkOptions{
				SourcePrefix: from, TargetPrefix: to, OperationID: id, ApplicationProtocol: src.Plan.ApplicationProtocol,
				SourceBootstrap: quepaxa.Cluster{ConfigID: 1, Members: src.Runtime.Members},
				TargetMembers:   dst.Runtime.Members, TargetMembership: recovery.NewMembershipRecord(string(dst.Runtime.ClusterID), dst.Runtime.Members, string(mode)),
			})
			if err != nil || cut.Tip < slot {
				t.Fatalf("fork tip=%d slot=%d: %v", cut.Tip, slot, err)
			}
			anchor, pin, err := recovery.ReadGenerationAnchor(ctx, store, to)
			if err != nil || pin == [32]byte{} || anchor.OperationID != id || anchor.SourceTip != cut.Tip || anchor.SourcePrefixHash != cut.PrefixHash || anchor.SourceManifest != cut.ManifestHash {
				t.Fatal("invalid recovery anchor", err)
			}
			fresh := startApps(openTarget(ctx, pin))
			checkEmbeddedProbe(t, ctx, fresh[0], dst, cut.Tip, http.StatusOK)
			for i, h := range old {
				if err := h.Ready(ctx); err != nil {
					t.Fatal("old writer not live", err)
				}
				checkEmbeddedProbe(t, ctx, h, src, slot, http.StatusServiceUnavailable)
				if _, err := h.Query(ctx, managedsql.QueryRequest{SQL: "SELECT v FROM items WHERE id=1", Consistency: "linearizable"}); !errors.Is(err, network.ErrDurabilityUnavailable) {
					t.Fatalf("sealed reader %d: expected durability refusal, got %v", i, err)
				}
				ack, err := h.Execute(ctx, managedsql.ExecuteRequest{RequestID: "stale", SQL: "UPDATE items SET v='stale'"})
				if !errors.Is(err, network.ErrDurabilityUnavailable) || ack.Status == types.MutationCommitted {
					t.Fatalf("sealed writer %d: %s %v", i, ack.Status, err)
				}
			}
			read := func(h managedruntime.App, expected string) {
				t.Helper()
				out, err := h.Query(ctx, managedsql.QueryRequest{SQL: "SELECT v FROM items WHERE id=1", Consistency: "linearizable"})
				if err != nil || out.AppliedSlot < cut.Tip || len(out.Rows) != 1 || len(out.Rows[0]) != 1 || out.Rows[0][0] != expected {
					t.Fatalf("readback %q: %+v %v", expected, out, err)
				}
			}
			for _, h := range fresh {
				read(h, "before")
			}
			if write(fresh[1], "successor", "UPDATE items SET v='after'") <= cut.Tip {
				t.Fatal("successor did not advance sealed cut")
			}
			rejectSourceRestart(ctx)
			read(fresh[2], "after")
			if err := sealer.VerifyRecoverySeal(ctx, id); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Adapt the three named KV operations just like managedruntime's managedApp.
// Every operation, including the challenge, goes to the live embedded Host.
type embeddedGuardApp struct{ *managedsql.Host }

func (a embeddedGuardApp) KVPut(ctx context.Context, req rhiza.KVMutationRequest) (rhiza.KVMutationResponse, error) {
	return a.KVMutate(ctx, "put", req)
}

func (a embeddedGuardApp) KVCAS(ctx context.Context, req rhiza.KVMutationRequest) (rhiza.KVMutationResponse, error) {
	return a.KVMutate(ctx, "cas", req)
}

func (a embeddedGuardApp) KVDelete(ctx context.Context, req rhiza.KVMutationRequest) (rhiza.KVMutationResponse, error) {
	return a.KVMutate(ctx, "delete", req)
}

func checkEmbeddedProbe(t *testing.T, ctx context.Context, app managedruntime.App, cfg managedsql.Config, minimum uint64, want int) {
	t.Helper()
	server := httptest.NewServer(managedruntime.WithGuardProbe(http.NotFoundHandler(), app))
	defer server.Close()
	var challenge [32]byte
	rand.Read(challenge[:])
	nonce := hex.EncodeToString(challenge[:])
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/recovery/probe?nonce="+nonce, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+cfg.Runtime.AdminToken)
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != want {
		t.Fatalf("probe status %d, want %d", resp.StatusCode, want)
	}
	if want != http.StatusOK {
		return
	}
	var p network.RecoveryProbe
	if err := json.NewDecoder(resp.Body).Decode(&p); err != nil || !network.VerifyRecoveryProbe(p, nonce, cfg.Runtime.AdminToken) ||
		!p.Status.Ready || !p.Status.Quorum || p.Status.ClusterID != string(cfg.Runtime.ClusterID) ||
		p.Status.NodeID != string(cfg.Runtime.NodeID) || p.Status.Durability != string(cfg.Runtime.ObjStoreDurability) ||
		p.Status.CertifiedTip < minimum || p.Status.AppliedTip < minimum {
		t.Fatal("invalid signed generation probe", err)
	}
}
