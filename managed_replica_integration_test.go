package rhiza_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/node"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

type managedReaderSource struct {
	base   rhiza.Config
	plan   operator.V1Alpha2ApplicationInitPlan
	hosts  []*managedsql.Host
	calls  atomic.Uint64
	writes atomic.Uint64
}

// Only the Kubernetes status API uses the existing authority fixture. Open
// real managed Hosts with actual QUIC listeners and the provider's SDK.
// The proxy counts requests; it never synthesizes an archive response.
func newManagedReaderSource(t *testing.T, ctx context.Context) *managedReaderSource {
	t.Helper()
	provider := os.Getenv("RHIZA_EMBEDDED_PROVIDER")
	if provider != "s3" && provider != "gcs" && provider != "azure" {
		t.Skip("requires an isolated Floci S3, GCS or Azure endpoint")
	}
	upstream, err := url.Parse(embeddedEndpoint(t))
	if err != nil {
		t.Fatal(err)
	}
	s := new(managedReaderSource)
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.calls.Add(1)
		if r.Method != http.MethodGet && r.Method != http.MethodHead && !preparedEmulatorAuthRequest(r, provider) {
			s.writes.Add(1)
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	t.Setenv("RHIZA_EMBEDDED_ENDPOINT", server.URL)
	base := embeddedStoreConfig(t)
	base.Local, base.EnableReconfiguration = false, true
	base.AdminToken = "managed-reader-test"
	base.ObjStoreDurability = rhiza.ObjectStoreDurabilityBeforeAck
	base.CheckpointInterval = time.Hour
	base.CheckpointTailBytes = 1 << 40
	ref := operator.V1Alpha2ClusterRef{Name: "fixture", Namespace: "ns", UID: "managed-reader-fixture"}
	cluster, err := types.ManagedClusterID(ref.UID, 0)
	if err != nil {
		t.Fatal(err)
	}
	base.ClusterID = string(cluster)
	const root = "managed-reader-root"
	const protocol = sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
	profile := operator.V1Alpha2RuntimeProfile{ApplicationProtocol: protocol, EvidenceFormat: protocol, InitImage: "fixture:v1", PeerPort: 9090, ProfileSecretName: "runtime", Storage: managedProviderRuntime(base)}
	profile.Storage.ObjStorePrefix = root
	tokens := []string{"reader-source-1", "reader-source-2", "reader-source-3"}
	entries := make([]operator.V1Alpha2BootstrapMember, len(tokens))
	contexts := make([]context.Context, len(tokens))
	for i, token := range tokens {
		pod := fmt.Sprintf("reader-source-pod-%d", i)
		id, err := types.ManagedNodeID(pod)
		if err != nil {
			t.Fatal(err)
		}
		var endpoint string
		contexts[i], endpoint = mixedProviderPeer(t, ctx, cluster, id)
		member := rhiza.Member{ID: id, PeerURL: "quic://" + endpoint, PublicKey: rhiza.PeerPublicKey(base.ClusterID, string(id), token)}
		entries[i] = operator.V1Alpha2BootstrapMember{PodUID: pod, Member: member}
		base.Members = append(base.Members, member)
	}
	plan, bootstrap, err := operator.BuildV1Alpha2RuntimePlan(ref, "managed-provider-logical", "managed-provider-deployment", profile, entries)
	if err != nil {
		t.Fatal(err)
	}
	store, deployment := managedProviderStatusStore(t, ref, protocol)
	if _, err := operator.InitializeV1Alpha2AuthorityWithBootstrap(ctx, store, ref, deployment, plan, bootstrap); err != nil {
		t.Fatal(err)
	}
	ns, err := node.ManagedNamespaceFor(root, ref.UID, 0, plan.AssignmentID, base.ClusterID)
	if err != nil {
		t.Fatal(err)
	}
	base.ObjStorePrefix = ns.ConfigPrefix
	s.base, s.plan = base, plan
	t.Cleanup(func() { s.stop(t) })
	for i, entry := range entries {
		cfg := managedProviderRuntime(base)
		cfg.NodeID, cfg.PeerToken = entry.Member.ID, tokens[i]
		cfg.PeerAddr = strings.TrimPrefix(entry.Member.PeerURL, "quic://")
		cfg.DataDir = filepath.Join(t.TempDir(), "voter")
		host, err := managedsql.Open(contexts[i], managedsql.Config{Runtime: cfg, Ref: ref, Store: store, Plan: plan, PodUID: entry.PodUID, StorageRoot: root})
		if host != nil {
			s.hosts = append(s.hosts, host)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, host := range s.hosts {
		for host.Ready(ctx) != nil {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(25 * time.Millisecond):
			}
		}
	}
	return s
}

func (s *managedReaderSource) stop(t *testing.T) {
	t.Helper()
	for _, host := range s.hosts {
		if err := host.Close(); err != nil {
			t.Error(err)
		}
	}
	s.hosts = nil
}

func (s *managedReaderSource) execute(t *testing.T, ctx context.Context, id, sql string) uint64 {
	t.Helper()
	result, err := s.hosts[0].Execute(ctx, rhiza.ExecuteRequest{RequestID: id, SQL: sql})
	if err != nil || result.Status != rhiza.MutationCommitted || result.Slot == 0 {
		t.Fatalf("managed write %s: %+v %v", id, result, err)
	}
	return result.Slot
}

// Replay against the original three public keys, not a roster supplied by the
// readers. Every certified decision must verify and no transition may occur.
func (s *managedReaderSource) checkRoster(t *testing.T, ctx context.Context, through uint64) {
	t.Helper()
	voters := quepaxa.Cluster{ConfigID: 1, Members: s.base.Members}
	view, err := recovery.OpenReadOnlyViewForApplicationProtocol(ctx, embeddedBucket(t, s.base), path.Join(s.base.ObjStorePrefix, s.base.ClusterID), 1, voters, sqlpolicy.ManagedRequestMaterializationPolicy, types.DefaultIdempotencyWindowSlots, s.plan.ApplicationProtocol, true)
	if err != nil {
		t.Fatal(err)
	}
	if uint64(view.Tip()) < through {
		t.Fatalf("archive tip %d below last confirmed voter write %d", view.Tip(), through)
	}
	if seal, _, ok := view.RecoveryBase(); ok {
		if seal.ConfigID != 1 || seal.Membership == nil || len(seal.Membership.Transitions) != 0 || seal.Membership.Abort != nil {
			t.Fatal("certified checkpoint changed voter membership")
		}
	}
	for _, decision := range view.Decisions() {
		if changed, err := quepaxa.DecodeReconfiguration(decision.Value); err != nil || changed {
			t.Fatalf("unexpected membership command at slot %d: %v", decision.Slot, err)
		}
	}
}

// With every publisher stopped, no background writer is included in these
// counts. The selected sync interval must exceed this whole measurement.
func (s *managedReaderSource) checkLocalReads(t *testing.T, ctx context.Context, query func(context.Context, rhiza.QueryRequest) (rhiza.QueryResponse, error), through uint64, count int64) {
	t.Helper()
	if len(s.hosts) != 0 {
		t.Fatal("hot-read isolation requires all voters stopped")
	}
	req := rhiza.QueryRequest{SQL: "SELECT COUNT(*) FROM managed_reader_rows", Consistency: rhiza.ConsistencyLocal}
	before := s.calls.Load()
	for range 8 {
		result, err := query(ctx, req)
		if err != nil || result.AppliedSlot < through || len(result.Rows) != 1 || len(result.Rows[0]) != 1 || result.Rows[0][0] != count {
			t.Fatalf("local SQL: %+v %v", result, err)
		}
	}
	if os.Getenv("GITHUB_ACTIONS") == "true" && os.Getenv("RHIZA_MANAGED_REPLICA_BENCHMARK") == "1" {
		var failed atomic.Bool
		result := testing.Benchmark(func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rows, err := query(ctx, req)
				if err != nil || len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 || rows.Rows[0][0] != count {
					failed.Store(true)
					b.Fatalf("local SQL: %+v %v", rows, err)
				}
			}
		})
		if failed.Load() || result.N == 0 {
			t.Fatal("managed replica local SQL benchmark did not complete")
		}
		t.Logf("BenchmarkManagedReplicaLocalSQL %s %s", result.String(), result.MemString())
	}
	if after := s.calls.Load(); after != before {
		t.Fatalf("local SQL contacted object storage: %d requests", after-before)
	}
}

func (s *managedReaderSource) config(t *testing.T, id string) rhiza.ManagedReplicaConfig {
	t.Helper()
	c := s.base
	return rhiza.ManagedReplicaConfig{
		ReplicaConfig: rhiza.ReplicaConfig{
			ClusterID: c.ClusterID, ReplicaID: id, DataDir: t.TempDir(), AdminToken: c.AdminToken,
			Members: replicaMembers(t, c.ClusterID, c.Members), SyncInterval: time.Hour,
			ObjStoreEndpoint: c.ObjStoreEndpoint, ObjStoreBucket: c.ObjStoreBucket,
			ObjStoreProvider: c.ObjStoreProvider, ObjStorePrefix: c.ObjStorePrefix,
			ObjStoreRegion: c.ObjStoreRegion, ObjStoreInsecure: c.ObjStoreInsecure,
			ObjStoreAccessKey: c.ObjStoreAccessKey, ObjStoreSecretKey: c.ObjStoreSecretKey,
			ObjStoreAzureStorageAccount:   c.ObjStoreAzureStorageAccount,
			ObjStoreAzureConnectionString: c.ObjStoreAzureConnectionString,
		},
		Profile:          network.ManagedPeerProfile{ApplicationProtocol: s.plan.ApplicationProtocol, BootstrapPlanDigest: s.plan.BootstrapPlanDigest, Generation: s.plan.Generation},
		BootstrapMembers: c.Members, ObjStoreDurability: c.ObjStoreDurability, EnableReconfiguration: c.EnableReconfiguration,
	}
}

func openManagedReader(t *testing.T, ctx context.Context, cfg rhiza.ManagedReplicaConfig) *rhiza.ReadReplica {
	t.Helper()
	r, err := rhiza.OpenManagedReadReplica(ctx, cfg)
	if err != nil {
		t.Fatalf("open %s: %v", cfg.ReplicaID, err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	return r
}

func checkManagedObserver(t *testing.T, ctx context.Context, r *rhiza.ReadReplica, source string, through uint64) {
	t.Helper()
	if st := r.Status(); st.Mode != rhiza.ReplicaModeManaged || !strings.HasPrefix(st.Source, source) || st.AppliedSlot < through {
		t.Fatalf("want managed observer from %s through %d: %+v", source, through, st)
	}
	if _, err := r.Query(ctx, rhiza.QueryRequest{SQL: "SELECT 1", Consistency: rhiza.ConsistencyLinearizable}); !errors.Is(err, rhiza.ErrQuorumUnavailable) {
		t.Fatalf("linearizable query: %v", err)
	}
	if _, err := r.Query(ctx, rhiza.QueryRequest{SQL: "DELETE FROM managed_reader_rows", Consistency: rhiza.ConsistencyLocal}); err == nil {
		t.Fatal("reader accepted a mutation via Query")
	}
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/sql/execute", strings.NewReader("{\"request_id\":\"blocked\",\"sql\":\"INSERT INTO managed_reader_rows VALUES (55)\"}"))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("reader execute returned %d", w.Code)
	}
}

func TestEmbeddedObjectStorageManagedReplica(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)
	s := newManagedReaderSource(t, ctx)
	s.execute(t, ctx, "schema", "CREATE TABLE managed_reader_rows(id INTEGER PRIMARY KEY)")
	s.execute(t, ctx, "seed", "INSERT INTO managed_reader_rows VALUES (7)")
	cfg := s.config(t, "observer-a")
	a := openManagedReader(t, ctx, cfg)
	b := openManagedReader(t, ctx, s.config(t, "observer-b"))
	live := s.execute(t, ctx, "live", "INSERT INTO managed_reader_rows VALUES (8)")
	for _, r := range []*rhiza.ReadReplica{a, b} {
		// A selected follower may still be applying the leader's acknowledged slot.
		for r.Status().AppliedSlot < live {
			if err := r.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if r.Status().AppliedSlot < live {
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(25 * time.Millisecond):
				}
			}
		}
		checkManagedObserver(t, ctx, r, "peer:", live)
		rows, err := r.Query(ctx, rhiza.QueryRequest{SQL: "SELECT id FROM managed_reader_rows ORDER BY id", Consistency: rhiza.ConsistencyLocal})
		if err != nil || len(rows.Rows) != 2 || rows.Rows[0][0] != int64(7) || rows.Rows[1][0] != int64(8) {
			t.Fatalf("peer rows: %+v %v", rows, err)
		}
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	through := s.execute(t, ctx, "tail", "INSERT INTO managed_reader_rows VALUES (9)")
	s.stop(t)
	s.checkRoster(t, ctx, through)
	writes, calls := s.writes.Load(), s.calls.Load()
	if err := a.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	checkManagedObserver(t, ctx, a, "object-store", through)
	if s.calls.Load() == calls {
		t.Fatal("fallback never contacted archive")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	reject := func(name string, bad rhiza.ManagedReplicaConfig) {
		t.Helper()
		if r, err := rhiza.OpenManagedReadReplica(ctx, bad); err == nil {
			r.Close()
			t.Fatalf("accepted %s", name)
		}
	}
	bad := cfg
	bad.Profile.BootstrapPlanDigest = strings.Repeat("0", 64)
	reject("mismatched bootstrap plan", bad)
	bad = cfg
	bad.ReplicaID = "other-reader"
	reject("reuse of another replica's directory", bad)
	bad = s.config(t, string(s.base.Members[0].ID))
	reject("observer with voter identity", bad)
	restarted := openManagedReader(t, ctx, cfg)
	checkManagedObserver(t, ctx, restarted, "object-store", through)
	s.checkLocalReads(t, ctx, restarted.Query, through, 3)
	if err := restarted.Close(); err != nil {
		t.Fatal(err)
	}
	if n := s.writes.Load() - writes; n != 0 {
		t.Fatalf("reader issued %d archive mutations", n)
	}
}
