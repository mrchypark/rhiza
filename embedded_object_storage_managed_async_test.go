package rhiza_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/node"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// Selected by the existing three-provider lane; no local/cloud fallback.
func TestEmbeddedObjectStorageManagedAsyncACKAndRestart(t *testing.T) {
	provider := os.Getenv("RHIZA_EMBEDDED_PROVIDER")
	if provider != "s3" && provider != "gcs" && provider != "azure" {
		t.Skip("requires an isolated Floci provider")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	base := embeddedStoreConfig(t)
	base.Local = false
	base.ObjStoreDurability = types.ObjectStoreDurabilityAsync
	base.ObjStoreSyncInterval = time.Hour
	base.CheckpointInterval = time.Hour
	base.AdminToken = "managed-async-local-admin"
	const protocol = sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
	const root, assignmentID = "managed-async", "managed-async-assignment"
	ref := operator.V1Alpha2ClusterRef{Name: "fixture", Namespace: "ns", UID: "managed-async-provider"}
	cluster, err := types.ManagedClusterID(ref.UID, 0)
	if err != nil {
		t.Fatal(err)
	}
	namespace, err := node.ManagedNamespaceFor(root, ref.UID, 0, assignmentID, string(cluster))
	if err != nil {
		t.Fatal(err)
	}
	base.ClusterID, base.ObjStorePrefix = string(cluster), namespace.ConfigPrefix
	configs := make([]managedsql.Config, 3)
	contexts := make([]context.Context, 3)
	members := make([]quepaxa.Member, 3)
	for i := range configs {
		pod := fmt.Sprintf("async-pod-%d", i)
		id, err := types.ManagedNodeID(pod)
		if err != nil {
			t.Fatal(err)
		}
		token := fmt.Sprintf("async-peer-%d", i)
		peerCtx, endpoint := mixedProviderPeer(t, ctx, cluster, id)
		contexts[i] = peerCtx
		members[i] = quepaxa.Member{ID: id, PeerURL: "quic://" + endpoint, PublicKey: quepaxa.PublicKey(network.PeerPublicKey(cluster, id, token))}
		configs[i].Runtime = managedProviderRuntime(base)
		configs[i].Runtime.NodeID, configs[i].Runtime.PeerToken, configs[i].Runtime.PeerAddr = id, token, endpoint
		configs[i].Runtime.DataDir = filepath.Join(t.TempDir(), "data")
		configs[i].PodUID, configs[i].StorageRoot, configs[i].Ref = pod, root, ref
	}
	for i := range configs {
		configs[i].Runtime.Members = members
	}
	probe := node.New(&configs[0].Runtime)
	physical, _, err := probe.PreparedStartupBindingDigestsForProtocol(protocol)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := probe.ManagedBootstrapPlanDigestForProtocol(physical, protocol, protocol)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := operator.NewV1Alpha2ApplicationInitPlan(ref, "managed-provider-logical", "managed-provider-deployment", assignmentID, physical, digest, protocol)
	if err != nil {
		t.Fatal(err)
	}
	plan.ApplicationProtocol = protocol
	bootstrap := operator.V1Alpha2BootstrapPlan{ClusterID: cluster, PhysicalBinding: physical, EvidenceFormat: protocol, Durability: types.ObjectStoreDurabilityAsync}
	for i := range members {
		bootstrap.Members = append(bootstrap.Members, operator.V1Alpha2BootstrapMember{PodUID: configs[i].PodUID, Member: members[i]})
	}
	store, deployment := managedProviderStatusStore(t, ref, protocol)
	if _, err := operator.InitializeV1Alpha2AuthorityWithBootstrap(ctx, store, ref, deployment, plan, bootstrap); err != nil {
		t.Fatal(err)
	}
	hosts := make([]*managedsql.Host, len(configs))
	t.Cleanup(func() {
		for _, host := range hosts {
			if host != nil {
				if err := host.Close(); err != nil {
					t.Error(err)
				}
			}
		}
	})
	for i := range configs {
		configs[i].Plan, configs[i].Store = plan, store
		hosts[i], err = managedsql.Open(contexts[i], configs[i])
		if err != nil {
			t.Fatal(err)
		}
	}
	waitReady := func(host *managedsql.Host) {
		t.Helper()
		for host.Ready(ctx) != nil {
			select {
			case <-ctx.Done():
				t.Fatal("managed Async readiness", ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	for _, host := range hosts {
		waitReady(host)
	}
	if _, err := hosts[0].Execute(ctx, managedsql.ExecuteRequest{RequestID: "async-schema", SQL: "CREATE TABLE async_provider(v INTEGER)"}); err != nil {
		t.Fatal(err)
	}
	request := managedsql.ExecuteRequest{RequestID: "async-value", SQL: "INSERT INTO async_provider VALUES(42)"}
	ack, err := hosts[0].Execute(ctx, request)
	if err != nil || ack.Status != types.MutationCommitted || ack.Slot == 0 {
		t.Fatal("managed Async ACK", ack, err)
	}
	if err := hosts[2].Close(); err != nil {
		t.Fatal(err)
	}
	hosts[2] = nil
	if rows, err := hosts[1].Query(ctx, managedsql.QueryRequest{SQL: "SELECT v FROM async_provider", Consistency: "linearizable"}); err != nil || !reflect.DeepEqual(rows.Rows, [][]any{{int64(42)}}) {
		t.Fatal("ACK data after single voter stop", rows, err)
	}
	if err := hosts[0].Close(); err != nil {
		t.Fatal(err)
	}
	hosts[0] = nil
	hosts[0], err = managedsql.Open(contexts[0], configs[0])
	if err != nil {
		t.Fatal("same-WAL Async restart", err)
	}
	waitReady(hosts[0])
	retried, err := hosts[0].Execute(ctx, request)
	if err != nil || retried.MutationReceipt != ack.MutationReceipt {
		t.Fatal("original ACK changed across restart", retried, ack, err)
	}
	if _, err := hosts[0].Execute(ctx, managedsql.ExecuteRequest{RequestID: "async-resumed", SQL: "INSERT INTO async_provider VALUES(43)"}); err != nil {
		t.Fatal("Async resumed write", err)
	}
	if rows, err := hosts[1].Query(ctx, managedsql.QueryRequest{SQL: "SELECT v FROM async_provider ORDER BY v", Consistency: "linearizable"}); err != nil || !reflect.DeepEqual(rows.Rows, [][]any{{int64(42)}, {int64(43)}}) {
		t.Fatal("Async resumed data", rows, err)
	}
	t.Logf("provider=%s actual managed Async Host/SDK ACK, one-voter stop and same-WAL restart; not Kubernetes or total-WAL-loss qualification", provider)
}
