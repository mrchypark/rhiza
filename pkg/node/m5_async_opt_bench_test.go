package node

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"path"
	"path/filepath"
	"testing"
	"time"

	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	thanosobjstore "github.com/thanos-io/objstore"
)

func setupBenchGuardedAsyncNode(b *testing.B, leaseTTL time.Duration) (*Node, *m5HeadCountingBucket, *m5CountingTransport) {
	b.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const clusterName = "bench-guarded-async"
	transport := &m5CountingTransport{graphReviewTransport: graphReviewTransport{}}
	clusterID := types.ClusterID(clusterName)
	cluster := quepaxa.Cluster{ConfigID: 1}
	wals := make(map[quepaxa.NodeID]*qlog.WAL, 3)
	for i, id := range []quepaxa.NodeID{"n1", "n2", "n3"} {
		identity := bytes.Repeat([]byte{byte('b' + i)}, 32)
		wal, err := qlog.Open(filepath.Join(b.TempDir(), "wal-"+string(id)))
		if err != nil {
			b.Fatal(err)
		}
		if err := wal.BindIdentity(identity); err != nil {
			_ = wal.Close()
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = wal.Close() })
		wals[id] = wal
		member := peerMember(string(clusterID), id, string(id)+"-token")
		member.PeerURL = "quic://" + string(id) + ":9090"
		member.WALIdentity = hex.EncodeToString(identity)
		cluster.Members = append(cluster.Members, member)
	}
	probe := &m5HeadCountingBucket{Bucket: thanosobjstore.NewInMemBucket(), clusterPrefix: clusterName}
	b.Cleanup(func() { _ = probe.Close() })
	fsBucket, err := objectstore.NewBucket(objectstore.Config{Provider: objectstore.ProviderFilesystem, FilesystemDir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = fsBucket.Close() })

	var node1 *Node
	for _, member := range cluster.Members {
		config := &types.ExecutionConfig{
			NodeID:                  member.ID,
			ClusterID:               clusterID,
			Members:                 cluster.Members,
			DataDir:                 b.TempDir(),
			ObjStorePrefix:          clusterName,
			ObjStoreProvider:        "filesystem",
			ObjStoreDir:             b.TempDir(),
			ObjStoreDurability:      types.ObjectStoreDurabilityAsync,
			GenerationGuardLeaseTTL: leaseTTL,
			AdmissionLeaseTTL:       leaseTTL,
		}
		n := New(config)
		n.managedStartup = &ManagedStartupConfig{
			expectedPolicy:              sqlpolicy.ManagedRequestMaterializationPolicy,
			ExperimentalGenerationGuard: true,
			BootstrapMember:             true,
			Identity: ManagedStartupIdentity{
				ApplicationProtocol: sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol,
				EvidenceFormat:      sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol,
				Fresh:               true,
				Member:              recovery.PreparedStartupIdentity{ClusterUID: string(clusterID), NodeID: string(member.ID)},
			},
		}
		source, memberDigest, err := n.preparedBindingDigestsForProtocol(sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol)
		if err != nil {
			b.Fatal(err)
		}
		planDigest, err := n.ManagedBootstrapPlanDigestForProtocol(source, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol)
		if err != nil {
			b.Fatal(err)
		}
		n.managedStartup.Identity.PhysicalBinding = source
		n.managedStartup.Identity.BootstrapPlanDigest = planDigest
		n.managedStartup.Identity.Member.SourceBinding = source
		n.managedStartup.Identity.Member.ConfigDigest = memberDigest
		manager, err := checkpoint.NewAppendOnlyManagerForPolicy(probe, string(clusterID), b.TempDir(), sqlpolicy.ManagedRequestMaterializationPolicy, 1)
		if err != nil {
			b.Fatal(err)
		}
		archive, err := recovery.NewAppendOnlyManagerWithValueValidator(probe, string(clusterID), 1, types.ValidateManagedKVExecutionPolicy)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(archive.Close)
		n.checkpoints, n.archive = manager, archive
		walIdentity, err := hex.DecodeString(member.WALIdentity)
		if err != nil {
			b.Fatal(err)
		}
		var identity [32]byte
		copy(identity[:], walIdentity)
		core, err := quepaxa.New(quepaxa.Config{
			NodeID:        member.ID,
			Cluster:       cluster,
			WAL:           wals[member.ID],
			Transport:     transport,
			ValidateValue: types.ValidateManagedKVExecutionPolicy,
			ManagedAppendOnly: &quepaxa.ManagedAppendOnlyConfig{
				Binding: quepaxa.ManagedAppendOnlyBinding{
					ApplicationProtocol: sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol,
					BootstrapPlanDigest: planDigest,
					MemberConfigDigest:  memberDigest,
					Generation:          0,
					WALIdentity:         identity,
				},
				Verify: n.verifyManagedAppendOnlyCandidate,
			},
		})
		if err != nil {
			b.Fatal(err)
		}
		core.SetCheckpointValidator(func(ctx context.Context, seal quepaxa.CheckpointSeal) error {
			return manager.Verify(ctx, uint64(seal.Index), seal.RootHash, seal.StateHash)
		})
		n.core, n.wal = core, wals[member.ID]
		transport.graphReviewTransport[member.ID] = core
		if member.ID == "n1" {
			node1 = n
		}
	}
	node1.bucket = fsBucket
	mat, err := node1.openMaterializer(filepath.Join(b.TempDir(), "sqlite.db"), 1)
	if err != nil {
		b.Fatal(err)
	}
	node1.material = mat
	b.Cleanup(func() { _ = mat.Close() })
	node1.opened.Store(true)
	node1.managedPeerVerified.Store(true)
	node1.managedInitiallyAdmitted.Store(true)
	node1.managedGraphInitialRootDone = make(chan struct{})
	if err := node1.installInternalApplicationBinding(ctx); err != nil {
		b.Fatal(err)
	}
	profile := network.ManagedPeerProfile{
		ApplicationProtocol: sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol,
		BootstrapPlanDigest: node1.managedStartup.Identity.BootstrapPlanDigest,
		Generation:          0,
	}
	server, err := network.NewServerForManagedProfile(node1.core, mat, clusterID, true, nil, profile)
	if err != nil {
		b.Fatal(err)
	}
	node1.server = server
	b.Cleanup(server.Close)
	node1.installManagedGenerationGuard(server)

	want, prefix, err := node1.managedSQLScope(node1.managedStartup.Identity)
	if err != nil {
		b.Fatal(err)
	}
	if err := matchVoterRegistration(ctx, fsBucket, path.Join(prefix, "voters/managed-sql-initialization.json"), want, nil); err != nil {
		b.Fatal(err)
	}
	if err := node1.publishManagedAppendOnlyCheckpoint(ctx); err != nil {
		b.Fatal(err)
	}
	if _, err := node1.ExecuteManagedSQL(ctx, network.ExecuteRequest{
		RequestID: "bench-schema",
		SQL:       "CREATE TABLE bench_items (id INTEGER PRIMARY KEY, v TEXT)",
	}); err != nil {
		b.Fatal(err)
	}
	return node1, probe, transport
}

func BenchmarkGuardedAsyncWrite(b *testing.B) {
	for _, tc := range []struct {
		name string
		ttl  time.Duration
	}{
		{name: "leases-disabled", ttl: -1},
		{name: "leases-enabled-250ms", ttl: 250 * time.Millisecond},
	} {
		b.Run(tc.name, func(b *testing.B) {
			n, probe, transport := setupBenchGuardedAsyncNode(b, tc.ttl)
			ctx := b.Context()
			probe.heads.Store(0)
			transport.readTips.Store(0)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				id := fmt.Sprintf("b-%d", i)
				if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{
					RequestID: id,
					SQL:       fmt.Sprintf("INSERT INTO bench_items VALUES (%d, '%s')", i, id),
				}); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(probe.heads.Load())/float64(b.N), "head-attrs/op")
			b.ReportMetric(float64(transport.readTips.Load())/float64(b.N), "read-tip/op")
		})
	}
}
