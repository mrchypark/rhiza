package rhiza

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/quic-go/quic-go"
	thanos "github.com/thanos-io/objstore"
)

type managedReaderTimeout struct{ thanos.Bucket }

func readerArchiveFallback(context.Context, quepaxa.NodeID, quepaxa.Slot, int) (network.DecisionsResponse, error) {
	return network.DecisionsResponse{}, quepaxa.ErrCompacted
}

func (managedReaderTimeout) Attributes(context.Context, string) (thanos.ObjectAttributes, error) {
	return thanos.ObjectAttributes{}, context.DeadlineExceeded
}

func TestManagedReplicaBoundObserver(t *testing.T) {
	ctx := t.Context()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	transport := &quic.Transport{Conn: conn}
	defer transport.Close()
	const protocol = sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
	const cluster = "reader-test"
	member := Member{ID: "v", PeerURL: "quic://" + conn.LocalAddr().String(), PublicKey: PublicKey(network.PeerPublicKey(cluster, "v", "voter"))}
	members := []Member{member}
	store := t.TempDir()
	binding, err := types.ManagedStorageBinding(types.ExecutionConfig{ClusterID: cluster, ObjStoreDir: store, ObjStoreProvider: "filesystem", ObjStorePrefix: "source"})
	if err != nil {
		t.Fatal(err)
	}
	digest, err := types.ManagedBootstrapPlanDigestForProtocol(cluster, members, binding, protocol, ObjectStoreDurabilityBeforeAck, false, protocol)
	if err != nil {
		t.Fatal(err)
	}
	cfg := ManagedReplicaConfig{ReplicaConfig: ReplicaConfig{ClusterID: cluster, ReplicaID: "reader", DataDir: t.TempDir(), AdminToken: "admin", SyncInterval: time.Hour,
		Members: []ReplicaMember{{ID: member.ID, PeerURL: member.PeerURL, PublicKey: member.PublicKey}}, ObjStoreProvider: "filesystem", ObjStoreDir: store, ObjStorePrefix: "source"},
		Profile: network.ManagedPeerProfile{ApplicationProtocol: protocol, BootstrapPlanDigest: digest}}
	for _, change := range []func(*ManagedReplicaConfig){
		func(c *ManagedReplicaConfig) { c.Profile.Generation++ },
		func(c *ManagedReplicaConfig) {
			c.Profile.ApplicationProtocol = sqlpolicy.ManagedRequestApplicationProtocol
		},
		func(c *ManagedReplicaConfig) { c.ObjStorePrefix = "other" },
		func(c *ManagedReplicaConfig) { c.Profile.BootstrapPlanDigest = "" },
		func(c *ManagedReplicaConfig) { c.EnableReconfiguration = true },
	} {
		other := cfg
		change(&other)
		if _, err := other.binding(); err == nil {
			t.Fatal("unbound managed reader configuration accepted")
		}
	}
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	core, err := quepaxa.New(quepaxa.Config{NodeID: member.ID, WAL: wal, Cluster: quepaxa.Cluster{ConfigID: 1, Members: members}})
	if err != nil {
		t.Fatal(err)
	}
	server, err := network.NewServerForManagedProfile(core, nil, cluster, true, nil, cfg.Profile)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	peer, err := network.StartPeerServerOnTransport(ctx, transport, server, members, "voter", "admin")
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	propose := func(n byte) {
		t.Helper()
		if _, _, err := core.Propose(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{n})); err != nil {
			t.Fatal(err)
		}
	}
	propose(1)
	reader, err := OpenManagedReadReplica(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if reader.core.IsVoter() || reader.Status().AppliedSlot != 1 || reader.Status().Source != "peer:v" {
		t.Fatal(reader.Status())
	}
	before := reader.ObjectStoreStats()
	if _, err := reader.Query(ctx, QueryRequest{SQL: "SELECT 1", Consistency: "local"}); err != nil {
		t.Fatal(err)
	}
	if reader.ObjectStoreStats() != before {
		t.Fatal("local SQL read touched archive")
	}
	laggingCfg := cfg
	laggingCfg.DataDir = t.TempDir()
	lagging, err := OpenManagedReadReplica(ctx, laggingCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer lagging.Close()
	propose(2)
	bucket, err := objstore.NewBucket(objstore.Config{Provider: objstore.ProviderFilesystem, FilesystemDir: store})
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	archive, err := recovery.NewAppendOnlyManager(bucket, "source/"+cluster, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if err := archive.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if err := archive.SyncThrough(ctx, core, core.Tip()); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*ManagedReplicaConfig){
		"id":      func(c *ManagedReplicaConfig) { c.Members[0].ID = "other" },
		"address": func(c *ManagedReplicaConfig) { c.Members[0].PeerURL = "quic://127.0.0.1:1" },
		"key":     func(c *ManagedReplicaConfig) { c.Members[0].PublicKey[0] ^= 1 },
		"admin":   func(c *ManagedReplicaConfig) { c.AdminToken = "invalid" },
	} {
		t.Run(name, func(t *testing.T) {
			other := cfg
			other.DataDir = t.TempDir()
			other.BootstrapMembers = members
			other.Members = append([]ReplicaMember(nil), cfg.Members...)
			change(&other)
			if invalid, err := OpenManagedReadReplica(ctx, other); err == nil {
				invalid.Close()
				t.Fatal("peer mismatch concealed by valid archive")
			}
		})
	}
	reader.fetch = readerArchiveFallback
	if err := reader.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if reader.Status().AppliedSlot != 2 || reader.Status().Source != "object-store" {
		t.Fatal(reader.Status())
	}
	t.Run("transient-peer-errors-use-next-peer-or-verified-archive", func(t *testing.T) {
		savedFetch := reader.fetch
		defer func() { reader.fetch = savedFetch }()
		for _, tc := range []struct {
			name string
			err  error
		}{
			{name: "peer-retryable", err: network.ErrPeerRetryable},
			{name: "quorum-unavailable", err: quepaxa.ErrQuorumUnavailable},
			{name: "remote-connection-capacity", err: &quic.ApplicationError{ErrorCode: 1, Remote: true}},
			{name: "remote-stream-capacity", err: &quic.StreamError{ErrorCode: 1, Remote: true}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				reader.fetch = func(context.Context, quepaxa.NodeID, quepaxa.Slot, int) (network.DecisionsResponse, error) {
					return network.DecisionsResponse{}, tc.err
				}
				reader.syncedHead = nil
				reader.managed.archiveTip = 0
				before := reader.ObjectStoreStats()
				if err := reader.Sync(ctx); err != nil {
					t.Fatalf("transient peer error did not fall back: %v", err)
				}
				if !reader.Ready() || reader.Status().Source != "object-store" || reader.Status().LastError != "" {
					t.Fatalf("fallback status: ready=%t %+v", reader.Ready(), reader.Status())
				}
				if after := reader.ObjectStoreStats(); after.Heads <= before.Heads {
					t.Fatalf("verified archive was not consulted: heads before=%d after=%d", before.Heads, after.Heads)
				}
			})
		}

		originalMembers := reader.config.Members
		defer func() { reader.config.Members = originalMembers }()
		reader.config.Members = append(append([]ReplicaMember(nil), originalMembers...), ReplicaMember{ID: "second"})
		calls := 0
		reader.fetch = func(_ context.Context, source quepaxa.NodeID, _ quepaxa.Slot, _ int) (network.DecisionsResponse, error) {
			calls++
			if source == member.ID {
				return network.DecisionsResponse{}, network.ErrPeerRetryable
			}
			return network.DecisionsResponse{Tip: 2}, nil
		}
		if err := reader.Sync(ctx); err != nil || calls != 2 || !reader.Ready() || reader.Status().Source != "peer:second" {
			t.Fatalf("second peer was not selected: calls=%d ready=%t status=%+v err=%v", calls, reader.Ready(), reader.Status(), err)
		}
	})
	t.Run("empty-page-never-hidden", func(t *testing.T) {
		reader.config.Members = append(reader.config.Members, ReplicaMember{ID: "second"})
		calls := 0
		reader.fetch = func(context.Context, quepaxa.NodeID, quepaxa.Slot, int) (network.DecisionsResponse, error) {
			calls++
			if calls == 1 {
				return network.DecisionsResponse{Tip: 3}, nil
			}
			return network.DecisionsResponse{Tip: 2}, nil
		}
		if err := reader.Sync(ctx); err == nil || calls != 1 || reader.Ready() {
			t.Fatalf("missing slot hidden: calls=%d error=%v", calls, err)
		}
	})
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenManagedReadReplica(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.Status().AppliedSlot != 2 || reopened.core.IsVoter() {
		t.Fatal(reopened.Status())
	}
	// Publish a certified checkpoint from the same materialized cut using
	// the producer bucket. Reader credentials never participate in publishing.
	cp, err := checkpoint.NewAppendOnlyManagerForPolicy(bucket, "source/"+cluster, t.TempDir(), sqlpolicy.ManagedRequestMaterializationPolicy, 1)
	if err != nil {
		t.Fatal(err)
	}
	core.SetCheckpointValidator(func(ctx context.Context, seal quepaxa.CheckpointSeal) error {
		return cp.Verify(ctx, uint64(seal.Index), seal.RootHash, seal.StateHash)
	})
	files, cut, release, err := reopened.material.CheckpointFilesAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var sources []checkpoint.Source
	for _, f := range files {
		sources = append(sources, checkpoint.Source{Role: string(f.Role), Path: f.Path})
	}
	root, err := cp.CreateManagedAppendOnlyCandidate(ctx, sources, cut)
	release()
	if err != nil {
		t.Fatal(err)
	}
	hash, ok := core.PrefixHash(quepaxa.Slot(cut))
	if !ok {
		t.Fatal("missing checkpoint prefix")
	}
	next, following, err := core.CheckpointLeaderOrders(quepaxa.Slot(cut))
	if err != nil {
		t.Fatal(err)
	}
	seal := quepaxa.CheckpointSeal{ConfigID: 1, Index: quepaxa.Slot(cut), RootHash: root.RootHash, StateHash: root.Hash, PrefixHash: hash, NextLeaderOrder: next, FollowingLeaderOrder: following}
	if err := core.PrepareCheckpoint(ctx, seal); err != nil {
		t.Fatal(err)
	}
	value, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}
	slot, _, err := core.Propose(ctx, value)
	if err != nil {
		t.Fatal(err)
	}
	decision, ok := core.CertifiedValue(slot)
	if !ok {
		t.Fatal("missing certified checkpoint")
	}
	if err := archive.SyncThrough(ctx, core, slot); err != nil {
		t.Fatal(err)
	}
	if err := cp.PromoteManagedAppendOnlyLocator(ctx, checkpoint.ManagedAppendOnlyLocator{Policy: int(sqlpolicy.ManagedRequestMaterializationPolicy), Index: cut, RootHash: root.RootHash, SealDecisionSlot: uint64(slot), SealDecisionHash: decision.Hash}); err != nil {
		t.Fatal(err)
	}
	if err := peer.Close(); err != nil {
		t.Fatal(err)
	}
	t.Run("checkpoint-extends-local-history", func(t *testing.T) {
		conflict := seal
		conflict.PrefixHash[0] ^= 1
		if err := lagging.verifyManagedCheckpointJoin(ctx, conflict); err == nil || lagging.core.Tip() != 1 {
			t.Fatal("accepted conflicting checkpoint or changed local history")
		}
		lagging.fetch = readerArchiveFallback
		if err := lagging.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if status := lagging.Status(); status.CheckpointBaseSlot != cut || status.AppliedSlot != uint64(slot) {
			t.Fatal(status)
		}
	})
	cfg.DataDir = t.TempDir()
	deadline, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	cold, err := OpenManagedReadReplica(deadline, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cold.Close()
	if status := cold.Status(); status.CheckpointBaseSlot != cut || status.AppliedSlot != uint64(slot) || status.RecoveryPinsCreated != 0 || status.Source != "object-store" {
		t.Fatal(status)
	}
	cold.fetch = readerArchiveFallback
	t.Run("unchanged-head-after-timeout", func(t *testing.T) {
		source := cold.managed.source
		cold.managed.source = managedReaderTimeout{source}
		err := cold.Sync(ctx)
		cold.managed.source = source
		if !errors.Is(err, context.DeadlineExceeded) || !cold.Ready() {
			t.Fatalf("transient timeout latched: %v", err)
		}
		before := cold.ObjectStoreStats()
		if err := cold.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		after := cold.ObjectStoreStats()
		if after.Heads != before.Heads+1 || after.Gets != before.Gets || after.BytesDownloaded != before.BytesDownloaded || cold.Status().LastError != "" {
			t.Fatal("unchanged checkpoint downloaded again", before, after)
		}
	})
	t.Run("conflicting-certified-archive", func(t *testing.T) {
		otherWAL, err := qlog.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		defer otherWAL.Close()
		other, err := quepaxa.New(quepaxa.Config{NodeID: member.ID, WAL: otherWAL, Cluster: quepaxa.Cluster{ConfigID: 1, Members: members}})
		if err != nil {
			t.Fatal(err)
		}
		for range slot {
			if _, _, err := other.Propose(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{42})); err != nil {
				t.Fatal(err)
			}
		}
		conflict, err := objstore.NewBucket(objstore.Config{Provider: objstore.ProviderFilesystem, FilesystemDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		defer conflict.Close()
		fork, err := recovery.NewAppendOnlyManager(conflict, "source/"+cluster, 1)
		if err != nil {
			t.Fatal(err)
		}
		defer fork.Close()
		if err := fork.Load(ctx); err != nil {
			t.Fatal(err)
		}
		if err := fork.SyncThrough(ctx, other, slot); err != nil {
			t.Fatal(err)
		}
		cold.managed.source = conflict
		if err := cold.Sync(ctx); err == nil || cold.Ready() {
			t.Fatalf("conflict did not stop reads: %v", err)
		}
		if _, err := cold.Query(ctx, QueryRequest{SQL: "SELECT 1"}); !errors.Is(err, ErrNotReady) {
			t.Fatalf("read after archive conflict: %v", err)
		}
	})
	failure := errors.New("peer profile mismatch")
	reopened.fetch = func(context.Context, quepaxa.NodeID, quepaxa.Slot, int) (network.DecisionsResponse, error) {
		return network.DecisionsResponse{}, failure
	}
	if err := reopened.Sync(ctx); !errors.Is(err, failure) || reopened.Ready() {
		t.Fatalf("masked peer mismatch: %v", err)
	}
	if _, err := reopened.Query(ctx, QueryRequest{SQL: "SELECT 1"}); !errors.Is(err, ErrNotReady) {
		t.Fatalf("served local read after mismatched peer: %v", err)
	}
}

func TestManagedReplicaBindingCodecAndPinnedResolver(t *testing.T) {
	const protocol = sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
	key := [32]byte{1, 2, 3}
	members := []Member{{ID: "n1", PeerURL: "127.0.0.1:9001", PublicKey: key}}
	store := t.TempDir()
	binding, err := types.ManagedStorageBinding(types.ExecutionConfig{
		ClusterID: "c1", ObjStoreProvider: "filesystem", ObjStoreDir: store, ObjStorePrefix: "source",
		ObjStoreArchiveCompression: true, ObjStoreArchiveInline: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	digest, err := types.ManagedBootstrapPlanDigestForProtocol("c1", members, binding, protocol, ObjectStoreDurabilityBeforeAck, true, protocol)
	if err != nil {
		t.Fatal(err)
	}
	cfg := ManagedReplicaConfig{
		ReplicaConfig: ReplicaConfig{
			ClusterID: "c1", ReplicaID: "r1",
			ObjStoreProvider: "filesystem", ObjStoreDir: store, ObjStorePrefix: "source",
			AdminToken: "tok", Members: []ReplicaMember{{ID: "n1", PeerURL: "127.0.0.1:9001", PublicKey: key}},
		},
		Profile:                    network.ManagedPeerProfile{ApplicationProtocol: protocol, BootstrapPlanDigest: digest},
		BootstrapMembers:           members,
		ObjStoreDurability:         ObjectStoreDurabilityBeforeAck,
		ObjStoreArchiveCompression: true,
		ObjStoreArchiveInline:      true,
		EnableReconfiguration:      true,
	}
	if _, err := cfg.binding(); err != nil {
		t.Fatalf("binding with archive compression/inline failed: %v", err)
	}

	resolver := newManagedPinnedClusterResolver(nil, cfg.Members)
	filtered := resolver.filter(quepaxa.Cluster{
		ConfigID: 4,
		Members: []quepaxa.Member{
			{ID: "n1", PeerURL: "10.0.0.99:9001", PublicKey: quepaxa.PublicKey(key)},
			{ID: "n2", PeerURL: "10.0.0.2:9001", PublicKey: quepaxa.PublicKey{9}},
		},
	})
	if filtered.ConfigID != 4 || len(filtered.Members) != 1 || filtered.Members[0].ID != "n1" || filtered.Members[0].PeerURL != "127.0.0.1:9001" {
		t.Fatalf("unexpected filtered cluster: %+v", filtered)
	}
}
