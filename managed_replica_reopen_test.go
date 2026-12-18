package rhiza

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/quic-go/quic-go"
)

func TestManagedReadReplicaColdReopenAheadOfArchive(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	quicTransport := &quic.Transport{Conn: conn}
	defer quicTransport.Close()
	const protocol = sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
	const cluster = "reader-reopen"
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
	cfg := ManagedReplicaConfig{
		ReplicaConfig: ReplicaConfig{ClusterID: cluster, ReplicaID: "reader", DataDir: t.TempDir(), AdminToken: "admin", SyncInterval: time.Hour,
			Members: []ReplicaMember{{ID: member.ID, PeerURL: member.PeerURL, PublicKey: member.PublicKey}}, ObjStoreProvider: "filesystem", ObjStoreDir: store, ObjStorePrefix: "source"},
		Profile: network.ManagedPeerProfile{ApplicationProtocol: protocol, BootstrapPlanDigest: digest},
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
	peer, err := network.StartPeerServerOnTransport(ctx, quicTransport, server, members, "voter", "admin")
	if err != nil {
		t.Fatal(err)
	}
	peerClosed := false
	defer func() {
		if !peerClosed {
			_ = peer.Close()
		}
	}()
	propose := func(n byte) {
		t.Helper()
		if _, _, err := core.Propose(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{n})); err != nil {
			t.Fatal(err)
		}
	}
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
	propose(1)
	if err := archive.SyncThrough(ctx, core, core.Tip()); err != nil {
		t.Fatal(err)
	}
	reader, err := OpenManagedReadReplica(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if status := reader.Status(); status.AppliedSlot != 1 || status.Source != "peer:v" {
		_ = reader.Close()
		t.Fatal(status)
	}
	propose(2)
	if err := reader.Sync(ctx); err != nil {
		_ = reader.Close()
		t.Fatal(err)
	}
	if status := reader.Status(); status.AppliedSlot != 2 || status.Source != "peer:v" {
		_ = reader.Close()
		t.Fatal(status)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if err := peer.Close(); err != nil {
		t.Fatal(err)
	}
	peerClosed = true

	// The same local WAL/materializer is certified through slot 2, while the
	// last matching verified archive ends at slot 1 and the peer is unavailable.
	reader, err = OpenManagedReadReplica(ctx, cfg)
	if err != nil {
		t.Fatalf("cold reopen with a matching archive behind local certified history: %v", err)
	}
	defer reader.Close()
	if status := reader.Status(); !reader.Ready() || status.AppliedSlot != 2 || !strings.Contains(status.LastError, "managed archive behind local certified history") {
		t.Fatalf("ahead-of-archive open status: ready=%t %+v", reader.Ready(), status)
	}
	before := reader.ObjectStoreStats()
	if _, err := reader.Query(ctx, QueryRequest{SQL: "SELECT 1", Consistency: "local"}); err != nil {
		t.Fatalf("local SQL read: %v", err)
	}
	if got, err := reader.KVGet(ctx, KVGetRequest{Key: "missing", Consistency: "local"}); err != nil || got.Found {
		t.Fatalf("local KV read: found=%t err=%v", got.Found, err)
	}
	if after := reader.ObjectStoreStats(); after != before {
		t.Fatalf("local reads touched archive: before=%+v after=%+v", before, after)
	}
	reader.fetch = func(context.Context, quepaxa.NodeID, quepaxa.Slot, int) (network.DecisionsResponse, error) {
		return network.DecisionsResponse{}, network.ErrPeerRetryable
	}
	if err := reader.Sync(ctx); !errors.Is(err, errManagedArchiveBehind) || !reader.Ready() {
		t.Fatalf("explicit sync while archive lags: ready=%t err=%v", reader.Ready(), err)
	}
	if err := archive.SyncThrough(ctx, core, core.Tip()); err != nil {
		t.Fatal(err)
	}
	if err := reader.Sync(ctx); err != nil {
		t.Fatalf("sync after archive caught up: %v", err)
	}
	if status := reader.Status(); !reader.Ready() || status.Source != "object-store" || status.LastError != "" {
		t.Fatalf("caught-up reader status: ready=%t %+v", reader.Ready(), status)
	}
}
