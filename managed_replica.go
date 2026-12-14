package rhiza

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path"
	"slices"
	"syscall"
	"time"

	"github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/quic-go/quic-go"
	thanos "github.com/thanos-io/objstore"
)

// ReplicaModeManaged identifies a permanent managed observer, never an admission learner.
const ReplicaModeManaged ReplicaMode = "managed-read-only"

// ManagedReplicaConfig pins the trusted voter plan. BootstrapMembers supplies
// the exact public plan members if they include URL or LogURL in addition to
// the replica's pinned peer endpoints. No voter private key is required.
type ManagedReplicaConfig struct {
	ReplicaConfig
	Profile               network.ManagedPeerProfile
	BootstrapMembers      []Member
	ObjStoreDurability    ObjectStoreDurability
	EnableReconfiguration bool
}

type managedReplica struct {
	source          thanos.Bucket
	prefix          string
	profile         network.ManagedPeerProfile
	cluster         quepaxa.Cluster
	policy          sqlpolicy.MaterializationPolicy
	window          uint64
	reconfiguration bool
}

func sameReplicaProfile(a, b *network.ManagedPeerProfile) bool {
	return a == b || a != nil && b != nil && *a == *b
}

func (r *ReadReplica) openManagedSource(ctx context.Context, cfg objstore.Config, prefix string) error {
	m := r.managed
	m.prefix = prefix
	var err error
	r.transport, err = network.NewLearnerTransportForManagedProfile(types.ClusterID(r.config.ClusterID), quepaxa.NodeID(r.config.ReplicaID), 1, r.config.Members, r.config.AdminToken, m.profile)
	if err != nil {
		return err
	}
	r.fetch = r.transport.FetchDecisions
	r.bucket, err = objstore.NewBucketWithoutProvisioning(ctx, cfg)
	if err != nil {
		return err
	}
	m.source, err = objstore.BindReadOnlyNamespace(r.bucket, prefix)
	if err != nil {
		return err
	}
	r.checkpoints, err = checkpoint.NewAppendOnlyManagerForPolicy(m.source, prefix, r.config.DataDir, m.policy, 1)
	return err
}

func (r *ReadReplica) validateReplicaValue(value []byte) error {
	if r.managed != nil {
		return types.ValidateManagedKVExecutionPolicy(value)
	}
	return types.ValidateExecutionPolicy(value)
}

// Unknown errors (including TLS/profile, authentication and source identity
// failures) must not be masked by a different peer or a valid older archive.
func managedSourceUnavailable(err error) bool {
	var closed *quic.ApplicationError
	if errors.As(err, &closed) {
		return closed.ErrorCode == 0
	}
	var networkErr net.Error
	return errors.Is(err, quepaxa.ErrCompacted) || errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, context.DeadlineExceeded) || errors.As(err, &networkErr) && networkErr.Timeout()
}

func (r *ReadReplica) syncManaged(ctx context.Context) error {
	if quepaxa.Slot(r.material.Tip()) >= r.core.CompactionFloor() {
		peerCtx := ctx
		if deadline, ok := ctx.Deadline(); ok {
			var cancel context.CancelFunc
			peerCtx, cancel = context.WithTimeout(ctx, time.Until(deadline)/2)
			defer cancel()
		}
		err := r.syncPeer(peerCtx)
		if err == nil || !managedSourceUnavailable(err) || ctx.Err() != nil {
			if err != nil && ctx.Err() == nil {
				r.latchLearnerCheckpointFailure(err)
			}
			return err
		}
	}
	m := r.managed
	view, err := recovery.OpenReadOnlyViewForApplicationProtocol(ctx, m.source, m.prefix, 1, m.cluster, m.policy, m.window, m.profile.ApplicationProtocol, m.reconfiguration)
	if err != nil {
		return fmt.Errorf("verify managed replica archive: %w", err)
	}
	if view.Tip() == 0 || view.Tip() < r.core.Tip() {
		return fmt.Errorf("managed archive missing or behind local certified history")
	}
	if view.Base() > quepaxa.Slot(r.material.Tip()) {
		if err := r.restoreManagedBase(ctx, view); err != nil {
			return err
		}
	}
	if view.Base() > r.core.Tip() || view.Base() < r.core.CompactionFloor() {
		return fmt.Errorf("managed archive base cannot join certified history")
	}
	values := view.Decisions()
	for _, v := range values {
		if err := r.validateReplicaValue(v.Value); err != nil {
			return err
		}
	}
	skip := r.core.Tip() - view.Base()
	if skip > quepaxa.Slot(len(values)) {
		return fmt.Errorf("managed archive missing certified suffix")
	}
	var prefix [32]byte
	if seal, _, ok := view.RecoveryBase(); ok {
		prefix = seal.PrefixHash
	}
	for _, v := range values[:skip] {
		prefix = quepaxa.AdvancePrefixHash(prefix, v.Slot, v.Hash)
	}
	if tip := r.core.Tip(); tip != 0 {
		if actual, ok := r.core.PrefixHash(tip); !ok || prefix != actual {
			return fmt.Errorf("managed archive conflicts with replica prefix")
		}
	}
	for page := range slices.Chunk(values[skip:], 128) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.core.AcceptCertifiedValues(page); err != nil {
			return err
		}
	}
	if actual, ok := r.core.PrefixHash(view.Tip()); !ok || actual != view.PrefixHash() {
		return fmt.Errorf("managed archive suffix mismatch")
	}
	if err := r.applyCertified(ctx); err != nil {
		return err
	}
	r.setSource("object-store", uint64(view.Tip()))
	return nil
}

func (r *ReadReplica) restoreManagedBase(ctx context.Context, view *recovery.ReadOnlyView) error {
	seal, decision, ok := view.RecoveryBase()
	if !ok || seal.Index != view.Base() || seal.GenerationAnchorHash != ([32]byte{}) {
		return fmt.Errorf("managed reader requires an unanchored certified checkpoint")
	}
	dir, err := os.MkdirTemp(r.config.DataDir, ".managed-restore-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	files, err := view.DownloadCheckpointFiles(ctx, dir)
	if err != nil {
		return err
	}
	if r.core.Tip() < seal.Index {
		if err := r.core.RestoreCheckpointBase(ctx, seal, decision); err != nil {
			return err
		}
	} else if err := r.core.ValidateCheckpointBase(ctx, seal, decision); err != nil {
		return err
	}
	var restore []materializer.CheckpointFile
	for _, file := range files {
		restore = append(restore, materializer.CheckpointFile{Role: materializer.CheckpointRole(file.Role), Path: file.Path})
	}
	if err := r.material.RestoreCheckpoint(ctx, restore); err != nil {
		return err
	}
	r.setCheckpointEvidence(seal, thanos.ObjectVersion{}, false, "", false)
	return nil
}

// OpenManagedReadReplica opens a permanent nonvoting observer. Reads are local
// and potentially stale. Sync and the background loop advance its certified cut.
func OpenManagedReadReplica(ctx context.Context, cfg ManagedReplicaConfig) (*ReadReplica, error) {
	m, err := cfg.binding()
	if err != nil {
		return nil, err
	}
	cfg.Members = slices.Clone(cfg.Members)
	return openReplica(ctx, cfg.ReplicaConfig, ReplicaModeManaged, replicaHistoryVerification{
		enabled: cfg.EnableReconfiguration, bootstrapMembers: m.cluster.Members, managed: m,
	})
}

func (cfg ManagedReplicaConfig) binding() (*managedReplica, error) {
	p := cfg.Profile
	policy, window, err := types.ManagedApplicationPolicy(p.ApplicationProtocol)
	if err != nil || policy != sqlpolicy.ManagedRequestMaterializationPolicy || p.Generation != 0 {
		return nil, fmt.Errorf("managed reader requires generation zero and the append-only SQL/KV protocol")
	}
	if cfg.ClusterID == "" || path.Base(cfg.ClusterID) != cfg.ClusterID || cfg.ClusterID == "." || cfg.ClusterID == ".." ||
		cfg.ObjStorePrefix == "" || path.Clean(cfg.ObjStorePrefix) != cfg.ObjStorePrefix || cfg.AdminToken == "" || len(cfg.LocalGraphNodePropertyIndexes) != 0 {
		return nil, fmt.Errorf("managed SQL reader requires cluster ID and admin token and cannot configure Graph indexes")
	}
	if cfg.ObjStoreDurability != "" && cfg.ObjStoreDurability != ObjectStoreDurabilityAsync && cfg.ObjStoreDurability != ObjectStoreDurabilityBeforeAck {
		return nil, fmt.Errorf("invalid managed reader durability")
	}
	members := slices.Clone(cfg.BootstrapMembers)
	if len(members) == 0 {
		for _, peer := range cfg.Members {
			members = append(members, Member{ID: peer.ID, PublicKey: peer.PublicKey, PeerURL: peer.PeerURL})
		}
	}
	binding, err := types.ManagedStorageBinding(types.ExecutionConfig{
		ClusterID: types.ClusterID(cfg.ClusterID), ObjStoreProvider: cfg.ObjStoreProvider,
		ObjStoreEndpoint: cfg.ObjStoreEndpoint, ObjStoreRegion: cfg.ObjStoreRegion, ObjStoreBucket: cfg.ObjStoreBucket,
		ObjStoreDir: cfg.ObjStoreDir, ObjStorePrefix: cfg.ObjStorePrefix, ObjStoreInsecure: cfg.ObjStoreInsecure,
		ObjStoreAzureConnectionString: cfg.ObjStoreAzureConnectionString, ObjStoreAzureStorageAccount: cfg.ObjStoreAzureStorageAccount,
	})
	if err != nil {
		return nil, err
	}
	digest, err := types.ManagedBootstrapPlanDigestForProtocol(cfg.ClusterID, members, binding, p.ApplicationProtocol, cfg.ObjStoreDurability, cfg.EnableReconfiguration, p.ApplicationProtocol)
	if err != nil || digest != p.BootstrapPlanDigest {
		return nil, fmt.Errorf("managed reader bootstrap plan mismatch")
	}
	return &managedReplica{profile: p, cluster: quepaxa.Cluster{ConfigID: 1, Members: members}, policy: policy, window: window, reconfiguration: cfg.EnableReconfiguration}, nil
}
