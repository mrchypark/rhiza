package rhiza

import (
	"context"
	"errors"
	"fmt"
	"io"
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
	Profile                    network.ManagedPeerProfile
	GenerationAnchorHash       [32]byte
	BootstrapMembers           []Member
	ObjStoreDurability         ObjectStoreDurability
	ObjStoreArchiveCompression bool
	ObjStoreArchiveInline      bool
	EnableReconfiguration      bool
}

type managedReplica struct {
	archiveTip           quepaxa.Slot
	source               thanos.Bucket
	prefix               string
	profile              network.ManagedPeerProfile
	generationAnchorHash [32]byte
	cluster              quepaxa.Cluster
	policy               sqlpolicy.MaterializationPolicy
	window               uint64
	reconfiguration      bool
}

type managedPinnedClusterResolver struct {
	core   *quepaxa.Core
	pinned map[quepaxa.NodeID]network.PeerIdentity
}

func newManagedPinnedClusterResolver(core *quepaxa.Core, peers []network.PeerIdentity) *managedPinnedClusterResolver {
	pinned := make(map[quepaxa.NodeID]network.PeerIdentity, len(peers))
	for _, peer := range peers {
		pinned[peer.ID] = peer
	}
	return &managedPinnedClusterResolver{core: core, pinned: pinned}
}

func (r *managedPinnedClusterResolver) ConfigID() uint { return r.core.ConfigID() }

func (r *managedPinnedClusterResolver) ConfigIDForSlot(slot quepaxa.Slot) uint {
	return r.core.ConfigIDForSlot(slot)
}

func (r *managedPinnedClusterResolver) CurrentCluster() quepaxa.Cluster {
	return r.filter(r.core.CurrentCluster())
}

func (r *managedPinnedClusterResolver) ClusterForSlot(slot quepaxa.Slot) quepaxa.Cluster {
	return r.filter(r.core.ClusterForSlot(slot))
}

func (r *managedPinnedClusterResolver) filter(cluster quepaxa.Cluster) quepaxa.Cluster {
	members := make([]quepaxa.Member, 0, len(cluster.Members))
	for _, member := range cluster.Members {
		peer, ok := r.pinned[member.ID]
		if !ok {
			continue
		}
		if member.PublicKey != (quepaxa.PublicKey{}) && member.PublicKey != quepaxa.PublicKey(peer.PublicKey) {
			continue
		}
		members = append(members, quepaxa.Member{
			ID:        peer.ID,
			PeerURL:   peer.PeerURL,
			PublicKey: quepaxa.PublicKey(peer.PublicKey),
		})
	}
	return quepaxa.Cluster{ConfigID: cluster.ConfigID, Members: members}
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
	return errors.Is(err, quepaxa.ErrCompacted) ||
		errors.Is(err, quepaxa.ErrQuorumUnavailable) ||
		errors.Is(err, network.ErrPeerRetryable) ||
		managedTransportInterrupted(err)
}

func managedTransportInterrupted(err error) bool {
	var closed *quic.ApplicationError
	if errors.As(err, &closed) && (closed.ErrorCode == 0 || closed.Remote && closed.ErrorCode == 1) {
		return true
	}
	var stream *quic.StreamError
	if errors.As(err, &stream) && stream.Remote && stream.ErrorCode == 1 {
		return true
	}
	var networkErr net.Error
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.ENETUNREACH) || errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, context.DeadlineExceeded) || errors.As(err, &networkErr) && networkErr.Timeout()
}

var errManagedArchiveFatal = errors.New("managed archive fatal error")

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
	err := r.syncManagedArchive(ctx)
	if err != nil && errors.Is(err, errManagedArchiveFatal) {
		r.latchLearnerCheckpointFailure(err)
	}
	return err
}

// Async publication can legitimately trail an already verified peer cut.
var errManagedArchiveBehind = errors.New("managed archive behind local certified history")

func (r *ReadReplica) syncManagedArchive(ctx context.Context) error {
	m := r.managed
	key := path.Join(m.prefix, "archive/head.bin")
	before, err := m.source.Attributes(ctx, key)
	if err != nil {
		return fmt.Errorf("inspect managed archive head: %w", err)
	}
	// Only reuse a fully applied, previously verified cut. Never infer an
	// unchanged archive from a missing version, or after peer advancement.
	if r.syncedHead != nil && before.Version != nil && *before.Version == *r.syncedHead &&
		r.core.Tip() == m.archiveTip && r.material.Tip() == uint64(m.archiveTip) {
		r.setSource("object-store", uint64(m.archiveTip))
		return nil
	}
	r.syncedHead = nil
	view, err := recovery.OpenReadOnlyViewForApplicationProtocol(ctx, m.source, m.prefix, 1, m.cluster, m.policy, m.window, m.profile.ApplicationProtocol, m.reconfiguration)
	if err != nil {
		return fmt.Errorf("verify managed replica archive: %w", err)
	}
	if view.Tip() == 0 && m.archiveTip == 0 && r.core.Tip() == 0 {
		return fmt.Errorf("managed archive not yet published")
	}
	if view.Tip() == 0 || view.Tip() < m.archiveTip {
		return fmt.Errorf("%w: managed archive missing or regressed", errManagedArchiveFatal)
	}
	if view.Tip() < r.core.Tip() {
		if hash, ok := r.core.PrefixHash(view.Tip()); !ok || hash != view.PrefixHash() {
			return fmt.Errorf("%w: managed archive conflicts with replica prefix", errManagedArchiveFatal)
		}
		return errManagedArchiveBehind
	}
	if err := validateManagedArchiveAndAnchor(r.managed, view); err != nil {
		return err
	}
	if view.Base() > quepaxa.Slot(r.material.Tip()) {
		if err := r.restoreManagedBase(ctx, view); err != nil {
			return err
		}
	}
	if view.Base() > r.core.Tip() || view.Base() < r.core.CompactionFloor() {
		return fmt.Errorf("%w: managed archive base cannot join certified history", errManagedArchiveFatal)
	}
	values := view.Decisions()
	for _, v := range values {
		if err := r.validateReplicaValue(v.Value); err != nil {
			return fmt.Errorf("%w: %w", errManagedArchiveFatal, err)
		}
	}
	skip := r.core.Tip() - view.Base()
	if skip > quepaxa.Slot(len(values)) {
		return fmt.Errorf("%w: managed archive missing certified suffix", errManagedArchiveFatal)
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
			return fmt.Errorf("%w: managed archive conflicts with replica prefix", errManagedArchiveFatal)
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
		return fmt.Errorf("%w: managed archive suffix mismatch", errManagedArchiveFatal)
	}
	if err := r.applyCertified(ctx); err != nil {
		return err
	}
	m.archiveTip = view.Tip()
	if before.Version != nil {
		after, err := m.source.Attributes(ctx, key)
		if err != nil {
			return fmt.Errorf("recheck managed archive head: %w", err)
		}
		if after.Version != nil && *before.Version == *after.Version {
			version := *after.Version
			r.syncedHead = &version
		}
	}
	r.setSource("object-store", uint64(view.Tip()))
	return nil
}

// A valid newer checkpoint is not by itself proof that it extends the local
// history. Hash the immutable intervening decisions before replacing the WAL.
func (r *ReadReplica) verifyManagedCheckpointJoin(ctx context.Context, seal quepaxa.CheckpointSeal) error {
	tip := r.core.Tip()
	if tip == 0 || tip >= seal.Index {
		return nil // Fresh, or ValidateCheckpointBase checks the shared slot.
	}
	hash, ok := r.core.PrefixHash(tip)
	if !ok {
		return fmt.Errorf("managed reader has no certified prefix at %d", tip)
	}
	m := r.managed
	archive, err := recovery.NewAppendOnlyManagerWithValueValidator(m.source, m.prefix, 1, types.ValidateManagedKVExecutionPolicy)
	if err != nil {
		return err
	}
	defer archive.Close()
	if err := archive.Load(ctx); err != nil {
		return err
	}
	for tip < seal.Index {
		values, _, err := archive.DecisionsFrom(ctx, tip+1, int(min(256, seal.Index-tip)))
		if err != nil {
			return err
		}
		if len(values) == 0 {
			return fmt.Errorf("managed archive omitted checkpoint bridge at %d", tip+1)
		}
		for _, decision := range values {
			hash = quepaxa.AdvancePrefixHash(hash, decision.Slot, decision.Hash)
			tip = decision.Slot
		}
	}
	if hash != seal.PrefixHash {
		return fmt.Errorf("managed checkpoint conflicts with replica prefix")
	}
	return nil
}

func validateManagedArchiveAndAnchor(m *managedReplica, view *recovery.ReadOnlyView) error {
	if m != nil && m.generationAnchorHash != ([32]byte{}) && view.Base() == 0 {
		return fmt.Errorf("%w: recovered generation archive requires non-zero checkpoint base", errManagedArchiveFatal)
	}
	return nil
}

func (r *ReadReplica) restoreManagedBase(ctx context.Context, view *recovery.ReadOnlyView) error {
	seal, decision, ok := view.RecoveryBase()
	if !ok || seal.Index != view.Base() || seal.GenerationAnchorHash != r.managed.generationAnchorHash {
		return fmt.Errorf("managed reader requires a certified checkpoint matching generation anchor")
	}
	if err := r.verifyManagedCheckpointJoin(ctx, seal); err != nil {
		return err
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
	if r.core.Tip() == 0 && r.managed.generationAnchorHash != ([32]byte{}) {
		if err := r.core.InstallFencedGenerationBase(ctx, quepaxa.FencedGenerationBase{
			ConfigID:   seal.ConfigID,
			Index:      seal.Index,
			PrefixHash: seal.PrefixHash,
			RootHash:   seal.RootHash,
			AnchorHash: r.managed.generationAnchorHash,
		}); err != nil {
			return err
		}
		if err := r.core.ValidateCheckpointBase(ctx, seal, decision); err != nil {
			return err
		}
	} else if r.core.Tip() < seal.Index {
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
	return openReplica(ctx, cfg.ReplicaConfig, ReplicaModeManaged, replicaHistoryVerification{
		enabled: cfg.EnableReconfiguration, bootstrapMembers: m.cluster.Members, managed: m,
	})
}

func (cfg ManagedReplicaConfig) binding() (*managedReplica, error) {
	p := cfg.Profile
	policy, window, err := types.ManagedApplicationPolicy(p.ApplicationProtocol)
	if err != nil || policy != sqlpolicy.ManagedRequestMaterializationPolicy {
		return nil, fmt.Errorf("managed reader requires the append-only SQL/KV protocol")
	}
	if p.Generation < 0 {
		return nil, fmt.Errorf("managed reader generation must be non-negative")
	}
	if p.Generation == 0 && cfg.GenerationAnchorHash != ([32]byte{}) {
		return nil, fmt.Errorf("managed reader generation zero cannot bind a generation anchor hash")
	}
	if p.Generation > 0 && cfg.GenerationAnchorHash == ([32]byte{}) {
		return nil, fmt.Errorf("managed reader for recovered generation requires GenerationAnchorHash")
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
		ObjStoreArchiveCompression: cfg.ObjStoreArchiveCompression, ObjStoreArchiveInline: cfg.ObjStoreArchiveInline,
	})
	if err != nil {
		return nil, err
	}
	digest, err := types.ManagedBootstrapPlanDigestForProtocol(cfg.ClusterID, members, binding, p.ApplicationProtocol, cfg.ObjStoreDurability, cfg.EnableReconfiguration, p.ApplicationProtocol)
	if err != nil || digest != p.BootstrapPlanDigest {
		return nil, fmt.Errorf("managed reader bootstrap plan mismatch")
	}
	return &managedReplica{
		profile:              p,
		generationAnchorHash: cfg.GenerationAnchorHash,
		cluster:              quepaxa.Cluster{ConfigID: 1, Members: members},
		policy:               policy,
		window:               window,
		reconfiguration:      cfg.EnableReconfiguration,
	}, nil
}
