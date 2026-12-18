package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	objmetrics "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

var (
	ErrVoterStateLost          = errors.New("voter state continuity cannot be established")
	ErrVoterEnrollmentRequired = errors.New("existing voter requires offline enrollment")
)

// voterIdentityVersion 2 records the learner's public key instead of a hash of
// its retired private peer token. Version 1 registrations are rejected.
const voterIdentityVersion = 2

// The registration is immutable. It detects lost/replaced WAL directories, not
// cloned disks or rolled-back storage; those still require external fencing.
type voterIdentity struct {
	Version             int    `json:"version"`
	Cluster             string `json:"cluster"`
	Node                string `json:"node"`
	Membership          string `json:"membership"`
	ArchiveCodec        string `json:"archive_codec,omitempty"`
	Store               string `json:"store"`
	ApplicationProtocol string `json:"application_protocol,omitempty"`
	BootstrapPlanDigest string `json:"bootstrap_plan_digest,omitempty"`
	MemberConfigDigest  string `json:"member_config_digest,omitempty"`
	Generation          *int64 `json:"generation,omitempty"`
	Nonce               string `json:"nonce"`
	Registered          bool   `json:"registered"`
	LearnerPublicKey    string `json:"learner_public_key,omitempty"`
}

// managedVoterProfileBinding is copied from the already-verified startup
// assignment. It is persisted only for the explicit append-only protocols;
// legacy profiles retain the exact voter-identity bytes they used before.
type managedVoterProfileBinding struct {
	ApplicationProtocol string
	BootstrapPlanDigest string
	MemberConfigDigest  string
	Generation          int64
}

type managedLearnerProfilePurpose uint8

const (
	managedLearnerProfileForRepairAdd managedLearnerProfilePurpose = iota + 1
	managedLearnerProfileForFormerVoterLookup
)

// managedLearnerIntentProfileFor projects only the runtime WAL identity out of
// a verified learner intent. Callers must already have validated the exact
// registration nonce (ADD) or certified member/registration binding (lookup).
func (n *Node) managedLearnerIntentProfileFor(config *types.ExecutionConfig, purpose managedLearnerProfilePurpose) (*managedVoterProfileBinding, error) {
	switch purpose {
	case managedLearnerProfileForRepairAdd, managedLearnerProfileForFormerVoterLookup:
	default:
		return nil, fmt.Errorf("invalid managed learner profile purpose")
	}
	if config == nil || config.Learner == nil || n == nil || n.managedStartup == nil || !isManagedAppendOnlyProtocol(n.managedApplicationProtocol()) {
		return nil, fmt.Errorf("verified managed learner intent required")
	}
	profileConfig := *config
	profileLearner := *config.Learner
	profileLearner.WALIdentity = ""
	profileConfig.Learner = &profileLearner
	return n.managedVoterProfileFor(&profileConfig)
}

func (n *Node) managedVoterProfileFor(config *types.ExecutionConfig) (*managedVoterProfileBinding, error) {
	if n == nil || n.managedStartup == nil || config == nil {
		return nil, nil
	}
	i := n.managedStartup.Identity
	switch i.ApplicationProtocol {
	case sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol:
	default:
		return nil, nil
	}
	if i.Member.Generation != 0 || i.BootstrapPlanDigest == "" {
		return nil, fmt.Errorf("append-only profile requires the original generation bootstrap binding")
	}
	memberDigest, err := types.ManagedMemberConfigDigest(*config, i.ApplicationProtocol)
	if err != nil {
		return nil, fmt.Errorf("managed voter member profile digest: %w", err)
	}
	if config.NodeID == n.config.NodeID && memberDigest != i.Member.ConfigDigest {
		return nil, fmt.Errorf("managed voter member profile differs from trusted assignment")
	}
	bootstrap, err := n.ManagedBootstrapPlanDigestForProtocol(i.PhysicalBinding, i.EvidenceFormat, i.ApplicationProtocol)
	if err != nil || bootstrap != i.BootstrapPlanDigest {
		return nil, errors.Join(fmt.Errorf("managed voter original bootstrap profile differs"), err)
	}
	return &managedVoterProfileBinding{
		ApplicationProtocol: i.ApplicationProtocol,
		BootstrapPlanDigest: i.BootstrapPlanDigest,
		MemberConfigDigest:  memberDigest,
		Generation:          i.Member.Generation,
	}, nil
}

type localVoterState struct {
	identity            *voterIdentity
	hadWAL              bool
	openForRegistration func() (*qlog.WAL, error)
	managedBirth        []byte
}

// PreparePersistentVoter creates a new disk identity, never a replacement for
// an existing voter. A failed preparation leaves an unusable directory.
func PreparePersistentVoter(dataDir string) (id types.NodeID, err error) {
	if err := os.MkdirAll(dataDir, 0700); err != nil {
		return "", err
	}
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		return "", err
	}
	if len(entries) != 0 {
		return "", errors.New("persistent voter requires an empty data directory")
	}
	dir := filepath.Join(dataDir, "qlog")
	if err := os.Mkdir(dir, 0700); err != nil {
		return "", err
	}
	_, lock, err := qlog.Acquire(dir)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, lock.Release()) }()
	wal, err := qlog.Open(dir)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, wal.Close()) }()
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", err
	}
	if err := wal.BindIdentity(nonce[:]); err != nil {
		return "", err
	}
	name := hex.EncodeToString(nonce[:])
	if err := writeVoterIdentity(dataDir, voterIdentity{Version: voterIdentityVersion, Node: name, Nonce: name}); err != nil {
		return "", err
	}
	return types.NodeID(name), nil
}

// PersistentClusterID binds the fixed roster before deriving cluster-specific
// peer keys. Each WAL then seals that full key set on its first Open.
func PersistentClusterID(ids []types.NodeID) (string, error) {
	if len(ids) < 2 {
		return "", errors.New("persistent cluster requires multiple voters")
	}
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	h := sha256.New()
	h.Write([]byte("rhiza-fixed-voters\x00"))
	for i, id := range sorted {
		raw, err := hex.DecodeString(string(id))
		if err != nil || len(raw) != 32 || hex.EncodeToString(raw) != string(id) || (i > 0 && id == sorted[i-1]) {
			return "", errors.New("expected distinct prepared voter IDs")
		}
		h.Write(raw)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func validatePersistentRoster(config *types.ExecutionConfig) error {
	ids := make([]types.NodeID, len(config.Members))
	for i, member := range config.Members {
		if member.WALIdentity != string(member.ID) {
			return errors.New("multi-node clusters require shared object storage or explicitly prepared persistent voters")
		}
		ids[i] = member.ID
	}
	cluster, err := PersistentClusterID(ids)
	if err != nil || cluster != string(config.ClusterID) || !slices.Contains(ids, config.NodeID) {
		return errors.New("multi-node clusters require shared object storage or a matching persistent cluster ID")
	}
	return nil
}

func bindPersistentRoster(config *types.ExecutionConfig, wal *qlog.WAL, local localVoterState) error {
	bound, ok := wal.Identity()
	if !ok || hex.EncodeToString(bound) != string(config.NodeID) || local.identity == nil {
		return fmt.Errorf("%w: persistent WAL binding mismatch", ErrVoterStateLost)
	}
	want := voterIdentityFor(config)
	want.Nonce = want.Node
	want.Registered = true
	if sameVoterIdentity(*local.identity, want) {
		return nil
	}
	prepared := voterIdentity{Version: voterIdentityVersion, Node: want.Node, Nonce: want.Node}
	if !sameVoterIdentity(*local.identity, prepared) {
		return fmt.Errorf("%w: persistent voter roster mismatch", ErrVoterStateLost)
	}
	return writeVoterIdentity(config.DataDir, want)
}

// Read before qlog.Open, which can create a new empty WAL manifest.
func loadVoterIdentity(config *types.ExecutionConfig) (localVoterState, error) {
	dir := filepath.Join(config.DataDir, "qlog")
	manifests, err := filepath.Glob(filepath.Join(dir, "manifest_*.bin"))
	if err != nil {
		return localVoterState{}, err
	}
	state := localVoterState{hadWAL: len(manifests) != 0}
	data, err := os.ReadFile(filepath.Join(dir, "voter-identity.json"))
	if errors.Is(err, os.ErrNotExist) {
		return state, nil
	}
	if err != nil {
		return state, err
	}
	var identity voterIdentity
	if err := json.Unmarshal(data, &identity); err != nil {
		return state, fmt.Errorf("%w: invalid local identity", ErrVoterStateLost)
	}
	nonce, err := hex.DecodeString(identity.Nonce)
	if err != nil || len(nonce) != 32 || identity.Version != voterIdentityVersion || !state.hadWAL {
		return state, fmt.Errorf("%w: local identity or WAL manifest is missing/invalid; preserve the original disk", ErrVoterStateLost)
	}
	state.identity = &identity
	return state, nil
}

func archiveCodec(config *types.ExecutionConfig) string {
	if config.ObjStoreArchiveInline {
		return recovery.ArchiveCodecInlineS2
	}
	if config.ObjStoreArchiveCompression {
		return recovery.ArchiveCodecS2
	}
	return ""
}

func voterIdentityFor(config *types.ExecutionConfig) voterIdentity {
	membership := recovery.NewMembershipRecord(string(config.ClusterID), config.Members, string(config.ObjStoreDurability))
	store, _ := json.Marshal([]string{config.ObjStoreProvider, config.ObjStoreEndpoint, config.ObjStoreBucket, path.Clean(config.ObjStorePrefix), config.ObjStoreAzureStorageAccount})
	identity := voterIdentity{Version: voterIdentityVersion, Cluster: string(config.ClusterID), Node: string(config.NodeID), Membership: membership.Membership, Store: fmt.Sprintf("%x", sha256.Sum256(store))}
	identity.ArchiveCodec = archiveCodec(config)
	if config.Learner != nil {
		identity.LearnerPublicKey = fmt.Sprintf("%x", config.Learner.PublicKey[:])
	}
	return identity
}

func voterIdentityForProfile(config *types.ExecutionConfig, profile *managedVoterProfileBinding) voterIdentity {
	identity := voterIdentityFor(config)
	if profile != nil {
		generation := profile.Generation
		identity.ApplicationProtocol = profile.ApplicationProtocol
		identity.BootstrapPlanDigest = profile.BootstrapPlanDigest
		identity.MemberConfigDigest = profile.MemberConfigDigest
		identity.Generation = &generation
	}
	return identity
}

func sameVoterIdentity(a, b voterIdentity) bool {
	if a.Generation == nil || b.Generation == nil {
		if a.Generation != nil || b.Generation != nil {
			return false
		}
	} else if *a.Generation != *b.Generation {
		return false
	}
	a.Generation, b.Generation = nil, nil
	return a == b
}

// ensureVoterIdentity runs before any archive replay or peer listener. An
// archive contains decided values, not the lost voter's outstanding promises.
func ensureVoterIdentity(ctx context.Context, config *types.ExecutionConfig, bucket objstore.Bucket, wal *qlog.WAL, local localVoterState, enroll bool, beforeWrite ...func(context.Context, string) error) error {
	return ensureVoterIdentityManaged(ctx, config, bucket, wal, local, enroll, false, beforeWrite...)
}

func ensureVoterIdentityManaged(ctx context.Context, config *types.ExecutionConfig, bucket objstore.Bucket, wal *qlog.WAL, local localVoterState, enroll, preparedLearner bool, beforeWrite ...func(context.Context, string) error) error {
	return ensureVoterIdentityWithProfile(ctx, config, bucket, wal, local, enroll, preparedLearner, nil, beforeWrite...)
}

func validateArchiveClusterPath(config *types.ExecutionConfig) error {
	if config.ObjStoreArchiveInline && !config.ObjStoreArchiveCompression {
		return fmt.Errorf("inline archive requires explicit archive compression")
	}
	cluster := string(config.ClusterID)
	if config.ObjStoreArchiveCompression && (cluster == "" || cluster == "." || cluster == ".." || cluster == "/" || path.Base(path.Join(config.ObjStorePrefix, cluster)) != cluster) {
		return fmt.Errorf("archive compression requires a single cluster path component")
	}
	return nil
}

func ensureVoterIdentityWithProfile(ctx context.Context, config *types.ExecutionConfig, bucket objstore.Bucket, wal *qlog.WAL, local localVoterState, enroll, preparedLearner bool, profile *managedVoterProfileBinding, beforeWrite ...func(context.Context, string) error) error {
	if err := validateArchiveClusterPath(config); err != nil {
		return err
	}
	want := voterIdentityForProfile(config, profile)
	if config.ObjStoreArchiveCompression && (bucket == nil || (preparedLearner && profile == nil) || enroll || config.Local || len(config.Members) < 2) {
		return fmt.Errorf("archive compression requires HA registration")
	}
	if profile != nil && (profile.ApplicationProtocol == "" || profile.BootstrapPlanDigest == "" || profile.MemberConfigDigest == "" || profile.Generation < 0) {
		return fmt.Errorf("invalid managed voter profile binding")
	}
	bound, hasBinding := wal.Identity()
	if local.identity != nil {
		nonce, _ := hex.DecodeString(local.identity.Nonce)
		if hasBinding && !bytes.Equal(bound, nonce) || !hasBinding && local.identity.Registered {
			return fmt.Errorf("%w: WAL identity differs from local registration", ErrVoterStateLost)
		}
	} else if hasBinding {
		return fmt.Errorf("%w: bound WAL has no local identity; preserve the original registration", ErrVoterStateLost)
	}
	// A freshly provisioned disk has a WAL nonce but no storage binding yet.
	// Only that exact marker may enter normal remote registration. Seal the
	// full pending binding before publishing anything, just as on first Open.
	if bucket != nil && profile == nil && !enroll && !preparedLearner && !config.EnableReconfiguration && config.Learner == nil &&
		local.identity != nil && sameVoterIdentity(*local.identity, voterIdentity{Version: voterIdentityVersion, Node: want.Node, Nonce: want.Node}) {
		if config.ObjStoreArchiveCompression {
			return fmt.Errorf("%w: archive compression cannot adopt a prepared persistent voter", ErrVoterStateLost)
		}
		if !hasBinding || validatePersistentRoster(config) != nil {
			return fmt.Errorf("%w: invalid persistent voter registration", ErrVoterStateLost)
		}
		pending := want
		pending.Nonce = pending.Node
		if err := writeVoterIdentity(config.DataDir, pending); err != nil {
			return err
		}
		local.identity = &pending
	}
	if local.identity != nil {
		got := *local.identity
		got.Nonce, got.Registered = "", false
		if !sameVoterIdentity(got, want) {
			return fmt.Errorf("%w: voter configuration changed", ErrVoterStateLost)
		}
	}
	if bucket == nil {
		if local.identity != nil || enroll {
			return fmt.Errorf("%w: registered voter requires its shared object store", ErrVoterStateLost)
		}
		return nil
	}
	prefix := path.Join(config.ObjStorePrefix, string(config.ClusterID), "voters")
	clusterKey := path.Join(prefix, "membership.json")
	clusterData, err := readVoterRegistration(ctx, bucket, clusterKey)
	if err != nil {
		return err
	}
	// Single-voter archive recovery remains supported, but must never bypass
	// a namespace that was registered for a multi-voter cluster.
	if len(config.Members) <= 1 && clusterData == nil && local.identity == nil && !enroll && !preparedLearner {
		return nil
	}
	if len(config.Members) <= 1 && !preparedLearner {
		return fmt.Errorf("%w: membership cannot be changed during startup", ErrVoterStateLost)
	}
	if preparedLearner && (config.Learner == nil || clusterData == nil) {
		return fmt.Errorf("%w: prepared learner requires existing membership registration", ErrVoterStateLost)
	}
	if !slices.Contains(bucket.SupportedObjectUploadOptions(), objstore.IfNotExists) {
		return fmt.Errorf("voter registration requires conditional object writes")
	}
	identityKey := path.Join(prefix, fmt.Sprintf("%x.json", sha256.Sum256([]byte(config.NodeID))))
	registered, err := readVoterRegistration(ctx, bucket, identityKey)
	if err != nil {
		return err
	}
	if local.identity != nil && !hasBinding && registered != nil {
		return fmt.Errorf("%w: registered WAL binding is absent", ErrVoterStateLost)
	}
	if local.identity == nil && registered != nil {
		return fmt.Errorf("%w: voter %s is registered but its local identity is absent", ErrVoterStateLost, config.NodeID)
	}
	if local.identity != nil && local.identity.Registered && (registered == nil || clusterData == nil) {
		return fmt.Errorf("%w: immutable remote registration is missing", ErrVoterStateLost)
	}
	if local.identity == nil && local.hadWAL && !enroll {
		return fmt.Errorf("%w: stop all voters and enroll each original WAL before upgrading", ErrVoterEnrollmentRequired)
	}
	if enroll && !local.hadWAL {
		return fmt.Errorf("%w: enrollment requires the original WAL", ErrVoterStateLost)
	}
	if clusterData == nil && !enroll {
		// A namespace containing older database state cannot be auto-adopted.
		occupied := false
		var options []objstore.IterOption
		birthKey := path.Join(prefix, "managed-sql-initialization.json")
		managedGenesis := profile != nil && config.ObjStoreArchiveCompression
		if managedGenesis {
			// Managed genesis creates its exact profile-bound birth record
			// before the first voter registers. No other prior state is valid.
			birth, err := readVoterRegistration(ctx, bucket, birthKey)
			if err != nil {
				return err
			}
			if len(local.managedBirth) == 0 || !bytes.Equal(local.managedBirth, birth) {
				return ErrVoterEnrollmentRequired
			}
			options = append(options, objstore.WithRecursiveIter())
		}
		if err := bucket.Iter(ctx, path.Join(config.ObjStorePrefix, string(config.ClusterID))+"/", func(key string) error {
			if managedGenesis && key == birthKey {
				return nil
			}
			if config.ObjStoreArchiveCompression {
				occupied = true
				return nil
			}
			if !strings.HasPrefix(key, prefix+"/") {
				return ErrVoterEnrollmentRequired
			}
			return nil
		}, options...); err != nil {
			return err
		}
		if occupied {
			// A peer may have registered between our GET and Iter. Only
			// its exact immutable record can admit this voter.
			clusterData, err = readVoterRegistration(ctx, bucket, clusterKey)
			if err != nil {
				return err
			}
			if clusterData == nil {
				return ErrVoterEnrollmentRequired
			}
		}
	}
	record := recovery.NewMembershipRecord(want.Cluster, config.Members, string(config.ObjStoreDurability))
	record.ArchiveCodec = want.ArchiveCodec
	clusterWant, _ := json.Marshal(record)
	// Reject an incompatible existing generation before writing even a
	// pending local registration. The conditional create below still
	// resolves concurrent first voters with different codec choices.
	if config.ObjStoreArchiveCompression && clusterData != nil && !bytes.Equal(clusterData, clusterWant) {
		return fmt.Errorf("%w: immutable voter registration differs", ErrVoterStateLost)
	}
	if local.openForRegistration != nil {
		if registered != nil {
			remote := *local.identity
			remote.Registered = true
			expected, _ := json.Marshal(remote)
			if !bytes.Equal(registered, expected) {
				return fmt.Errorf("%w: immutable voter registration differs", ErrVoterStateLost)
			}
		}
		wal, err = local.openForRegistration()
		if err != nil {
			return err
		}
		current, ok := wal.Identity()
		if ok != hasBinding || !bytes.Equal(current, bound) {
			return fmt.Errorf("%w: WAL binding changed during registration", ErrVoterStateLost)
		}
	}
	if local.identity == nil {
		var nonce [32]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return err
		}
		want.Nonce = hex.EncodeToString(nonce[:])
		local.identity = &want
		if err := writeVoterIdentity(config.DataDir, want); err != nil {
			return err
		}
	}
	if len(beforeWrite) != 0 {
		nonce, _ := hex.DecodeString(local.identity.Nonce)
		if err := wal.BindIdentity(nonce); err != nil {
			return err
		}
		if err := beforeWrite[0](ctx, local.identity.Nonce); err != nil {
			return err
		}
	}
	if err := matchVoterRegistration(ctx, bucket, clusterKey, clusterWant, clusterData); err != nil {
		return err
	}
	// A pending marker may precede the WAL binding after an interrupted initial
	// registration. Only an absent remote registration permits completing it.
	if !hasBinding {
		nonce, _ := hex.DecodeString(local.identity.Nonce)
		if err := wal.BindIdentity(nonce); err != nil {
			return err
		}
	}
	remote := *local.identity
	remote.Registered = true
	data, _ := json.Marshal(remote)
	if err := matchVoterRegistration(ctx, bucket, identityKey, data, registered); err != nil {
		return err
	}
	if !local.identity.Registered {
		return writeVoterIdentity(config.DataDir, remote)
	}
	return nil
}

func readVoterRegistration(ctx context.Context, bucket objstore.Bucket, key string) ([]byte, error) {
	r, err := bucket.Get(objmetrics.WithExpectedNotFound(ctx), key)
	if bucket.IsObjNotFoundErr(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read voter registration: %w", err)
	}
	defer r.Close()
	data, err := io.ReadAll(io.LimitReader(r, 64<<10))
	if err != nil {
		return nil, err
	}
	if len(data) == 0 || len(data) == 64<<10 {
		return nil, fmt.Errorf("%w: invalid remote registration", ErrVoterStateLost)
	}
	return data, nil
}

func matchVoterRegistration(ctx context.Context, bucket objstore.Bucket, key string, want, got []byte) error {
	if got == nil {
		if err := bucket.Upload(ctx, key, bytes.NewReader(want), objstore.WithIfNotExists()); err != nil && !bucket.IsConditionNotMetErr(err) {
			return fmt.Errorf("register voter: %w", err)
		}
		var err error
		got, err = readVoterRegistration(ctx, bucket, key)
		if err != nil {
			return err
		}
	}
	if !bytes.Equal(want, got) {
		return fmt.Errorf("%w: immutable voter registration differs", ErrVoterStateLost)
	}
	return nil
}

func writeVoterIdentity(dataDir string, identity voterIdentity) error {
	dir := filepath.Join(dataDir, "qlog")
	data, _ := json.Marshal(identity)
	f, err := os.CreateTemp(dir, ".voter-identity-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), filepath.Join(dir, "voter-identity.json")); err != nil {
		return err
	}
	// Sync both the identity rename and a newly created qlog directory entry.
	for _, directory := range []string{dir, dataDir} {
		d, err := os.Open(directory)
		if err != nil {
			return err
		}
		err = d.Sync()
		closeErr := d.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}
