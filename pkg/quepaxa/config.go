package quepaxa

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/mrchypark/rhiza/pkg/qlog"
)

var ErrInvalidConfig = errors.New("invalid QuePaxa config")

// Config contains the dependencies and fixed membership of one Core.
type Config struct {
	NodeID  NodeID
	Cluster Cluster
	// LocalMode marks the explicitly embedded, single-node execution path.
	// It must not be inferred from singleton membership in a normal cluster.
	// Recorder mutations are reserved for Core's owner-held proposal/recovery
	// path; use a non-Local Core for externally supplied recorder state.
	LocalMode bool
	// ProtectDiskWAL reserves room for decision records on fixed voters
	// without an archive. It does not compact or extend the WAL.
	ProtectDiskWAL bool
	// WAL must be open for the Core's lifetime; the caller retains ownership.
	// With LocalMode, the caller must configure a finite positive hard byte
	// limit before New and must not append, compact, change that limit, bind, or
	// share the WAL while Core is active. Close it only after Core has stopped.
	WAL       *qlog.WAL
	Transport Transport
	// ValidateValue is fixed by trusted startup before WAL recovery. Nil keeps
	// the legacy 128KiB contract. An explicit profile validator may recognize
	// its own bounded larger frame, but must preserve old control limits.
	ValidateValue func([]byte) error
	// EnableReconfiguration opts into the bounded, in-band prototype. It is
	// deliberately off by default while checkpoint snapshots lack certified
	// membership state.
	EnableReconfiguration bool
	// ReconfigurationAdmission must approve every added voter after it has
	// caught up durably. A nil callback rejects additions.
	ReconfigurationAdmission func(context.Context, Cluster, Slot, [32]byte) error
	// VerifyMembershipAnchor authenticates a checkpointed transition-chain
	// prefix from immutable archive proof before a cold Core installs it.
	VerifyMembershipAnchor func(context.Context, Cluster, MembershipAnchor) error
	// StoreMembershipAnchor persists the bounded proof record before peers are
	// asked to prepare a checkpoint that references it.
	StoreMembershipAnchor func(context.Context, [32]byte, MembershipRecord) error
	// ManagedAppendOnly fixes the V1 managed checkpoint policy at construction.
	// Nil preserves the legacy and Local checkpoint protocols.
	ManagedAppendOnly *ManagedAppendOnlyConfig
	// MaxRetainedDecisionBytes bounds hot in-memory DecidedValue payloads when
	// CompactThrough does not run. Zero selects DefaultMaxRetainedDecisionBytes;
	// a negative value disables byte-based eviction.
	MaxRetainedDecisionBytes int64
	// MaxRetainedDecisionSlots bounds hot decided slots retained in memory when
	// CompactThrough does not run. Zero selects DefaultMaxRetainedDecisionSlots;
	// a negative value disables slot-count eviction.
	MaxRetainedDecisionSlots int
	// WALGroupCommitDelay enables group-commit coalescing on ordinary non-control
	// Record calls when positive. Zero keeps immediate flush (!LocalMode).
	WALGroupCommitDelay time.Duration
	// WALAsyncPeriodicSync opts non-BeforeAck Cores into skipping immediate
	// fsync on ordinary non-control Record calls until periodic WAL.Sync runs.
	WALAsyncPeriodicSync bool
}

// New validates and creates a QuePaxa core.
func New(config Config) (*Core, error) {
	return newCoreFromConfig(config, false, false, false)
}

// NewObserver creates a passive verifier whose node ID must not be a voter.
func NewObserver(config Config) (*Core, error) {
	return newCoreFromConfig(config, true, false, false)
}

// NewLearner creates a non-voting replica that can verify and durably catch
// up. It becomes a voter only after a certified target configuration names
// its previously absent ID.
func NewLearner(config Config) (*Core, error) { return newCoreFromConfig(config, false, true, false) }

func installReconfigurationMarker(appendMarker, syncWAL func() error) error {
	if err := appendMarker(); err != nil {
		return err
	}
	return syncWAL()
}

func newCoreFromConfig(config Config, observer, learner, localReadOnlyInspection bool) (*Core, error) {
	if config.LocalMode && config.ValidateValue != nil {
		return nil, fmt.Errorf("%w: Local value limits cannot be overridden", ErrInvalidConfig)
	}
	if config.NodeID == "" {
		return nil, fmt.Errorf("%w: node ID is required", ErrInvalidConfig)
	}
	if config.WAL == nil {
		return nil, fmt.Errorf("%w: WAL is required", ErrInvalidConfig)
	}
	if config.WALGroupCommitDelay < 0 {
		return nil, fmt.Errorf("%w: WAL group commit delay must be non-negative", ErrInvalidConfig)
	}
	if config.ProtectDiskWAL && (config.LocalMode || observer || learner || config.EnableReconfiguration || config.ManagedAppendOnly != nil || config.WAL.Capacity().Limit <= 0) {
		return nil, fmt.Errorf("%w: disk WAL protection requires fixed voters and a finite WAL limit", ErrInvalidConfig)
	}
	if config.WAL.ReadOnly() && !observer && !localReadOnlyInspection {
		return nil, fmt.Errorf("%w: read-only WAL is only supported for observers", ErrInvalidConfig)
	}
	if len(config.Cluster.Members) == 0 {
		return nil, fmt.Errorf("%w: at least one member is required", ErrInvalidConfig)
	}
	if config.LocalMode && (observer || learner || len(config.Cluster.Members) != 1 || config.Cluster.Members[0].ID != config.NodeID || config.Transport != nil || config.EnableReconfiguration) {
		return nil, fmt.Errorf("%w: local mode requires one matching voter without transport or reconfiguration", ErrInvalidConfig)
	}
	var localCost localCostModel
	if config.LocalMode {
		capacity := config.WAL.Capacity()
		if capacity.Fatal != nil {
			return nil, capacity.Fatal
		}
		if capacity.Limit <= 0 || capacity.Used < 0 {
			return nil, fmt.Errorf("%w: Local mode requires a finite positive WAL capacity", ErrInvalidConfig)
		}
		var err error
		localCost, err = newLocalCostModel(config.NodeID, config.Cluster.ConfigID)
		if err != nil {
			return nil, err
		}
	}
	seen := make(map[NodeID]struct{}, len(config.Cluster.Members))
	local := false
	var localMember Member
	for _, member := range config.Cluster.Members {
		if member.ID == "" {
			return nil, fmt.Errorf("%w: member ID is required", ErrInvalidConfig)
		}
		if _, duplicate := seen[member.ID]; duplicate {
			return nil, fmt.Errorf("%w: duplicate member %q", ErrInvalidConfig, member.ID)
		}
		seen[member.ID] = struct{}{}
		local = local || member.ID == config.NodeID
		if member.ID == config.NodeID {
			localMember = member
		}
	}
	if !local && !observer && !learner {
		return nil, fmt.Errorf("%w: local node %q is not a member", ErrInvalidConfig, config.NodeID)
	}
	if local && observer {
		return nil, fmt.Errorf("%w: observer node %q is a member", ErrInvalidConfig, config.NodeID)
	}
	if local && learner {
		return nil, fmt.Errorf("%w: learner node %q is already a voter", ErrInvalidConfig, config.NodeID)
	}
	if len(config.Cluster.Members) > 1 && config.Transport == nil && !observer {
		return nil, fmt.Errorf("%w: transport is required for multiple members", ErrInvalidConfig)
	}
	managedAppendOnly, err := validateManagedAppendOnlyConfig(config.ManagedAppendOnly, config.WAL, config.NodeID, localMember, config.LocalMode, learner)
	if err != nil {
		return nil, fmt.Errorf("%w: managed append-only binding: %w", ErrInvalidConfig, err)
	}
	cluster := config.Cluster
	cluster.Members = append([]Member(nil), config.Cluster.Members...)
	core := newCore(config.NodeID, &cluster, config.WAL, config.Transport)
	core.validateValue = config.ValidateValue
	core.managedAppendOnly = managedAppendOnly
	core.localMode = config.LocalMode
	core.localCost = localCost
	core.observer = observer
	core.learner = learner
	if learner {
		identity, ok := config.WAL.Identity()
		if !ok {
			identity = make([]byte, 32)
			if _, err := rand.Read(identity); err != nil {
				return nil, fmt.Errorf("create learner WAL identity: %w", err)
			}
			if err := config.WAL.BindIdentity(identity); err != nil {
				return nil, fmt.Errorf("bind learner WAL identity: %w", err)
			}
		}
		if len(identity) != 32 {
			return nil, fmt.Errorf("%w: learner WAL identity must be 32 bytes", ErrInvalidConfig)
		}
		core.walIdentity = hex.EncodeToString(identity)
	}
	if !learner && localMember.WALIdentity == "" {
		if identity, ok := config.WAL.Identity(); ok {
			if len(identity) != 32 {
				return nil, fmt.Errorf("%w: WAL identity must be 32 bytes", ErrInvalidConfig)
			}
			core.walIdentity = hex.EncodeToString(identity)
		}
	}
	if localMember.WALIdentity != "" {
		identity, ok := config.WAL.Identity()
		if !ok || len(identity) != 32 || hex.EncodeToString(identity) != localMember.WALIdentity {
			return nil, fmt.Errorf("%w: enrolled voter requires its original WAL identity", ErrInvalidConfig)
		}
		core.walIdentity = localMember.WALIdentity
	}
	core.reconfigEnabled = config.EnableReconfiguration
	core.reconfigAdmission = config.ReconfigurationAdmission
	core.verifyMembershipAnchor = config.VerifyMembershipAnchor
	core.storeMembershipAnchor = config.StoreMembershipAnchor
	if config.MaxRetainedDecisionBytes != 0 {
		core.maxRetainedBytes = config.MaxRetainedDecisionBytes
	}
	if config.MaxRetainedDecisionSlots != 0 {
		core.maxRetainedSlots = config.MaxRetainedDecisionSlots
	}
	if config.WALGroupCommitDelay > 0 && !config.LocalMode && !observer {
		core.walGroupCommitDelay = config.WALGroupCommitDelay
		core.commits.delay = config.WALGroupCommitDelay
	}
	core.walAsyncPeriodicSync = config.WALAsyncPeriodicSync && !config.LocalMode && !observer
	core.configHistory = []configEpoch{{start: 1, cluster: cloneCluster(cluster)}}
	core.retiredIDs = make(map[NodeID]struct{})
	if err := core.recover(); err != nil {
		return nil, fmt.Errorf("recover QuePaxa: %w", err)
	}
	if config.ProtectDiskWAL {
		if err := core.initDiskWAL(); err != nil {
			return nil, err
		}
	}
	if config.EnableReconfiguration && !core.reconfigWAL {
		if observer && config.WAL.ReadOnly() {
			return core, nil
		}
		if err := installReconfigurationMarker(
			func() error {
				return config.WAL.Append(qlog.Entry{Type: qlog.EntryReceipt, Payload: append([]byte(nil), isrEntryV2Magic...)})
			},
			config.WAL.Sync,
		); err != nil {
			return nil, err
		}
		core.reconfigWAL = true
	}
	return core, nil
}
