package quepaxa

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/pkg/qlog"
)

var ErrQuorumUnavailable = errors.New("QuePaxa quorum unavailable")
var ErrCompacted = errors.New("QuePaxa history compacted")
var ErrReconfigurationDrain = errors.New("reconfiguration drain is in progress")

// localCheckpointCrashBoundary is a package-private subprocess-test seam.
// Production leaves it nil and it does not participate in error handling.
var localCheckpointCrashBoundary func(string)

func hitLocalCheckpointCrashBoundary(name string) {
	localtesthooks.Hit("core:" + name)
	if localCheckpointCrashBoundary != nil {
		localCheckpointCrashBoundary(name)
	}
}

var (
	isrEntryMagic      = []byte("QISR\x00")
	isrEntryV2Magic    = []byte("QISR2\x00")
	decisionEntryMagic = []byte("QDEC\x00")
)

const leaderEpochSize Slot = 16
var frozenRecoveryTimeout = 500 * time.Millisecond
const readIndexMembershipWait = 10 * time.Second

type leaderTiming struct {
	average time.Duration
	samples uint64
}

type recorderEntry struct {
	Slot            Slot `json:"slot"`
	State           ISR  `json:"state"`
	Reconfiguration bool `json:"reconfiguration,omitempty"`
}

// Transport provides Algorithm 4's proposer-to-recorder RPC and decision dissemination.
type Transport interface {
	SendRecord(ctx context.Context, to NodeID, request RecordRequest) (Summary, error)
	SendDecision(ctx context.Context, decision Decision) error
	ReadTip(ctx context.Context, to NodeID) (Slot, error)
	StageValue(ctx context.Context, to NodeID, hash ValueHash, value []byte) error
	FetchValue(ctx context.Context, from NodeID, hash ValueHash) ([]byte, error)
}

type frozenTargetDecisionFetcher interface {
	FetchFrozenTargetDecisions(context.Context, NodeID, Slot, int, Cluster) ([]DecidedValue, Slot, error)
}

// Core runs one QuePaxa proposer and recorder per replica.
type Core struct {
	validateValue           func([]byte) error
	managedAppendOnly       *ManagedAppendOnlyConfig
	nodeID                  NodeID
	config                  *Cluster
	wal                     *qlog.WAL
	transport               Transport
	observer                bool
	learner                 bool
	localMode               bool
	diskWAL                 *diskWALBudget
	localCost               localCostModel
	localUnloggedCount      uint64
	localExecutionOwner     chan struct{}
	localCheckpointGate     chan struct{}
	localRecordAttemptLimit int // private test seam; zero selects the production limit
	walIdentity             string
	reconfigEnabled         bool
	reconfigWAL             bool
	reconfigAdmission       func(context.Context, Cluster, Slot, [32]byte) error
	verifyMembershipAnchor  func(context.Context, Cluster, MembershipAnchor) error
	storeMembershipAnchor   func(context.Context, [32]byte, MembershipRecord) error
	configHistory           []configEpoch
	retiredIDs              map[NodeID]struct{}
	baseMembership          *MembershipRecord
	membershipVersion       uint64
	lastAbort               *ConfigTransition
	generationAnchorHash    [32]byte
	reconfiguration         *reconfigurationState
	reconfigurationMu       sync.Mutex
	frozenRecoveryMu        sync.Mutex
	frozenRecoveryAt        time.Time
	readRounds              readIndexRounds
	readPeer                atomic.Pointer[readPeerHint]
	priority                func() (Priority, error)
	recordBeforeAppend      func()

	slotMu              sync.Mutex
	nextSlot            Slot
	vacant              []Slot
	pipeline            chan struct{}
	pipelineExclusive   chan struct{}
	recoveryGate        chan struct{}
	mu                  sync.RWMutex
	tip                 Slot
	floor               Slot
	floorRoot           [32]byte
	baseLeaderEpoch     uint64
	baseLeaderOrder     []NodeID
	baseFollowingEpoch  uint64
	baseFollowingOrder  []NodeID
	tipChanged          chan struct{}
	decided             map[Slot]DecidedValue
	durable             map[Slot]bool
	durableThrough      Slot // contiguous verified durable prefix; protected by mu
	logged              map[Slot]bool
	byHash              map[ValueHash]Slot
	values              map[ValueHash][]byte
	valueDurable        map[ValueHash]bool
	compactionValues    map[[32]byte]struct{}
	prefixes            map[Slot][32]byte
	checkpointMu        sync.Mutex
	checkpointValidator func(context.Context, CheckpointSeal) error
	preparedCheckpoints map[Slot][32]byte
	pendingPrepares     map[Slot]pendingCheckpointPrepare
	sealedRoots         map[[32]byte]SealedCheckpoint
	recorders           map[Slot]ISR
	recordLocks         [64]sync.Mutex
	maxRetainedBytes    int64
	maxRetainedSlots    int
	hotDecisionBytes    int64
	decisionLocs        map[Slot]qlog.EntryLocation
	coldBase            Slot
	cold                []coldDecision
	coldLeaderSchedules map[Slot][]NodeID
	coldLeaderOrder     []Slot
	evictedThrough      Slot
	abortTerminalSlots  []Slot
	pinnedValues        map[ValueHash]int
	recentStaged        map[ValueHash]struct{}
	recentStagedOrder   []ValueHash
	recovering          bool
	commits             *groupCommit
	walGroupCommitDelay time.Duration
	walAsyncPeriodicSync bool
	pendingValueSeq     map[ValueHash]uint64
	pendingDecisionSeq  map[Slot]uint64
	decisionSeq         map[Slot]uint64
	slotAppendBytes     map[Slot]int64
	floorAppendBytes    int64
	tipAdvanceHook      func(Slot)
	listeners           []chan SlotValue
	now                 func() time.Time
	epochStart          map[uint64]time.Time
	timings             map[NodeID]leaderTiming
	periodicMu          sync.Mutex
	periodic            context.CancelFunc
	periodicWG          sync.WaitGroup
	healthMu            sync.Mutex
	periodicErr         error
}

type pendingCheckpointPrepare struct {
	identity ValueHash
	root     [32]byte
	durable  []SlotValue
}

// ErrCheckpointPreparePending means a higher candidate is constrained by an
// older checkpoint proposal, or by a candidate whose marker durability is not
// yet known. It does not mean the candidate is prepared or certified.
var ErrCheckpointPreparePending = errors.New("checkpoint prepare is blocked by pending checkpoint state")

type configEpoch struct {
	start   Slot
	cluster Cluster
}
type reconfigurationState struct {
	freeze, terminal Slot
	id, freezePrefix ValueHash
	target           Cluster
	safe             map[NodeID]struct{}
}

func newCore(nodeID NodeID, config *Cluster, wal *qlog.WAL, transport Transport) *Core {
	core := &Core{
		nodeID: nodeID, config: config, wal: wal, transport: transport,
		priority: randomPriority,
		nextSlot: 1, pipeline: make(chan struct{}, 16), pipelineExclusive: make(chan struct{}, 1), recoveryGate: make(chan struct{}, 1), localExecutionOwner: make(chan struct{}, 1), localCheckpointGate: make(chan struct{}, 1), tipChanged: make(chan struct{}),
		decided: make(map[Slot]DecidedValue), durable: make(map[Slot]bool), logged: make(map[Slot]bool), byHash: make(map[ValueHash]Slot), values: make(map[ValueHash][]byte), valueDurable: make(map[ValueHash]bool), prefixes: make(map[Slot][32]byte), preparedCheckpoints: make(map[Slot][32]byte), pendingPrepares: make(map[Slot]pendingCheckpointPrepare), sealedRoots: make(map[[32]byte]SealedCheckpoint), recorders: make(map[Slot]ISR),
		maxRetainedBytes: DefaultMaxRetainedDecisionBytes, maxRetainedSlots: DefaultMaxRetainedDecisionSlots, decisionLocs: make(map[Slot]qlog.EntryLocation), coldBase: 1,
		coldLeaderSchedules: make(map[Slot][]NodeID), pinnedValues: make(map[ValueHash]int), recentStaged: make(map[ValueHash]struct{}),
		pendingValueSeq: make(map[ValueHash]uint64), pendingDecisionSeq: make(map[Slot]uint64), decisionSeq: make(map[Slot]uint64), slotAppendBytes: make(map[Slot]int64),
		now: time.Now, epochStart: make(map[uint64]time.Time), timings: make(map[NodeID]leaderTiming),
	}
	core.commits = newGroupCommit(core.syncWALAndPromote)
	core.configHistory = []configEpoch{{start: 1, cluster: cloneCluster(*config)}}
	core.retiredIDs = make(map[NodeID]struct{})
	return core
}

func (c *Core) clusterForSlotLocked(slot Slot) Cluster {
	cluster := *c.config
	for _, epoch := range c.configHistory {
		if epoch.start > slot {
			break
		}
		cluster = epoch.cluster
	}
	return cluster
}

// CurrentCluster returns the active configuration without exposing Core state.
func (c *Core) CurrentCluster() Cluster {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return cloneCluster(c.clusterForSlotLocked(c.tip + 1))
}

// IsVoter reports whether this process is a voter in the next active slot.
func (c *Core) IsVoter() bool {
	if c.observer {
		return false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.voterForClusterLocked(c.clusterForSlotLocked(c.tip + 1))
}

// LocalMode reports whether this Core was explicitly configured for standalone
// local execution. Singleton cluster membership alone does not imply LocalMode.
func (c *Core) LocalMode() bool { return c.localMode }

func (c *Core) voterForClusterLocked(cluster Cluster) bool {
	if c.observer {
		return false
	}
	for _, epoch := range c.configHistory {
		if sameCluster(epoch.cluster, cluster) && epoch.start > 1 && !c.epochTerminalDurableLocked(epoch) {
			return false
		}
	}
	for _, member := range cluster.Members {
		if member.ID == c.nodeID {
			if member.WALIdentity != "" {
				return member.WALIdentity == c.walIdentity
			}
			return !c.learner
		}
	}
	return false
}

// epochTerminalDurableLocked accepts a compacted terminal only when the
// verified membership base retains that exact transition. It never recreates
// a durable marker for an unretained suffix decision.
func (c *Core) epochTerminalDurableLocked(epoch configEpoch) bool {
	terminal := epoch.start - 1
	if c.isDurableLocked(terminal) {
		return true
	}
	if terminal > c.floor || c.baseMembership == nil {
		return false
	}
	for _, transition := range c.baseMembership.Transitions {
		if transition.Terminal.Slot == terminal {
			return true // installMembershipBaseLocked fully validated this proof.
		}
	}
	return false
}

// WALIdentity is the immutable per-WAL learner incarnation, if this Core was
// enrolled as a learner.
func (c *Core) WALIdentity() string { return c.walIdentity }

// ReconfigurationEnabled reports whether recorder admission uses bounded lookahead.
func (c *Core) ReconfigurationEnabled() bool { return c.reconfigEnabled }

// CanParticipateReadIndex is false while membership is frozen, because the bounded
// drain has not yet established the next configuration's read quorum.
func (c *Core) CanParticipateReadIndex() bool {
	if !c.IsVoter() {
		return false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.reconfiguration == nil
}

// AwaitReadIndexParticipation applies the retained-voter activation gate on a
// peer, which must wait for its own terminal fsync instead of failing a
// concurrent read quorum. It never admits a removed, learner, or frozen member.
func (c *Core) AwaitReadIndexParticipation(ctx context.Context) error {
	if c.CanParticipateReadIndex() {
		return nil
	}
	c.mu.RLock()
	terminal, pending := c.retainedTerminalPendingLocked(c.clusterForSlotLocked(c.tip + 1))
	c.mu.RUnlock()
	if !pending {
		return ErrQuorumUnavailable
	}
	bounded, cancel := context.WithTimeout(ctx, readIndexMembershipWait)
	defer cancel()
	err := c.EnsureDurableThrough(bounded, terminal)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if err != nil {
		if errors.Is(bounded.Err(), context.DeadlineExceeded) {
			return ErrQuorumUnavailable
		}
		return err
	}
	if !c.CanParticipateReadIndex() {
		return ErrQuorumUnavailable
	}
	return nil
}

// PendingReconfiguration returns the frozen target while its old-configuration
// drain is active. The returned cluster is safe for management retries to edit.
func (c *Core) PendingReconfiguration() (Cluster, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.reconfiguration == nil {
		return Cluster{}, false
	}
	return cloneCluster(c.reconfiguration.target), true
}

// RecoverFrozenMembership fetches one certified page when a retained voter has
// missed its terminal transition. It trusts only the certified frozen target's
// retained routes and requires its exact terminal before activation.
func (c *Core) RecoverFrozenMembership(ctx context.Context) bool {
	if !c.reconfigEnabled || c.observer || c.transport == nil {
		return false
	}
	fetcher, ok := c.transport.(frozenTargetDecisionFetcher)
	if !ok {
		return false
	}
	c.mu.RLock()
	state := c.reconfiguration
	tip := c.tip
	var target Cluster
	if state != nil {
		_, retained := state.target.MemberSet()[c.nodeID]
		if !retained {
			c.mu.RUnlock()
			return false
		}
		target = cloneCluster(state.target)
	}
	c.mu.RUnlock()
	if state == nil {
		return false
	}

	c.frozenRecoveryMu.Lock()
	now := c.now()
	if !c.frozenRecoveryAt.IsZero() && now.Sub(c.frozenRecoveryAt) < frozenRecoveryTimeout {
		c.frozenRecoveryMu.Unlock()
		return false
	}
	c.frozenRecoveryAt = now
	c.frozenRecoveryMu.Unlock()

	recoveryCtx, cancel := context.WithTimeout(ctx, frozenRecoveryTimeout)
	defer cancel()
	from := tip + 1
	type pageResult struct {
		values []DecidedValue
		err    error
	}
	results := make(chan pageResult, len(target.Members))
	pending := 0
	for _, member := range target.Members {
		if member.ID == c.nodeID {
			continue
		}
		pending++
		go func(source NodeID) {
			values, _, err := fetcher.FetchFrozenTargetDecisions(recoveryCtx, source, from, 128, target)
			results <- pageResult{values: values, err: err}
		}(member.ID)
	}
	for range pending {
		var page pageResult
		select {
		case <-recoveryCtx.Done():
			return false
		case page = <-results:
		}
		if page.err != nil || len(page.values) == 0 || page.values[0].Slot != from {
			continue
		}
		contiguous := true
		for index, value := range page.values {
			if value.Slot != from+Slot(index) {
				contiguous = false
				break
			}
		}
		if !contiguous {
			continue
		}
		hasTerminal, valid := c.validateFrozenPage(page.values, state)
		if !valid {
			continue
		}
		if err := c.AcceptCertifiedValues(page.values); err != nil {
			continue
		}
		if !hasTerminal {
			// A frame-bounded page may stop before the terminal. Retaining this
			// certified prefix lets the next bounded attempt start closer to it.
			return false
		}
		c.mu.RLock()
		recovered := c.reconfiguration == nil
		c.mu.RUnlock()
		return recovered
	}
	return false
}

// validateFrozenPage validates every certificate and binds any terminal to the
// exact freeze that is installed locally. AcceptCertifiedValues then repeats
// all sequential transition, prefix, and target checks while applying the page.
func (c *Core) validateFrozenPage(values []DecidedValue, state *reconfigurationState) (hasTerminal, valid bool) {
	for _, value := range values {
		decision, err := c.certifiedDecision(value)
		if err != nil {
			return false, false
		}
		control, ok, err := decodeReconfiguration(value.Value)
		if err != nil {
			return false, false
		}
		if !ok || !control.Terminal {
			continue
		}
		if decision.Slot != state.terminal ||
			control.Freeze != state.freeze ||
			control.TerminalSlot != state.terminal ||
			!sameCluster(control.Target, state.target) {
			return false, false
		}
		if err := c.validateDecisionForRecovery(decision, false); err != nil {
			return false, false
		}
		hasTerminal = true
	}
	return hasTerminal, true
}

// LastReconfigurationAbort returns the certified abort terminal revision and
// its original target. The result is absent after a successful transition.
func (c *Core) LastReconfigurationAbort() (Slot, Cluster, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.lastAbort == nil {
		return 0, Cluster{}, false
	}
	control, ok, err := decodeReconfiguration(c.lastAbort.Terminal.Value)
	if err != nil || !ok || !control.Abort {
		return 0, Cluster{}, false
	}
	return c.lastAbort.Terminal.Slot, cloneCluster(control.Target), true
}

// GenerationAnchorHash identifies this WAL's immutable externally fenced
// generation lineage, or is zero for ordinary consensus history.
func (c *Core) GenerationAnchorHash() [32]byte {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.generationAnchorHash
}

// ClusterForSlot returns the immutable configuration that certifies slot.
func (c *Core) ClusterForSlot(slot Slot) Cluster {
	return cloneCluster(c.clusterForSlot(slot))
}

// ConfigIDForSlot returns the certifying configuration ID without copying members.
func (c *Core) ConfigIDForSlot(slot Slot) uint {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.clusterForSlotLocked(slot).ConfigID
}

// clusterForSlot shares an immutable history snapshot inside Core. Callers must
// not modify its Members; public accessors return their own copy.
func (c *Core) clusterForSlot(slot Slot) Cluster {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.clusterForSlotLocked(slot)
}

// Propose drives Algorithm 4. If another proposer wins this slot, the offered
// value is retried at the next slot so a successful client command is never lost.
func (c *Core) Propose(ctx context.Context, value []byte) (Slot, []Receipt, error) {
	return c.propose(ctx, value, true)
}

// ProposeCertified returns after a recorder quorum has durably certified the
// value. The caller must install the returned decision on another voter before
// acknowledging the client.
func (c *Core) ProposeCertified(ctx context.Context, value []byte) (Slot, []Receipt, error) {
	return c.propose(ctx, value, false)
}

func (c *Core) propose(ctx context.Context, value []byte, complete bool) (Slot, []Receipt, error) {
	return c.proposeOwned(ctx, value, complete, false, false, nil)
}

// ProposeAfterPrefix runs check against the certified prefix preceding each
// reserved proposal slot, including after losing a slot. An error cancels
// that offer. The check must not submit work to this core's proposal pipeline.
func (c *Core) ProposeAfterPrefix(ctx context.Context, value []byte, check func(context.Context, Slot) error) (Slot, error) {
	if c.localMode || check == nil {
		return 0, fmt.Errorf("prefix check requires a clustered proposal and callback")
	}
	slot, _, err := c.proposeOwned(ctx, value, true, false, false, check)
	return slot, err
}

func (c *Core) proposeOwned(ctx context.Context, value []byte, complete, executionOwned, capacityPreflightDone bool, check func(context.Context, Slot) error) (Slot, []Receipt, error) {
	if localtesthooks.Enabled {
		localtesthooks.HitProposalEntry(value)
	}
	if c.observer || ((c.reconfigEnabled || c.learner) && !c.IsVoter()) {
		return 0, nil, ErrQuorumUnavailable
	}
	if err := c.checkValue(value); err != nil {
		return 0, nil, err
	}
	if _, control, err := decodeReconfiguration(value); err != nil {
		return 0, nil, err
	} else if control {
		return 0, nil, fmt.Errorf("reconfiguration controls require BeginReconfiguration or FinishReconfiguration")
	}
	if c.localMode && !executionOwned {
		if err := c.acquireLocalExecution(ctx); err != nil {
			return 0, nil, err
		}
		defer c.releaseLocalExecution()
	}
	if c.localMode && !capacityPreflightDone {
		pending := c.RecorderTip()
		cost, err := c.localCost.estimate(len(value))
		if err != nil {
			return 0, nil, err
		}
		protected, err := checkedAdd(cost.RecoveryBytes, cost.CheckpointBytes)
		if err != nil {
			return 0, nil, err
		}
		recoveryBytes, err := c.localRecoveryBytesOwned(pending, "propose", cost.ForegroundBytes, protected)
		if err != nil {
			return 0, nil, err
		}
		protected, err = checkedAdd(protected, recoveryBytes)
		if err != nil {
			return 0, nil, err
		}
		if err := c.localCapacityAdmissionOwned("propose", "protected_reserve", cost.ForegroundBytes, protected); err != nil {
			return 0, nil, err
		}
	}
	if c.reconfigEnabled {
		for {
			select {
			case c.pipeline <- struct{}{}:
			case <-ctx.Done():
				return 0, nil, ctx.Err()
			}
			c.mu.RLock()
			frozen := c.reconfiguration != nil
			c.mu.RUnlock()
			if !frozen {
				break
			}
			<-c.pipeline
			if !c.RecoverFrozenMembership(ctx) {
				return 0, nil, ErrReconfigurationDrain
			}
		}
	} else {
		select {
		case c.pipeline <- struct{}{}:
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		}
	}
	defer func() { <-c.pipeline }()

	offeredHash := sha256.Sum256(value)
	for {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
		if c.localMode {
			if pending := c.RecorderTip(); pending > c.Tip() {
				if err := c.recoverThroughOwnedAdmitted(ctx, pending); err != nil {
					return 0, nil, fmt.Errorf("recover pending local records through slot %d: %w", pending, err)
				}
			}
		}
		slot, reused, err := c.reserveSlot(offeredHash, len(value))
		if err != nil {
			return 0, nil, err
		}
		if c.reconfigEnabled && slot > c.Tip()+16 {
			if err := c.recoverThroughOwned(ctx, slot-16); err != nil {
				c.releaseSlot(slot)
				return slot, nil, err
			}
		}
		proposed := value
		if c.isLeaderScheduleSlot(slot) {
			if err := c.WaitTip(ctx, slot-1); err != nil {
				c.releaseSlot(slot)
				return 0, nil, err
			}
			order, err := c.calculateLeaderSchedule(slot)
			if err != nil {
				c.releaseSlot(slot)
				return 0, nil, err
			}
			encoded, err := EncodeLeaderSchedule(order)
			if err != nil {
				c.releaseSlot(slot)
				return 0, nil, err
			}
			proposed = encoded
		} else if check != nil {
			if c.Tip() < slot-1 {
				if err := c.recoverThroughOwnedAdmitted(ctx, slot-1); err != nil {
					c.releaseSlot(slot)
					return 0, nil, err
				}
			}
			if err := check(ctx, slot-1); err != nil {
				c.releaseSlot(slot)
				return 0, nil, err
			}
		}
		if err := c.waitLeaderSchedule(ctx, slot); err != nil {
			c.releaseSlot(slot)
			return 0, nil, err
		}
		c.markEpochStarted(slot)
		decision, err := c.runSlot(ctx, slot, proposed, !reused)
		if err != nil {
			c.releaseSlot(slot)
			return slot, nil, err
		}
		// A durable recorder quorum already makes the decision recoverable. Like
		// Raft's commit index, the local decision marker need not add a second
		// synchronous disk barrier to the clustered fast path.
		if err := c.acceptDecision(decision); err != nil {
			c.releaseSlot(slot)
			return slot, nil, err
		}
		if complete {
			if tip := c.Tip(); tip+1 < decision.Slot {
				if err := c.recoverThroughOwnedAdmitted(ctx, decision.Slot-1); err != nil {
					return decision.Slot, nil, err
				}
			}
		}
		if complete {
			cluster := *c.config
			if c.reconfigEnabled {
				cluster = c.clusterForSlot(decision.Slot)
			}
			if err := c.completeDecisionInto(ctx, decision.Slot, len(cluster.Members) == 1, nil); err != nil {
				return decision.Slot, nil, err
			}
		}
		if decision.Proposal.Hash == offeredHash && bytes.Equal(decision.Proposal.Value, value) {
			return proposalResult(decision)
		}
	}
}

func (c *Core) StageValue(hash ValueHash, value []byte) error {
	if c.localMode {
		return errLocalExternalMutation
	}
	return c.stageValue(hash, value)
}

var errLocalExternalMutation = errors.New("local QuePaxa mutation requires the execution owner")

func (c *Core) stageValue(hash ValueHash, value []byte) error {
	if len(value) == 0 || c.checkValue(value) != nil || sha256.Sum256(value) != hash {
		return fmt.Errorf("invalid QuePaxa value")
	}
	c.mu.RLock()
	existing, ok := c.values[hash]
	compacting := c.compactionValues != nil
	retained := false
	if compacting {
		_, retained = c.compactionValues[[32]byte(hash)]
	}
	c.mu.RUnlock()
	if ok {
		if !bytes.Equal(existing, value) {
			return fmt.Errorf("QuePaxa value hash collision")
		}
		if !compacting || retained {
			c.mu.Lock()
			c.rememberRecentStagedLocked(hash)
			c.mu.Unlock()
			return nil
		}
	}
	preencoded, release := qlog.EncodeEntryPooled(qlog.Entry{Hash: hash, Type: qlog.EntryProposal, Payload: value})
	defer release()
	valueCopy := append([]byte(nil), value...)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.diskWAL != nil && c.values[hash] == nil {
		if err := c.diskWAL.admit(c.wal, len(value), true, c.diskSealReservedLocked(hash)); err != nil {
			return err
		}
	}
	return c.stageValuePreencodedLocked(hash, valueCopy, preencoded)
}

func (c *Core) stageValueLocked(hash ValueHash, value []byte) error {
	preencoded, release := qlog.EncodeEntryPooled(qlog.Entry{Hash: hash, Type: qlog.EntryProposal, Payload: value})
	defer release()
	return c.stageValuePreencodedLocked(hash, append([]byte(nil), value...), preencoded)
}

func (c *Core) stageValuePreencodedLocked(hash ValueHash, valueCopy, preencoded []byte) error {
	c.rememberRecentStagedLocked(hash)
	if existing, ok := c.values[hash]; ok {
		if !bytes.Equal(existing, valueCopy) {
			return fmt.Errorf("QuePaxa value hash collision")
		}
		if c.compactionValues != nil {
			key := [32]byte(hash)
			if _, retained := c.compactionValues[key]; !retained {
				_, seq, err := c.wal.AppendPreencodedAtWithSeq(preencoded)
				if err != nil {
					return err
				}
				c.recordPendingValueSeqLocked(hash, seq)
				c.compactionValues[key] = struct{}{}
			}
		}
		return nil
	}
	_, seq, err := c.wal.AppendPreencodedAtWithSeq(preencoded)
	if err != nil {
		return err
	}
	c.recordPendingValueSeqLocked(hash, seq)
	c.values[hash] = valueCopy
	if c.compactionValues != nil {
		c.compactionValues[[32]byte(hash)] = struct{}{}
	}
	return nil
}

// StoreValue durably installs one content-addressed proposal value.
func (c *Core) StoreValue(hash ValueHash, value []byte) error {
	if c.localMode {
		return errLocalExternalMutation
	}
	return c.storeValue(hash, value)
}

func (c *Core) storeValue(hash ValueHash, value []byte) error {
	if err := c.stageValue(hash, value); err != nil {
		return err
	}
	c.mu.RLock()
	durable := c.isValueDurableLocked(hash)
	c.mu.RUnlock()
	if durable {
		return nil
	}
	if err := c.syncWriteDurable(context.Background()); err != nil {
		return err
	}
	c.mu.Lock()
	c.valueDurable[hash] = true
	delete(c.pendingValueSeq, hash)
	c.mu.Unlock()
	return nil
}

func (c *Core) Value(hash ValueHash) ([]byte, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	value, ok := c.values[hash]
	ok = ok && c.isValueDurableLocked(hash)
	return append([]byte(nil), value...), ok
}

// HydrateLocalValue returns a copy of a locally staged or decided value
// matching hash without fetching from remote peers.
func (c *Core) HydrateLocalValue(hash ValueHash) ([]byte, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if value, ok := c.values[hash]; ok && len(value) > 0 {
		return bytes.Clone(value), true
	}
	if slot, ok := c.byHash[hash]; ok {
		if decided, found, err := c.loadDecidedLocked(slot); err == nil && found && decided.Hash == hash && len(decided.Value) > 0 {
			return bytes.Clone(decided.Value), true
		}
	}
	return nil, false
}

func (c *Core) isValueDurableLocked(hash ValueHash) bool {
	if c.valueDurable[hash] {
		return true
	}
	if seq, pending := c.pendingValueSeq[hash]; pending && c.wal != nil && seq <= c.wal.SyncedSeq() {
		return true
	}
	return false
}

func (c *Core) recordPendingValueSeqLocked(hash ValueHash, seq uint64) {
	if seq == 0 {
		return
	}
	if c.pendingValueSeq == nil {
		c.pendingValueSeq = make(map[ValueHash]uint64)
	}
	if seq > c.pendingValueSeq[hash] {
		c.pendingValueSeq[hash] = seq
	}
}

func (c *Core) recordPendingDecisionSeqLocked(slot Slot, seq uint64) {
	if seq == 0 {
		return
	}
	if c.pendingDecisionSeq == nil {
		c.pendingDecisionSeq = make(map[Slot]uint64)
	}
	if seq > c.pendingDecisionSeq[slot] {
		c.pendingDecisionSeq[slot] = seq
	}
}

func (c *Core) stagedValue(hash ValueHash) ([]byte, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	value, ok := c.values[hash]
	return append([]byte(nil), value...), ok
}

func (c *Core) hydrateProposal(ctx context.Context, proposal *Proposal, sources ...NodeID) error {
	if proposal == nil || len(proposal.Value) != 0 {
		return nil
	}
	// Fetches can outlive hydration and the caller's reuse of proposal.
	hash := proposal.Hash
	if value, ok := c.stagedValue(hash); ok {
		proposal.Value = value
		return nil
	}
	transport := c.transport
	if transport == nil {
		return fmt.Errorf("value %x is unavailable", hash[:8])
	}
	type result struct {
		value []byte
	}
	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan result, len(sources))
	pending := 0
	seen := make(map[NodeID]struct{}, len(sources))
	for _, source := range sources {
		if source == c.nodeID {
			continue
		}
		if _, duplicate := seen[source]; duplicate {
			continue
		}
		seen[source] = struct{}{}
		pending++
		go func(source NodeID) {
			value, err := transport.FetchValue(fetchCtx, source, hash)
			if err != nil || sha256.Sum256(value) != hash {
				results <- result{}
				return
			}
			results <- result{value: value}
		}(source)
	}
	for range pending {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case result := <-results:
			if len(result.value) == 0 {
				continue
			}
			if err := c.storeValue(hash, result.value); err != nil {
				return err
			}
			proposal.Value = result.value
			return nil
		}
	}
	return fmt.Errorf("value %x is unavailable", hash[:8])
}

// ReadIndex returns a certified tip observed by a quorum. Writes are exposed
// only after a learner quorum has accepted their decision, so the two quorums
// intersect and a completed write cannot be missed.
func (c *Core) ReadIndex(ctx context.Context) (Slot, NodeID, error) {
	return c.readIndexFollowingMembership(ctx, "")
}

// ReadIndexExcluding verifies the current quorum without counting or contacting
// one voter. Recovery uses this before fencing that voter's authority.
func (c *Core) ReadIndexExcluding(ctx context.Context, excluded NodeID) (Slot, NodeID, error) {
	if excluded == c.nodeID {
		return 0, "", ErrQuorumUnavailable
	}
	if c.reconfigEnabled {
		c.RecoverFrozenMembership(ctx)
	}
	configID, members, changed, frozen, voter := c.readIndexState()
	if frozen || !voter {
		return 0, "", ErrQuorumUnavailable
	}
	if len(members) == 1 {
		return c.Tip(), c.nodeID, nil
	}
	transport := c.transport
	if transport == nil {
		return 0, "", fmt.Errorf("%w: read-index transport is unavailable", ErrQuorumUnavailable)
	}
	slot, id, _, _, err := c.readIndexRound(ctx, transport, configID, members, excluded, changed, false)
	return slot, id, err
}

// readIndexState binds a monotonic configuration ID to the signal that may
// invalidate it. Configuration members are immutable once installed.
func (c *Core) readIndexState() (uint, []Member, <-chan struct{}, bool, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	cluster := c.clusterForSlotLocked(c.tip + 1)
	return cluster.ConfigID, cluster.Members, c.tipChanged, c.reconfiguration != nil, !c.observer && c.voterForClusterLocked(cluster)
}

// retainedTerminalPending identifies the narrow state where the current
// certified roster contains this exact voter incarnation, but its activation
// terminal has not yet acquired the local durability marker. It never matches
// removed, replaced, learner, observer, or frozen membership.
func (c *Core) retainedTerminalPendingLocked(cluster Cluster) (Slot, bool) {
	if c.observer || c.reconfiguration != nil {
		return 0, false
	}
	exactMember := false
	for _, member := range cluster.Members {
		if member.ID != c.nodeID {
			continue
		}
		if member.WALIdentity == "" {
			exactMember = !c.learner
		} else {
			exactMember = member.WALIdentity == c.walIdentity
		}
		break
	}
	if !exactMember {
		return 0, false
	}
	for _, epoch := range c.configHistory {
		if epoch.start > 1 && sameCluster(epoch.cluster, cluster) && !c.epochTerminalDurableLocked(epoch) {
			return epoch.start - 1, true
		}
	}
	return 0, false
}

type configurationLag interface{ ConfigurationLag() bool }

// currentTransitionTerminalLocked returns the exact terminal that activated
// the current configuration. It is used only after an authenticated current
// roster peer reports that narrower configuration as unknown.
func (c *Core) currentTransitionTerminalLocked() (Slot, uint, bool) {
	cluster := c.clusterForSlotLocked(c.tip + 1)
	for index := len(c.configHistory) - 1; index >= 0; index-- {
		epoch := c.configHistory[index]
		if epoch.start > 1 && sameCluster(epoch.cluster, cluster) {
			return epoch.start - 1, cluster.ConfigID, true
		}
	}
	return 0, cluster.ConfigID, false
}

type readIndexResult struct {
	tip Slot
	id  NodeID
	err error
}

// readIndexRound collects one complete quorum round from one immutable roster.
// A transition return discards every response from this round; it never mixes
// evidence across configurations or counts quorum while membership is frozen.
func (c *Core) readIndexRound(ctx context.Context, transport Transport, configID uint, members []Member, excluded NodeID, changed <-chan struct{}, followMembership bool) (Slot, NodeID, bool, bool, error) {
	grouped := followMembership && excluded == ""
	if grouped {
		if batch, done := c.readRounds.enter(ctx); batch != nil {
			select {
			case <-done:
				return 0, "", false, false, ctx.Err()
			case <-batch.done:
			}
			if err := ctx.Err(); err != nil {
				return 0, "", false, false, err
			}
			current, _, changedNow, frozen, voter := c.readIndexState()
			if current != configID || frozen || !voter {
				return 0, "", true, false, nil
			}
			if batch.ok && batch.configID == configID {
				return batch.tip, batch.source, false, false, nil
			}
			// Never inherit another caller's cancellation or recovery path.
			// Perform our own round, without joining another pending batch.
			changed = changedNow
			grouped = false
		}
	}
	return c.collectReadIndexRound(ctx, transport, configID, members, excluded, changed, followMembership, grouped)
}

func (c *Core) collectReadIndexRound(ctx context.Context, transport Transport, configID uint, members []Member, excluded NodeID, changed <-chan struct{}, followMembership, grouped bool) (tip Slot, source NodeID, transition, lagging bool, err error) {
	results := make(chan readIndexResult, len(members))
	observed := make([]readIndexResult, 0, len(members))
	if grouped {
		// Seal before observing any tip or calling into the context again:
		// WithCancel can invoke a custom Done method that reenters ReadIndex.
		batch := c.readRounds.seal()
		defer func() {
			if batch != nil {
				batch.configID, batch.tip, batch.source = configID, tip, source
				batch.ok = err == nil && !transition && !lagging && source != ""
				close(batch.done)
			}
			c.readRounds.finish()
		}()
	}
	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Only fixed three-voter rounds need a single remote success. A hint
	// changes send order only; every counted response belongs to this round.
	prefer := followMembership && excluded == "" && !c.reconfigEnabled && !c.learner && len(members) == 3
	var standby NodeID
	if prefer {
		standby = c.readStandby(ctx, configID, members)
	}
	send := func(id NodeID) {
		tip, err := transport.ReadTip(readCtx, id)
		results <- readIndexResult{tip: tip, id: id, err: err}
	}
	for _, member := range members {
		if member.ID == excluded {
			results <- readIndexResult{id: member.ID, err: ErrQuorumUnavailable}
			continue
		}
		if member.ID == c.nodeID {
			results <- readIndexResult{tip: c.Tip(), id: c.nodeID}
			continue
		}
		if member.ID != standby {
			go send(member.ID)
		}
	}
	var hedge <-chan time.Time
	if standby != "" {
		timer := time.NewTimer(readPeerHedge)
		defer timer.Stop()
		hedge = timer.C
	}
	fallback := func() {
		if hedge != nil {
			hedge = nil
			if readCtx.Err() == nil {
				go send(standby)
			}
		}
	}
	cluster := Cluster{ConfigID: configID, Members: members}
	var best readIndexResult
	successes := 0
	lagSeen := false
	logFailure := func(reason string) {
		log.Printf("read-index failed reason=%s node_hash=%x excluded_hash=%x requested_config=%d current_config=%d required=%d actual=%d completed=%d participants=%d context_done=%t", reason, sha256.Sum256([]byte(c.nodeID)), sha256.Sum256([]byte(excluded)), configID, c.ConfigID(), cluster.QuorumSize(), successes, len(observed), len(members), ctx.Err() != nil)
		for _, item := range observed {
			phase := "none"
			var diagnostic interface{ RPCPhase() string }
			if errors.As(item.err, &diagnostic) {
				phase = diagnostic.RPCPhase()
			}
			log.Printf("read-index participant node_hash=%x peer_hash=%x requested_config=%d excluded=%t success=%t tip=%d error_type=%T quorum_unavailable=%t canceled=%t deadline=%t rpc_phase=%s", sha256.Sum256([]byte(c.nodeID)), sha256.Sum256([]byte(item.id)), configID, item.id == excluded, item.err == nil, item.tip, item.err, errors.Is(item.err, ErrQuorumUnavailable), errors.Is(item.err, context.Canceled), errors.Is(item.err, context.DeadlineExceeded), phase)
		}
		for _, member := range members {
			if !slices.ContainsFunc(observed, func(item readIndexResult) bool { return item.id == member.ID }) {
				log.Printf("read-index participant node_hash=%x peer_hash=%x requested_config=%d pending=true excluded=%t", sha256.Sum256([]byte(c.nodeID)), sha256.Sum256([]byte(member.ID)), configID, member.ID == excluded)
			}
		}
	}
	for responses := 0; responses < len(members); {
		select {
		case <-hedge:
			fallback()
		case <-ctx.Done():
			logFailure("context")
			return 0, "", false, false, ctx.Err()
		case <-changed:
			current, _, nextChanged, frozen, voter := c.readIndexState()
			if followMembership && (frozen || current > configID) {
				return 0, "", true, false, nil
			}
			if frozen || current != configID || !voter {
				logFailure("membership-not-installed")
				return 0, "", false, false, ErrQuorumUnavailable
			}
			changed = nextChanged
		case item := <-results:
			responses++
			observed = append(observed, item)
			current, _, nextChanged, frozen, voter := c.readIndexState()
			if followMembership && (frozen || current > configID) {
				return 0, "", true, false, nil
			}
			if frozen || current != configID || !voter {
				logFailure("membership-not-installed")
				return 0, "", false, false, ErrQuorumUnavailable
			}
			changed = nextChanged
			if item.err != nil {
				fallback()
			}
			if followMembership {
				var lag configurationLag
				if errors.As(item.err, &lag) && lag.ConfigurationLag() {
					lagSeen = true
					continue
				}
			}
			if item.err != nil {
				continue
			}
			successes++
			if item.tip > best.tip || best.id == "" {
				best = item
			}
			if successes == cluster.QuorumSize() {
				if prefer {
					c.rememberReadPeer(configID, observed)
				}
				return best.tip, best.id, false, false, nil
			}
		}
	}
	logFailure("results-exhausted")
	if followMembership && lagSeen {
		return 0, "", true, true, nil
	}
	return 0, "", false, false, ErrQuorumUnavailable
}

func (c *Core) readIndexFollowingMembership(ctx context.Context, excluded NodeID) (Slot, NodeID, error) {
	var frozenWait context.Context
	var durabilityAttempted uint
	var redeliveryAttempted uint
	for {
		if excluded == c.nodeID {
			return 0, "", ErrQuorumUnavailable
		}
		if c.reconfigEnabled {
			c.RecoverFrozenMembership(ctx)
		}
		configID, members, changed, frozen, voter := c.readIndexState()
		if frozen {
			if frozenWait == nil {
				if ctx.Done() == nil {
					log.Printf("read-index refused node_hash=%x excluded_hash=%x current_config=%d voter=%t observer=%t frozen=true cancellable=false", sha256.Sum256([]byte(c.nodeID)), sha256.Sum256([]byte(excluded)), configID, voter, c.observer)
					return 0, "", ErrQuorumUnavailable
				}
				frozenWait = ctx
				if _, bounded := ctx.Deadline(); !bounded {
					boundedWait, cancel := context.WithTimeout(ctx, readIndexMembershipWait)
					defer cancel()
					frozenWait = boundedWait
				}
			}
			select {
			case <-frozenWait.Done():
				if err := ctx.Err(); err != nil {
					return 0, "", err
				}
				return 0, "", ErrQuorumUnavailable
			case <-changed:
				continue
			}
		}
		if !voter {
			c.mu.RLock()
			current := c.clusterForSlotLocked(c.tip + 1)
			currentConfigID := current.ConfigID
			currentFrozen := c.reconfiguration != nil
			currentVoter := !c.observer && c.voterForClusterLocked(current)
			pendingTerminal, activationPending := c.retainedTerminalPendingLocked(current)
			c.mu.RUnlock()
			if currentConfigID != configID || currentFrozen || currentVoter {
				continue
			}
			if activationPending && durabilityAttempted != configID {
				durabilityAttempted = configID
				if ctx.Done() == nil {
					return 0, "", ErrQuorumUnavailable
				}
				activationCtx := ctx
				cancel := func() {}
				if _, bounded := ctx.Deadline(); !bounded {
					activationCtx, cancel = context.WithTimeout(ctx, readIndexMembershipWait)
				}
				err := c.EnsureDurableThrough(activationCtx, pendingTerminal)
				activationErr := activationCtx.Err()
				cancel()
				if cErr := ctx.Err(); cErr != nil {
					return 0, "", cErr
				}
				if err != nil {
					if errors.Is(activationErr, context.DeadlineExceeded) {
						return 0, "", ErrQuorumUnavailable
					}
					return 0, "", err
				}
				continue
			}
			log.Printf("read-index refused node_hash=%x excluded_hash=%x current_config=%d voter=false observer=%t frozen=false", sha256.Sum256([]byte(c.nodeID)), sha256.Sum256([]byte(excluded)), configID, c.observer)
			return 0, "", ErrQuorumUnavailable
		}
		if len(members) == 1 {
			return c.Tip(), c.nodeID, nil
		}
		transport := c.transport
		if transport == nil {
			return 0, "", fmt.Errorf("%w: read-index transport is unavailable", ErrQuorumUnavailable)
		}
		slot, id, transition, lag, err := c.readIndexRound(ctx, transport, configID, members, excluded, changed, true)
		if lag {
			if redeliveryAttempted == configID {
				return 0, "", ErrQuorumUnavailable
			}
			redeliveryAttempted = configID
			c.mu.RLock()
			terminal, currentConfigID, hasTerminal := c.currentTransitionTerminalLocked()
			currentFrozen := c.reconfiguration != nil
			c.mu.RUnlock()
			if !hasTerminal || currentConfigID != configID || currentFrozen {
				continue
			}
			if ctx.Done() == nil {
				return 0, "", ErrQuorumUnavailable
			}
			redeliveryCtx := ctx
			cancel := func() {}
			if _, bounded := ctx.Deadline(); !bounded {
				redeliveryCtx, cancel = context.WithTimeout(ctx, readIndexMembershipWait)
			}
			_, err := c.CompleteDecision(redeliveryCtx, terminal)
			redeliveryErr := redeliveryCtx.Err()
			cancel()
			if cErr := ctx.Err(); cErr != nil {
				return 0, "", cErr
			}
			if err != nil {
				if errors.Is(redeliveryErr, context.DeadlineExceeded) {
					return 0, "", ErrQuorumUnavailable
				}
				return 0, "", err
			}
			continue
		}
		if transition {
			continue
		}
		return slot, id, err
	}
}

func proposalResult(decision Decision) (Slot, []Receipt, error) {
	receipts := make([]Receipt, 0, len(decision.Summaries))
	for _, summary := range decision.Summaries {
		receipts = append(receipts, Receipt{Slot: decision.Slot, Hash: decision.Proposal.Hash, NodeID: summary.RecorderID, Accepted: true})
	}
	return decision.Slot, receipts, nil
}

func (c *Core) decisionByValue(hash ValueHash, value []byte) (Decision, bool) {
	c.mu.RLock()
	slot, ok := c.byHash[hash]
	decided := c.decided[slot]
	c.mu.RUnlock()
	if !ok || !bytes.Equal(decided.Value, value) {
		return Decision{}, false
	}
	decision, err := decodeDecision(decided.Certificate)
	decision.Proposal.Value = append([]byte(nil), decided.Value...)
	return decision, err == nil
}

func (c *Core) reserveSlot(hash ValueHash, size int) (Slot, bool, error) {
	c.slotMu.Lock()
	defer c.slotMu.Unlock()
	if c.diskWAL != nil {
		c.mu.Lock()
		defer c.mu.Unlock()
		b := c.diskWAL
		stage := c.values[hash] == nil
		if err := b.admit(c.wal, size, stage, c.diskSealReservedLocked(hash)); err != nil {
			return 0, false, err
		}
		slot, reused := c.reserveSlotLocked()
		if _, recorded := b.pending[slot]; !recorded {
			res := b.reserve(slot, size, 0)
			if stage {
				res.stage = b.header + int64(size)
			}
			b.pending[slot] = res
		}
		return slot, reused, nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	slot, reused := c.reserveSlotLocked()
	return slot, reused, nil
}

func (c *Core) reserveSlotLocked() (Slot, bool) {
	for len(c.vacant) > 0 {
		slot := c.vacant[0]
		if slot > c.floor {
			if !c.isDecidedLocked(slot) {
				c.vacant = c.vacant[1:]
				return slot, true
			}
		}
		c.vacant = c.vacant[1:]
	}
	next := c.tip + 1
	if floorNext := c.floor + 1; next < floorNext {
		next = floorNext
	}
	if c.nextSlot < next {
		c.nextSlot = next
	}
	slot := c.nextSlot
	c.nextSlot++
	return slot, false
}

func leaderEpoch(slot Slot) uint64 {
	if slot == 0 {
		return 0
	}
	return uint64((slot - 1) / leaderEpochSize)
}

func leaderEpochFirst(epoch uint64) Slot {
	return Slot(epoch)*leaderEpochSize + 1
}

func (c *Core) explorationEpochs() uint64 {
	return uint64(2*len(c.config.Members) + 1)
}

func (c *Core) isLeaderScheduleSlot(slot Slot) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.isLeaderScheduleSlotLocked(slot)
}

func (c *Core) isLeaderScheduleSlotLocked(slot Slot) bool {
	if c.reconfigEnabled {
		start := c.configEpochStartLocked(slot)
		cluster := c.clusterForSlotLocked(slot)
		epoch := uint64((slot - start) / leaderEpochSize)
		return epoch+1 >= uint64(2*len(cluster.Members)+1) && slot == start+Slot(epoch)*leaderEpochSize
	}
	epoch := leaderEpoch(slot)
	return epoch+1 >= c.explorationEpochs() && slot == leaderEpochFirst(epoch)
}

func rotateMembers(members []Member, first int) []NodeID {
	order := make([]NodeID, 0, len(members))
	for offset := range members {
		order = append(order, members[(first+offset)%len(members)].ID)
	}
	return order
}

func (c *Core) validateLeaderSchedule(order []NodeID) bool {
	if len(order) != len(c.config.Members) {
		return false
	}
	members := c.config.MemberSet()
	seen := make(map[NodeID]struct{}, len(order))
	for _, id := range order {
		if _, ok := members[id]; !ok {
			return false
		}
		if _, duplicate := seen[id]; duplicate {
			return false
		}
		seen[id] = struct{}{}
	}
	return true
}

func (c *Core) leaderOrderLocked(slot Slot) ([]NodeID, error) {
	if c.reconfigEnabled {
		cluster := c.clusterForSlotLocked(slot)
		start := c.configEpochStartLocked(slot)
		epoch := uint64((slot - start) / leaderEpochSize)
		exploration := uint64(2*len(cluster.Members) + 1)
		if epoch < exploration {
			return rotateMembers(cluster.Members, int(epoch%uint64(len(cluster.Members)))), nil
		}
		controlSlot := start + Slot(epoch-1)*leaderEpochSize
		if order, ok := c.coldLeaderSchedules[controlSlot]; ok {
			return append([]NodeID(nil), order...), nil
		}
		decision, ok, err := c.loadDecidedLocked(controlSlot)
		if err != nil {
			return nil, err
		}
		if !ok {
			key := c.leaderEpochKeyLocked(slot)
			if controlSlot <= c.floor && key == c.baseLeaderEpoch && validateLeaderSchedule(cluster, c.baseLeaderOrder) {
				return append([]NodeID(nil), c.baseLeaderOrder...), nil
			}
			if controlSlot <= c.floor && key == c.baseFollowingEpoch && validateLeaderSchedule(cluster, c.baseFollowingOrder) {
				return append([]NodeID(nil), c.baseFollowingOrder...), nil
			}
			return nil, fmt.Errorf("leader schedule unavailable for generation epoch %d", epoch)
		}
		order, scheduled, err := DecodeLeaderSchedule(decision.Value)
		if err != nil || !scheduled || !validateLeaderSchedule(cluster, order) {
			return nil, fmt.Errorf("invalid generation leader schedule")
		}
		return order, nil
	}
	epoch := leaderEpoch(slot)
	if epoch < c.explorationEpochs() {
		return rotateMembers(c.config.Members, int(epoch%uint64(len(c.config.Members)))), nil
	}
	controlSlot := leaderEpochFirst(epoch - 1)
	if order, ok := c.coldLeaderSchedules[controlSlot]; ok {
		return append([]NodeID(nil), order...), nil
	}
	decision, ok, err := c.loadDecidedLocked(controlSlot)
	if err != nil {
		return nil, err
	}
	if !ok {
		if epoch == c.baseLeaderEpoch && len(c.baseLeaderOrder) != 0 {
			return append([]NodeID(nil), c.baseLeaderOrder...), nil
		}
		if epoch == c.baseFollowingEpoch && len(c.baseFollowingOrder) != 0 {
			return append([]NodeID(nil), c.baseFollowingOrder...), nil
		}
		return nil, fmt.Errorf("leader schedule unavailable for epoch %d", epoch)
	}
	order, schedule, err := DecodeLeaderSchedule(decision.Value)
	if err != nil || !schedule || !c.validateLeaderSchedule(order) {
		return nil, fmt.Errorf("invalid leader schedule for epoch %d", epoch)
	}
	return order, nil
}

func (c *Core) configEpochStartLocked(slot Slot) Slot {
	start := Slot(1)
	for _, epoch := range c.configHistory {
		if epoch.start > slot {
			break
		}
		start = epoch.start
	}
	return start
}

func validateLeaderSchedule(cluster Cluster, order []NodeID) bool {
	if len(order) != len(cluster.Members) {
		return false
	}
	members := cluster.MemberSet()
	seen := make(map[NodeID]struct{}, len(order))
	for _, id := range order {
		if _, ok := members[id]; !ok {
			return false
		}
		if _, duplicate := seen[id]; duplicate {
			return false
		}
		seen[id] = struct{}{}
	}
	return true
}

// checkpointEpochLocked uses the configuration active immediately after the
// checkpoint, whose leader epochs restart at its activation slot.
func (c *Core) checkpointEpochLocked(index Slot) (uint64, Slot, uint64) {
	start := Slot(1)
	cluster := *c.config
	if c.reconfigEnabled {
		start = c.configEpochStartLocked(index + 1)
		cluster = c.clusterForSlotLocked(index + 1)
	}
	return uint64((index + 1 - start) / leaderEpochSize), start, uint64(2*len(cluster.Members) + 1)
}

func (c *Core) validateCheckpointLeaderOrders(index Slot, next, following []NodeID) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.validateCheckpointLeaderOrdersLocked(index, next, following)
}

// validateCheckpointLeaderOrdersLocked validates the same historical schedule
// for callers that already hold c.mu. Keeping this separate avoids recursive
// RWMutex reads, which can deadlock when a writer queues between acquisitions.
func (c *Core) validateCheckpointLeaderOrdersLocked(index Slot, next, following []NodeID) bool {
	cluster := c.clusterForSlotLocked(index + 1)
	if !validateLeaderSchedule(cluster, next) {
		return false
	}
	epoch, start, exploration := c.checkpointEpochLocked(index)
	if epoch+1 >= exploration && start+Slot(epoch)*leaderEpochSize <= index {
		return validateLeaderSchedule(cluster, following)
	}
	return len(following) == 0
}

func (c *Core) checkpointLeaderOrdersLocked(index Slot) ([]NodeID, []NodeID, error) {
	next, err := c.leaderOrderLocked(index + 1)
	if err != nil {
		return nil, nil, err
	}
	epoch, start, exploration := c.checkpointEpochLocked(index)
	if epoch+1 < exploration || start+Slot(epoch)*leaderEpochSize > index {
		return next, nil, nil
	}
	following, err := c.leaderOrderLocked(start + Slot(epoch+1)*leaderEpochSize)
	return next, following, err
}

func (c *Core) CheckpointLeaderOrders(index Slot) ([]NodeID, []NodeID, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.checkpointLeaderOrdersLocked(index)
}

func (c *Core) LeaderOrder(slot Slot) ([]NodeID, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.leaderOrderLocked(slot)
}

// ProposerOrder returns the agreed proposer preference for the next undecided slot.
func (c *Core) ProposerOrder() []NodeID {
	c.mu.RLock()
	defer c.mu.RUnlock()
	order, err := c.leaderOrderLocked(c.tip + 1)
	if err != nil {
		if c.reconfigEnabled {
			return rotateMembers(c.clusterForSlotLocked(c.tip+1).Members, 0)
		}
		return rotateMembers(c.config.Members, 0)
	}
	return order
}

func (c *Core) waitLeaderSchedule(ctx context.Context, slot Slot) error {
	if c.reconfigEnabled {
		c.mu.RLock()
		start := c.configEpochStartLocked(slot)
		exploration := uint64(2*len(c.clusterForSlotLocked(slot).Members) + 1)
		c.mu.RUnlock()
		epoch := uint64((slot - start) / leaderEpochSize)
		if epoch < exploration {
			return nil
		}
		return c.WaitTip(ctx, start+Slot(epoch-1)*leaderEpochSize)
	}
	epoch := leaderEpoch(slot)
	if epoch < c.explorationEpochs() {
		return nil
	}
	return c.WaitTip(ctx, leaderEpochFirst(epoch-1))
}

func (c *Core) markEpochStarted(slot Slot) {
	c.mu.Lock()
	epoch := c.leaderEpochKeyLocked(slot)
	if _, ok := c.epochStart[epoch]; !ok {
		c.epochStart[epoch] = c.now()
	}
	c.mu.Unlock()
}

func (c *Core) calculateLeaderSchedule(slot Slot) ([]NodeID, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	order, err := c.leaderOrderLocked(slot)
	if err != nil {
		return nil, err
	}
	position := make(map[NodeID]int, len(order))
	for i, id := range order {
		position[id] = i
	}
	sort.SliceStable(order, func(i, j int) bool {
		left, leftOK := c.timings[order[i]]
		right, rightOK := c.timings[order[j]]
		if !leftOK || !rightOK || left.samples == 0 || right.samples == 0 {
			return position[order[i]] < position[order[j]]
		}
		if left.average == right.average {
			return position[order[i]] < position[order[j]]
		}
		return left.average < right.average
	})
	if preferred := c.unanimousProposerLocked(slot); preferred != "" {
		for i, id := range order {
			if id == preferred {
				copy(order[1:i+1], order[:i])
				order[0] = id
				break
			}
		}
	}
	return order, nil
}

// Only bias the proposed schedule, never the active order. Use the previous
// complete fixed-membership epoch's installed certificates, excluding its
// schedule slot. Missing hot history falls back to EWMA without WAL reads.
func (c *Core) unanimousProposerLocked(slot Slot) NodeID {
	if c.localMode || c.reconfigEnabled || len(c.config.Members) < 2 ||
		slot <= leaderEpochSize || !c.isLeaderScheduleSlotLocked(slot) || c.tip != slot-1 {
		return ""
	}
	first := slot - leaderEpochSize
	if c.isLeaderScheduleSlotLocked(first) {
		first++
	}
	var preferred NodeID
	for i := first; i < slot; i++ {
		value, ok := c.decided[i]
		if !ok {
			return ""
		}
		d, err := decodeDecision(value.Certificate)
		if err != nil || d.ConfigID != c.config.ConfigID || d.Slot != i || d.Proposal.Hash != value.Hash {
			return ""
		}
		id := d.Proposal.ProposerID
		if id == "" || (preferred != "" && preferred != id) {
			return ""
		}
		preferred = id
	}
	return preferred
}

func (c *Core) releaseSlot(slot Slot) {
	if slot == 0 {
		return
	}
	c.slotMu.Lock()
	defer c.slotMu.Unlock()
	if c.diskWAL != nil {
		c.mu.Lock()
		if _, recorded := c.recorders[slot]; !recorded && !c.isDecidedLocked(slot) {
			delete(c.diskWAL.pending, slot)
		}
		c.mu.Unlock()
	}
	c.mu.RLock()
	compacted := slot <= c.floor
	decided := c.isDecidedLocked(slot)
	c.mu.RUnlock()
	if compacted || decided {
		return
	}
	index := sort.Search(len(c.vacant), func(i int) bool { return c.vacant[i] >= slot })
	if index < len(c.vacant) && c.vacant[index] == slot {
		return
	}
	c.vacant = append(c.vacant, 0)
	copy(c.vacant[index+1:], c.vacant[index:])
	c.vacant[index] = slot
}

func (c *Core) runSlot(ctx context.Context, slot Slot, value []byte, allowLeaderFastPath bool) (Decision, error) {
	leaderOrder, err := c.LeaderOrder(slot)
	if err != nil {
		return Decision{}, err
	}
	leader := leaderOrder[0]
	proposal := newProposal(highestPriority, c.nodeID, value)
	step := Step(4)
	localRecordAttempts := 0
	for {
		if decided, ok := c.decision(slot); ok {
			decision, err := decodeDecision(decided.Certificate)
			decision.Proposal.Value = append([]byte(nil), decided.Value...)
			return decision, err
		}
		if c.localMode {
			if err := c.validateLocalPendingISR(slot); err != nil {
				return Decision{}, err
			}
		}

		candidate := proposal
		if step%4 == 0 && (step > 4 || c.nodeID != leader || !allowLeaderFastPath) {
			priority, err := c.priority()
			if err != nil {
				return Decision{}, err
			}
			candidate.Priority = priority
		}
		cluster := *c.config
		if c.reconfigEnabled {
			cluster = c.clusterForSlot(slot)
		}
		requests := make(map[NodeID]RecordRequest, len(cluster.Members))
		configID, reconfigurationID := c.reconfigurationRequest(slot, cluster)
		if control, ok, _ := decodeReconfiguration(candidate.Value); ok && !control.Terminal && c.reconfigEnabled {
			c.mu.RLock()
			frozen := c.reconfiguration != nil
			c.mu.RUnlock()
			if !frozen {
				reconfigurationID = sha256.Sum256(candidate.Value)
			}
		}
		for _, member := range cluster.Members {
			requests[member.ID] = RecordRequest{Slot: slot, Step: step, ConfigID: configID, ReconfigurationID: reconfigurationID, Proposal: candidate}
		}

		if c.localMode {
			if !c.takeLocalRecordAttempt(&localRecordAttempts) {
				return Decision{}, fmt.Errorf("local QuePaxa record attempt limit exceeded at slot %d", slot)
			}
		}
		var phaseStarted time.Time
		if phaseDiagnosticsEnabled {
			phaseStarted = time.Now()
		}
		summaries, err := c.recordQuorum(ctx, requests)
		if phaseDiagnosticsEnabled {
			observePhase(step, time.Since(phaseStarted), err)
		}
		if err != nil {
			return Decision{}, err
		}
		sort.Slice(summaries, func(i, j int) bool { return summaries[i].RecorderID < summaries[j].RecorderID })

		allCurrent := true
		for _, summary := range summaries {
			if summary.Step != step {
				allCurrent = false
				break
			}
		}
		if !allCurrent {
			var caught *Summary
			for i := range summaries {
				if summaries[i].Step > step && (caught == nil || summaries[i].Step > caught.Step) {
					caught = &summaries[i]
				}
			}
			if caught == nil || caught.FirstCurrent == nil {
				return Decision{}, fmt.Errorf("invalid QuePaxa catch-up at slot %d step %d", slot, step)
			}
			step, proposal = caught.Step, *cloneProposal(caught.FirstCurrent)
			if err := c.hydrateProposal(ctx, &proposal, caught.RecorderID); err != nil {
				return Decision{}, err
			}
			continue
		}

		switch step % 4 {
		case 0:
			fast := step == 4
			var first *Proposal
			for _, summary := range summaries {
				if summary.FirstCurrent == nil || summary.FirstCurrent.Priority != highestPriority {
					fast = false
				}
				if first == nil {
					first = summary.FirstCurrent
				} else if fast && !sameProposal(first, summary.FirstCurrent) {
					return Decision{}, fmt.Errorf("multiple highest-priority proposals at slot %d", slot)
				}
			}
			if fast {
				proposal = *cloneProposal(first)
				if err := c.hydrateProposal(ctx, &proposal, summarySources(summaries)...); err != nil {
					return Decision{}, err
				}
				if phaseDiagnosticsEnabled {
					observeDecision(step)
				}
				return Decision{Slot: slot, Step: step, Proposal: proposal, Summaries: summaries}, nil
			}
			best := maxFirst(summaries)
			if best == nil {
				return Decision{}, fmt.Errorf("empty QuePaxa proposal set at slot %d step %d", slot, step)
			}
			proposal = *best
			if err := c.hydrateProposal(ctx, &proposal, summarySources(summaries)...); err != nil {
				return Decision{}, err
			}
		case 1:
			// Algorithm 4 has no phase-specific action.
		case 2:
			if sameProposal(&proposal, maxPrior(summaries)) {
				if phaseDiagnosticsEnabled {
					observeDecision(step)
				}
				return Decision{Slot: slot, Step: step, Proposal: proposal, Summaries: summaries}, nil
			}
		case 3:
			best := maxPrior(summaries)
			if best == nil {
				return Decision{}, fmt.Errorf("empty QuePaxa common set at slot %d step %d", slot, step)
			}
			proposal = *best
			if err := c.hydrateProposal(ctx, &proposal, summarySources(summaries)...); err != nil {
				return Decision{}, err
			}
		}
		step++
		if step < 4 {
			return Decision{}, fmt.Errorf("QuePaxa logical step overflow")
		}
	}
}

func summarySources(summaries []Summary) []NodeID {
	sources := make([]NodeID, len(summaries))
	for i := range summaries {
		sources[i] = summaries[i].RecorderID
	}
	return sources
}

func maxFirst(summaries []Summary) *Proposal {
	var best *Proposal
	for _, summary := range summaries {
		best = maxProposal(best, summary.FirstCurrent)
	}
	return best
}

func maxPrior(summaries []Summary) *Proposal {
	var best *Proposal
	for _, summary := range summaries {
		best = maxProposal(best, summary.AggregatePrior)
	}
	return best
}

func (c *Core) recordQuorum(ctx context.Context, requests map[NodeID]RecordRequest) ([]Summary, error) {
	if c.localMode {
		if len(requests) != 1 {
			return nil, ErrQuorumUnavailable
		}
		request, ok := requests[c.nodeID]
		if !ok {
			return nil, ErrQuorumUnavailable
		}
		// Finish the owned receipt before observing request cancellation.
		summary, err := c.recordLocalOwned(context.WithoutCancel(ctx), request)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrQuorumUnavailable, err)
		}
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrQuorumUnavailable, err)
		}
		return []Summary{summary}, nil
	}
	type result struct {
		id      NodeID
		summary Summary
		err     error
	}
	results := make(chan result, len(requests))
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	for nodeID, request := range requests {
		go func(nodeID NodeID, request RecordRequest) {
			var summary Summary
			var err error
			if nodeID == c.nodeID {
				summary, err = c.Record(callCtx, request)
			} else if c.transport == nil {
				err = fmt.Errorf("no transport for %s", nodeID)
			} else {
				summary, err = c.transport.SendRecord(callCtx, nodeID, request)
			}
			results <- result{id: nodeID, summary: summary, err: err}
		}(nodeID, request)
	}

	cluster := *c.config
	if c.reconfigEnabled {
		cluster = c.clusterForSlot(nextRequestSlot(requests))
	}
	quorum := cluster.QuorumSize()
	summaries := make([]Summary, 0, quorum)
	_, localPending := requests[c.nodeID]
	var firstErr error
	for completed := 0; completed < len(requests); completed++ {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case result := <-results:
			if result.id == c.nodeID {
				localPending = false
			}
			if request := requests[result.id]; result.err == nil && request.ReconfigurationID != (ValueHash{}) && result.summary.ReconfigurationID != request.ReconfigurationID {
				result.err = fmt.Errorf("recorder %s returned a mismatched reconfiguration ID", result.id)
			}
			if result.err == nil {
				summaries = append(summaries, result.summary)
				if len(summaries) == quorum {
					return summaries, nil
				}
			} else if firstErr == nil {
				firstErr = result.err
			}
		}
		remaining := len(requests) - completed - 1
		// Do not release a failed proposal's slot while our own Record may
		// still append or sync its receipt. Caller cancellation still wins.
		if !localPending && len(summaries)+remaining < quorum {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			break
		}
	}
	if firstErr != nil {
		return nil, fmt.Errorf("%w: %w", ErrQuorumUnavailable, firstErr)
	}
	return nil, ErrQuorumUnavailable
}

func nextRequestSlot(requests map[NodeID]RecordRequest) Slot {
	for _, request := range requests {
		return request.Slot
	}
	return 0
}

// Record durably applies the paper's Algorithm 3 before replying. Explicit
// Local cores reserve recorder writes for the owner-held local proposal path.
func (c *Core) Record(ctx context.Context, request RecordRequest) (Summary, error) {
	if c.localMode {
		return Summary{}, errLocalExternalMutation
	}
	return c.record(ctx, request)
}

// recordLocalOwned is the only explicit-Local recorder path. The caller holds
// localExecutionOwner; the slot lock then makes validation, staging, and the
// receipt append one indivisible Local mutation.
func (c *Core) recordLocalOwned(ctx context.Context, request RecordRequest) (Summary, error) {
	if !c.localMode || c.observer || c.reconfigEnabled {
		return Summary{}, ErrQuorumUnavailable
	}
	if len(c.localExecutionOwner) == 0 {
		return Summary{}, errLocalExternalMutation
	}
	if request.Slot == 0 || request.Step < 4 {
		return Summary{}, fmt.Errorf("invalid QuePaxa slot or step")
	}
	c.pinValue(request.Proposal.Hash)
	defer c.unpinValue(request.Proposal.Hash)
	lock := &c.recordLocks[uint64(request.Slot)%uint64(len(c.recordLocks))]
	lock.Lock()
	defer lock.Unlock()
	if err := c.rejectCompacted(request.Slot); err != nil {
		return Summary{}, err
	}
	if len(request.Proposal.Value) != 0 && (len(request.Proposal.Value) > MaxReplicatedValueBytes || sha256.Sum256(request.Proposal.Value) != request.Proposal.Hash) {
		return Summary{}, fmt.Errorf("invalid QuePaxa value")
	}
	if _, control, err := decodeReconfiguration(request.Proposal.Value); err != nil {
		return Summary{}, err
	} else if control {
		return Summary{}, fmt.Errorf("reconfiguration control is disabled")
	}
	if err := c.validateCheckpointValue(ctx, request.Proposal.Hash); err != nil {
		return Summary{}, err
	}
	c.mu.Lock()
	if err := c.compactedErrorLocked(request.Slot); err != nil {
		c.mu.Unlock()
		return Summary{}, err
	}
	state := c.recorders[request.Slot]
	if err := c.validateLocalISRLocked(request.Slot, state, nil); err != nil {
		c.mu.Unlock()
		return Summary{}, err
	}
	decided, ok, loadErr := c.loadDecidedLocked(request.Slot)
	if loadErr != nil {
		c.mu.Unlock()
		return Summary{}, loadErr
	}
	if ok {
		if !c.isDurableLocked(request.Slot) && !c.isLoggedLocked(request.Slot) {
			if err := c.appendDecision(decided); err != nil {
				c.mu.Unlock()
				return Summary{}, err
			}
			c.markDecisionLoggedLocked(request.Slot)
		}
		decision, err := decodeDecision(decided.Certificate)
		if err != nil {
			c.mu.Unlock()
			return Summary{}, err
		}
		decision.Proposal.Value = append([]byte(nil), decided.Value...)
		step := max(decision.Step, request.Step)
		summary := Summary{RecorderID: c.nodeID, Step: step, FirstCurrent: cloneProposal(&decision.Proposal), AggregatePrior: cloneProposal(&decision.Proposal)}
		needsSync := !c.isDurableLocked(request.Slot)
		c.mu.Unlock()
		if needsSync {
			if err := c.commits.Sync(ctx); err != nil {
				return Summary{}, err
			}
			c.mu.Lock()
			if request.Slot > c.durableThrough {
				c.durable[request.Slot] = true
			}
			c.valueDurable[decided.Hash] = true
			c.advanceDurableThroughLocked()
			c.evictColdDecisionsLocked()
			c.mu.Unlock()
		}
		return summary, nil
	}
	known := sameProposal(state.FirstCurrent, &request.Proposal) || sameProposal(state.AggregateCurrent, &request.Proposal) || sameProposal(state.AggregatePrior, &request.Proposal)
	value := request.Proposal.Value
	if len(value) == 0 {
		value = c.values[request.Proposal.Hash]
	}
	if len(value) == 0 {
		c.mu.Unlock()
		return Summary{}, fmt.Errorf("proposal value is unavailable")
	}
	if sha256.Sum256(value) != request.Proposal.Hash {
		c.mu.Unlock()
		return Summary{}, fmt.Errorf("proposal hash mismatch")
	}
	if !known && len(request.Proposal.Value) == 0 && c.values[request.Proposal.Hash] == nil {
		c.mu.Unlock()
		return Summary{}, fmt.Errorf("proposal value is unavailable")
	}
	proposal := request.Proposal
	proposal.Value = nil
	next, summary := state.Record(request.Step, proposal)
	if err := c.validateLocalISRLocked(request.Slot, next, &request.Proposal); err != nil {
		c.mu.Unlock()
		return Summary{}, err
	}
	if len(request.Proposal.Value) != 0 {
		if err := c.stageValueLocked(request.Proposal.Hash, request.Proposal.Value); err != nil {
			c.mu.Unlock()
			return Summary{}, err
		}
	}
	if err := c.checkCheckpointRecordEligibilityLocked(request.Proposal.Hash); err != nil {
		c.mu.Unlock()
		return Summary{}, err
	}
	if c.recordBeforeAppend != nil {
		c.recordBeforeAppend()
	}
	request.Proposal.Value = nil
	if _, ok := c.epochStart[c.leaderEpochKeyLocked(request.Slot)]; !ok {
		c.epochStart[c.leaderEpochKeyLocked(request.Slot)] = c.now()
	}
	summary.RecorderID = c.nodeID
	payload := encodeRecorderEntry(request.Slot, next, false)
	if err := c.wal.Append(qlog.Entry{Slot: uint64(request.Slot), Hash: request.Proposal.Hash, Type: qlog.EntryReceipt, Payload: payload}); err != nil {
		c.mu.Unlock()
		return Summary{}, err
	}
	c.recorders[request.Slot] = next
	c.mu.Unlock()
	if err := c.commits.Sync(ctx); err != nil {
		return Summary{}, err
	}
	c.mu.Lock()
	c.valueDurable[request.Proposal.Hash] = true
	c.mu.Unlock()
	return summary, nil
}

func (c *Core) record(ctx context.Context, request RecordRequest) (Summary, error) {
	if c.observer {
		return Summary{}, ErrQuorumUnavailable
	}
	if request.Slot == 0 || request.Step < 4 {
		return Summary{}, fmt.Errorf("invalid QuePaxa slot or step")
	}
	c.pinValue(request.Proposal.Hash)
	defer c.unpinValue(request.Proposal.Hash)
	if !c.reconfigEnabled {
		if _, control, err := decodeReconfiguration(request.Proposal.Value); err != nil {
			return Summary{}, err
		} else if control {
			return Summary{}, fmt.Errorf("reconfiguration control is disabled")
		}
	}
	if c.reconfigEnabled {
		c.mu.RLock()
		cluster := c.clusterForSlotLocked(request.Slot)
		tip := c.tip
		tipPrefix, _ := c.prefixHashLocked(tip)
		state := c.reconfiguration
		eligible := c.voterForClusterLocked(cluster)
		alreadyDecided := c.isDecidedLocked(request.Slot)
		controlValue := request.Proposal.Value
		if len(controlValue) == 0 {
			controlValue = c.values[request.Proposal.Hash]
		}
		c.mu.RUnlock()
		if request.ConfigID != cluster.ConfigID {
			return Summary{}, fmt.Errorf("record config ID does not match slot")
		}
		if !eligible {
			return Summary{}, ErrQuorumUnavailable
		}
		if request.Slot > tip+16 {
			return Summary{}, fmt.Errorf("record slot exceeds bounded reconfiguration pipeline")
		}
		if state != nil {
			if request.Slot > state.terminal {
				return Summary{}, fmt.Errorf("record is beyond frozen reconfiguration terminal")
			}
			if request.Slot > state.freeze && request.ReconfigurationID != state.id {
				return Summary{}, fmt.Errorf("record is outside frozen reconfiguration drain")
			}
		}
		if control, controlOK, err := decodeReconfiguration(controlValue); err != nil {
			return Summary{}, err
		} else if controlOK && control.Terminal && !alreadyDecided {
			if state == nil || request.Slot != state.terminal || tip != state.terminal-1 || control.Freeze != state.freeze || control.TerminalSlot != state.terminal || control.PrefixHash != tipPrefix || !sameCluster(control.Target, state.target) {
				return Summary{}, fmt.Errorf("invalid reconfiguration terminal record")
			}
			if control.Abort && !reconfigurationAdds(cluster, state.target) {
				return Summary{}, fmt.Errorf("only a pending addition may be aborted")
			}
			if !control.Abort && reconfigurationAdds(cluster, state.target) {
				if c.reconfigAdmission == nil {
					return Summary{}, fmt.Errorf("reconfiguration admission is unavailable")
				}
				if err := c.reconfigAdmission(ctx, cloneCluster(state.target), state.terminal-1, tipPrefix); err != nil {
					return Summary{}, err
				}
			}
		} else if state != nil && request.Slot == state.terminal {
			return Summary{}, fmt.Errorf("only terminal control may use frozen terminal slot")
		}
	}
	if err := c.rejectCompacted(request.Slot); err != nil {
		return Summary{}, err
	}
	if len(request.Proposal.Value) != 0 {
		if err := c.checkValue(request.Proposal.Value); err != nil {
			return Summary{}, err
		}
		if c.diskWAL == nil {
			if err := c.stageValue(request.Proposal.Hash, request.Proposal.Value); err != nil {
				return Summary{}, err
			}
		} else if sha256.Sum256(request.Proposal.Value) != request.Proposal.Hash {
			return Summary{}, fmt.Errorf("proposal hash mismatch")
		}
	}
	if !c.reconfigEnabled && len(request.Proposal.Value) == 0 {
		c.mu.RLock()
		value := c.values[request.Proposal.Hash]
		c.mu.RUnlock()
		if _, control, err := decodeReconfiguration(value); err != nil {
			return Summary{}, err
		} else if control {
			return Summary{}, fmt.Errorf("reconfiguration control is disabled")
		}
	}
	checkpointValidated := false
	var managedCandidate *ManagedCheckpointCandidate
	if c.managedAppendOnly != nil {
		value := request.Proposal.Value
		if len(value) == 0 {
			value, _ = c.stagedValue(request.Proposal.Hash)
		}
		if len(value) == 0 {
			c.mu.RLock()
			if decided, exists, err := c.loadDecidedLocked(request.Slot); err == nil && exists && decided.Hash == request.Proposal.Hash {
				value = bytes.Clone(decided.Value)
			}
			c.mu.RUnlock()
		}
		if len(value) == 0 {
			return Summary{}, ErrManagedAppendOnlyCandidateBytesUnavailable
		}
		seal, isCheckpoint, err := DecodeCheckpointSeal(value)
		if err != nil {
			return Summary{}, err
		}
		if isCheckpoint {
			candidate := ManagedCheckpointCandidate{Value: bytes.Clone(value), Hash: request.Proposal.Hash, Seal: seal, DecisionSlot: request.Slot, ConfigID: request.ConfigID}
			if err := c.ValidateManagedCheckpointCandidate(ctx, candidate); err != nil {
				return Summary{}, err
			}
			managedCandidate = &candidate
		}
	}
	var stagePreencoded []byte
	var stageCopy []byte
	if c.diskWAL != nil && len(request.Proposal.Value) != 0 {
		var stageRelease func()
		stagePreencoded, stageRelease = qlog.EncodeEntryPooled(qlog.Entry{
			Hash:    request.Proposal.Hash,
			Type:    qlog.EntryProposal,
			Payload: request.Proposal.Value,
		})
		defer stageRelease()
		stageCopy = append([]byte(nil), request.Proposal.Value...)
	}
	lock := &c.recordLocks[uint64(request.Slot)%uint64(len(c.recordLocks))]
	lock.Lock()
	defer lock.Unlock()
	if c.recordBeforeAppend != nil {
		c.recordBeforeAppend()
	}
	var preReceiptReady bool
	var preState ISR
	var preNext ISR
	var preSummary Summary
	var prePayload []byte
	var preReceiptData []byte
	var preReceiptRelease func()
	defer func() {
		if preReceiptRelease != nil {
			preReceiptRelease()
		}
	}()
	c.mu.RLock()
	if !c.isDecidedLocked(request.Slot) {
		preState = c.recorders[request.Slot]
		reconfigEnabled := c.reconfigEnabled
		c.mu.RUnlock()
		proposalNoVal := request.Proposal
		proposalNoVal.Value = nil
		preNext, preSummary = preState.Record(request.Step, proposalNoVal)
		preSummary.RecorderID = c.nodeID
		if reconfigEnabled {
			preSummary.ReconfigurationID = request.ReconfigurationID
		}
		prePayload = encodeRecorderEntry(request.Slot, preNext, reconfigEnabled)
		preReceiptData, preReceiptRelease = qlog.EncodeEntryPooled(qlog.Entry{
			Slot:    uint64(request.Slot),
			Hash:    request.Proposal.Hash,
			Type:    qlog.EntryReceipt,
			Payload: prePayload,
		})
		preReceiptReady = true
	} else {
		c.mu.RUnlock()
	}
	for {
		c.mu.Lock()
		if err := c.compactedErrorLocked(request.Slot); err != nil {
			c.mu.Unlock()
			return Summary{}, err
		}
		if c.reconfigEnabled {
			cluster := c.clusterForSlotLocked(request.Slot)
			if request.ConfigID != cluster.ConfigID {
				c.mu.Unlock()
				return Summary{}, fmt.Errorf("record config ID changed while request waited")
			}
			if !c.voterForClusterLocked(cluster) {
				c.mu.Unlock()
				return Summary{}, ErrQuorumUnavailable
			}
			if request.Slot > c.tip+16 {
				c.mu.Unlock()
				return Summary{}, fmt.Errorf("record slot exceeds bounded reconfiguration pipeline")
			}
			controlValue := c.values[request.Proposal.Hash]
			control, isControl, decodeErr := decodeReconfiguration(controlValue)
			alreadyDecided := c.isDecidedLocked(request.Slot)
			if decodeErr != nil {
				c.mu.Unlock()
				return Summary{}, decodeErr
			}
			if isControl && !control.Terminal && (c.reconfiguration == nil || request.Slot == c.reconfiguration.freeze) && c.highestKnownSlotLocked() >= control.TerminalSlot {
				promised := false
				if existing, ok, loadErr := c.loadDecidedLocked(request.Slot); loadErr == nil && ok && existing.Hash == request.Proposal.Hash {
					if certified, err := decodeDecision(existing.Certificate); err == nil {
						for _, summary := range certified.Summaries {
							promised = promised || summary.RecorderID == c.nodeID && summary.ReconfigurationID == existing.Hash
						}
					}
				}
				if !promised {
					c.mu.Unlock()
					return Summary{}, fmt.Errorf("recorder has no bounded promise before its legacy terminal state")
				}
			}
			if isControl && !control.Terminal && c.reconfiguration == nil {
				if err := c.validateReconfigurationSlotsLocked(control.Freeze, control.TerminalSlot); err != nil && request.Slot == c.tip+1 {
					c.mu.Unlock()
					return Summary{}, err
				}
				if control.Freeze != request.Slot {
					c.mu.Unlock()
					return Summary{}, fmt.Errorf("freeze control slot mismatch")
				}
				if err := validateReconfigurationTarget(cluster, control.Target, c.retiredIDs); err != nil {
					c.mu.Unlock()
					return Summary{}, err
				}
				if c.tip >= request.Slot-1 {
					prevPrefix, _ := c.prefixHashLocked(request.Slot - 1)
					if prevPrefix != control.PrefixHash {
						c.mu.Unlock()
						return Summary{}, fmt.Errorf("freeze prefix mismatch")
					}
				}
			}
			if state := c.reconfiguration; state != nil {
				if isControl && control.Terminal && !alreadyDecided {
					prior := c.recorders[request.Slot]
					for _, proposal := range []*Proposal{prior.FirstCurrent, prior.AggregateCurrent, prior.AggregatePrior} {
						if proposal != nil && proposal.Hash != request.Proposal.Hash {
							c.mu.Unlock()
							return Summary{}, fmt.Errorf("terminal recorder contains incompatible prior state")
						}
					}
				}
				tipPrefix, _ := c.prefixHashLocked(c.tip)
				if isControl && control.Terminal && !alreadyDecided && (request.Slot != state.terminal || c.tip != state.terminal-1 || control.Freeze != state.freeze || control.TerminalSlot != state.terminal || control.PrefixHash != tipPrefix || !sameCluster(control.Target, state.target)) {
					c.mu.Unlock()
					return Summary{}, fmt.Errorf("terminal control changed while request waited")
				}
				if request.Slot > state.terminal || (request.Slot > state.freeze && request.ReconfigurationID != state.id) {
					c.mu.Unlock()
					return Summary{}, fmt.Errorf("record is outside frozen reconfiguration drain")
				}
				controlValue := request.Proposal.Value
				if len(controlValue) == 0 {
					controlValue = c.values[request.Proposal.Hash]
				}
				if control, ok, err := decodeReconfiguration(controlValue); err != nil || (request.Slot == state.terminal && (!ok || !control.Terminal)) {
					c.mu.Unlock()
					if err != nil {
						return Summary{}, err
					}
					return Summary{}, fmt.Errorf("only terminal control may use frozen terminal slot")
				}
			}
		}
		// Only an explicit, exact redelivery of this immutable certified value
		// may avoid today's preparation eligibility. Keep the actual slot lock
		// and repeat mutable guards after releasing mu for fallback validation.
		decided, exists, loadErr := c.loadDecidedLocked(request.Slot)
		if loadErr != nil {
			c.mu.Unlock()
			return Summary{}, loadErr
		}
		exactCertified := exists && len(request.Proposal.Value) != 0 && decided.Hash == request.Proposal.Hash && bytes.Equal(decided.Value, request.Proposal.Value)
		if c.diskWAL != nil && exists && len(request.Proposal.Value) != 0 {
			// A late ordinary proposal cannot change this slot. Return the
			// certified winner below without staging the losing value or
			// requiring it to be present in the checkpoint validator's cache.
			if _, checkpoint, err := DecodeCheckpointSeal(request.Proposal.Value); !checkpoint && err == nil {
				break
			}
		}
		if c.diskWAL != nil && !exists && len(request.Proposal.Value) != 0 {
			// Stage the peer value and admit its recorder vote under the same
			// lock. A second slot must not spend the first slot's decision room.
			if c.values[request.Proposal.Hash] == nil {
				size := len(request.Proposal.Value)
				largest := max(size, c.diskISRSizeLocked(c.recorders[request.Slot]))
				need := c.diskWAL.reserve(request.Slot, largest, 0).bytes() + c.diskWAL.header + int64(size)
				if !c.diskSealReservedLocked(request.Proposal.Hash) {
					need += c.diskWAL.checkpoint
				}
				if err := c.diskWAL.check(c.wal, request.Slot, need); err != nil {
					c.mu.Unlock()
					return Summary{}, err
				}
			}
			if err := c.stageValuePreencodedLocked(request.Proposal.Hash, stageCopy, stagePreencoded); err != nil {
				c.mu.Unlock()
				return Summary{}, err
			}
			if _, checkpoint, err := DecodeCheckpointSeal(request.Proposal.Value); !checkpoint && err == nil {
				break
			}
		}
		if managedCandidate != nil {
			if err := c.checkManagedCheckpointRecordEligibilityLocked(*managedCandidate); err != nil {
				c.mu.Unlock()
				return Summary{}, err
			}
			break
		}
		if checkpointValidated {
			if err := c.checkCheckpointRecordEligibilityLocked(request.Proposal.Hash); err != nil {
				c.mu.Unlock()
				return Summary{}, err
			}
			break
		}
		if exactCertified {
			break
		}
		c.mu.Unlock()
		if err := c.validateCheckpointValue(ctx, request.Proposal.Hash); err != nil {
			return Summary{}, err
		}
		checkpointValidated = true
		localtesthooks.Hit("core:after-checkpoint-record-validation")
	}
	for {
		decided, ok, loadErr := c.loadDecidedLocked(request.Slot)
		if loadErr != nil {
			c.mu.Unlock()
			return Summary{}, loadErr
		}
		if ok {
			needsSync := !c.isDurableLocked(request.Slot)
			if needsSync && !c.isLoggedLocked(request.Slot) {
				c.mu.Unlock()
				entry, err := validatedDecisionEntry(decided)
				if err != nil {
					return Summary{}, err
				}
				preencoded, release := qlog.EncodeEntryPooled(entry)
				c.mu.Lock()
				if err := c.compactedErrorLocked(request.Slot); err != nil {
					c.mu.Unlock()
					release()
					return Summary{}, err
				}
				if !c.isDurableLocked(request.Slot) && !c.isLoggedLocked(request.Slot) {
					if err := c.appendDecisionPreencodedLocked(decided, entry, preencoded); err != nil {
						c.mu.Unlock()
						release()
						return Summary{}, err
					}
					c.markDecisionLoggedLocked(request.Slot)
				}
				release()
				needsSync = !c.isDurableLocked(request.Slot)
			}
			decision, err := decodeDecision(decided.Certificate)
			if err != nil {
				c.mu.Unlock()
				return Summary{}, err
			}
			decision.Proposal.Value = append([]byte(nil), decided.Value...)
			step := decision.Step
			if request.Step > step {
				step = request.Step
			}
			summary := Summary{
				RecorderID: c.nodeID, Step: step, FirstCurrent: cloneProposal(&decision.Proposal),
				AggregatePrior: cloneProposal(&decision.Proposal),
			}
			if c.reconfigEnabled {
				summary.ReconfigurationID = request.ReconfigurationID
			}
			seq := c.decisionSeq[request.Slot]
			c.mu.Unlock()
			if needsSync {
				if control, ok, _ := decodeReconfiguration(decided.Value); ok && control.Terminal {
					if err := c.ensureDurableLocked(request.Slot); err != nil {
						return Summary{}, err
					}
					return summary, nil
				}
				synced, err := c.syncRecordWrite(ctx, isControlValue(decided.Value))
				if err != nil {
					return Summary{}, err
				}
				c.mu.Lock()
				if synced || (seq != 0 && c.wal != nil && c.wal.SyncedSeq() >= seq) {
					if request.Slot > c.durableThrough {
						c.durable[request.Slot] = true
					}
					c.valueDurable[decided.Hash] = true
					delete(c.pendingDecisionSeq, request.Slot)
					delete(c.pendingValueSeq, decided.Hash)
					c.advanceDurableThroughLocked()
					c.evictColdDecisionsLocked()
				} else {
					if seq == 0 && c.wal != nil {
						seq = c.wal.AppendSeq()
					}
					c.recordPendingDecisionSeqLocked(request.Slot, seq)
					c.recordPendingValueSeqLocked(decided.Hash, seq)
				}
				c.mu.Unlock()
			}
			return summary, nil
		}
		state := c.recorders[request.Slot]
		known := sameProposal(state.FirstCurrent, &request.Proposal) ||
			sameProposal(state.AggregateCurrent, &request.Proposal) ||
			sameProposal(state.AggregatePrior, &request.Proposal)
		recordVal := request.Proposal.Value
		if value, ok := c.values[request.Proposal.Hash]; !ok && !known {
			c.mu.Unlock()
			return Summary{}, fmt.Errorf("proposal value is unavailable")
		} else if ok && len(request.Proposal.Value) != 0 && !bytes.Equal(request.Proposal.Value, value) {
			c.mu.Unlock()
			return Summary{}, fmt.Errorf("proposal hash mismatch")
		} else if len(recordVal) == 0 && ok {
			recordVal = value
		}
		isControl := len(recordVal) == 0 || isControlValue(recordVal)
		epoch := c.leaderEpochKeyLocked(request.Slot)
		if _, ok := c.epochStart[epoch]; !ok {
			c.epochStart[epoch] = c.now()
		}
		var (
			next           ISR
			summary        Summary
			payload        []byte
			receiptData    []byte
			receiptRelease func()
		)
		if preReceiptReady && isrEqual(state, preState) {
			next = preNext
			summary = preSummary
			payload = prePayload
			receiptData = preReceiptData
		} else {
			proposalNoVal := request.Proposal
			proposalNoVal.Value = nil
			next, summary = state.Record(request.Step, proposalNoVal)
			summary.RecorderID = c.nodeID
			if c.reconfigEnabled {
				summary.ReconfigurationID = request.ReconfigurationID
			}
			payload = encodeRecorderEntry(request.Slot, next, c.reconfigEnabled)
			receiptData, receiptRelease = qlog.EncodeEntryPooled(qlog.Entry{
				Slot:    uint64(request.Slot),
				Hash:    request.Proposal.Hash,
				Type:    qlog.EntryReceipt,
				Payload: payload,
			})
		}
		var reserve diskSlotReserve
		if c.diskWAL != nil {
			reserve = c.diskWAL.reserve(request.Slot, c.diskISRSizeLocked(next), int64(len(payload))+c.diskWAL.header)
			if err := c.diskWAL.check(c.wal, request.Slot, reserve.bytes()+int64(len(payload))+c.diskWAL.header); err != nil {
				c.mu.Unlock()
				if receiptRelease != nil {
					receiptRelease()
				}
				return Summary{}, err
			}
		}
		_, seq, err := c.wal.AppendPreencodedAtWithSeq(receiptData)
		if err != nil {
			c.mu.Unlock()
			if receiptRelease != nil {
				receiptRelease()
			}
			return Summary{}, err
		}
		if c.diskWAL != nil {
			c.diskWAL.pending[request.Slot] = reserve
		}
		c.recorders[request.Slot] = next
		c.mu.Unlock()
		if receiptRelease != nil {
			receiptRelease()
		} else if preReceiptRelease != nil {
			preReceiptRelease()
			preReceiptRelease = nil
		}

		synced, err := c.syncRecordWrite(ctx, isControl)
		if err != nil {
			return Summary{}, err
		}
		c.mu.Lock()
		if synced || (c.wal != nil && c.wal.SyncedSeq() >= seq) {
			c.valueDurable[request.Proposal.Hash] = true
			delete(c.pendingValueSeq, request.Proposal.Hash)
		} else {
			c.recordPendingValueSeqLocked(request.Proposal.Hash, seq)
		}
		c.mu.Unlock()
		return summary, nil
	}
}

// syncWrite lets clustered writes share the pending WAL barrier without
// waiting for another request. Explicit Local keeps its batching policy.
func (c *Core) syncWrite(ctx context.Context) error {
	return c.syncWriteDurable(ctx)
}

func (c *Core) syncWriteDurable(ctx context.Context) error {
	return c.commits.syncBatch(ctx, !c.localMode)
}

func (c *Core) syncRecordWrite(ctx context.Context, isControl bool) (bool, error) {
	if isControl || c.localMode {
		err := c.commits.syncBatch(ctx, !c.localMode)
		return err == nil, err
	}
	if c.walAsyncPeriodicSync {
		return false, nil
	}
	if c.walGroupCommitDelay > 0 {
		err := c.commits.syncBatch(ctx, false)
		return err == nil, err
	}
	err := c.commits.syncBatch(ctx, true)
	return err == nil, err
}

func (c *Core) syncWALAndPromote() error {
	if c.wal == nil {
		return nil
	}
	if err := c.wal.Sync(); err != nil {
		return err
	}
	c.promoteSyncedThrough(c.wal.SyncedSeq())
	return nil
}

func (c *Core) promoteSyncedThrough(syncedSeq uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.pendingValueSeq) == 0 && len(c.pendingDecisionSeq) == 0 {
		return
	}
	for hash, seq := range c.pendingValueSeq {
		if seq <= syncedSeq {
			if _, ok := c.values[hash]; ok {
				c.valueDurable[hash] = true
			}
			delete(c.pendingValueSeq, hash)
		}
	}
	promotedDecision := false
	for slot, seq := range c.pendingDecisionSeq {
		if seq <= syncedSeq {
			if slot > c.floor && slot > c.durableThrough && c.isDecidedLocked(slot) && c.isLoggedLocked(slot) {
				c.durable[slot] = true
				if h, ok := c.decisionHashLocked(slot); ok {
					c.valueDurable[h] = true
				}
				promotedDecision = true
			}
			delete(c.pendingDecisionSeq, slot)
		}
	}
	if promotedDecision {
		c.advanceDurableThroughLocked()
		c.evictColdDecisionsLocked()
	}
}

func isControlValue(value []byte) bool {
	return bytes.HasPrefix(value, reconfigurationMagic) || bytes.HasPrefix(value, checkpointSealMagic)
}

func isrEqual(a, b ISR) bool {
	return a.Step == b.Step &&
		sameProposal(a.FirstCurrent, b.FirstCurrent) &&
		sameProposal(a.AggregateCurrent, b.AggregateCurrent) &&
		sameProposal(a.AggregatePrior, b.AggregatePrior)
}

func (c *Core) SetCheckpointValidator(validator func(context.Context, CheckpointSeal) error) {
	c.mu.Lock()
	c.checkpointValidator = validator
	if c.diskWAL != nil && validator != nil {
		c.diskWAL.checkpoint = c.diskCheckpointBytesLocked()
	}
	c.mu.Unlock()
}

func (c *Core) validateCheckpointValue(ctx context.Context, hash ValueHash) error {
	value, ok := c.stagedValue(hash)
	if !ok {
		return nil
	}
	seal, checkpoint, err := DecodeCheckpointSeal(value)
	if err != nil || !checkpoint {
		return err
	}
	return c.RequirePreparedCheckpoint(seal)
}

func (c *Core) checkpointIdentity(seal CheckpointSeal) (bool, func(context.Context, CheckpointSeal) error, error) {
	verified, validator, _, err := c.checkpointIdentityWithLag(seal)
	return verified, validator, err
}

// WaitCheckpointPrefixIfLagging waits only for a missing certified prefix on
// an otherwise valid seal. It does not prepare or persist the checkpoint.
func (c *Core) WaitCheckpointPrefixIfLagging(ctx context.Context, seal CheckpointSeal) (bool, error) {
	if c.Tip() >= seal.Index {
		return false, nil
	}
	_, _, lagging, _ := c.checkpointIdentityWithLag(seal)
	if !lagging {
		return false, nil
	}
	return true, c.WaitTip(ctx, seal.Index)
}

func (c *Core) checkpointIdentityWithLag(seal CheckpointSeal) (bool, func(context.Context, CheckpointSeal) error, bool, error) {
	c.mu.RLock()
	prefix, prefixOK := c.prefixHashLocked(seal.Index)
	preparedIndex, preparedRoot, prepared := c.latestPreparedCheckpointLocked()
	validator := c.checkpointValidator
	order, following, orderErr := c.checkpointLeaderOrdersLocked(seal.Index)
	tip := c.tip
	anchor := c.generationAnchorHash
	configID := c.clusterForSlotLocked(seal.Index + 1).ConfigID
	var expected MembershipRecord
	var membershipErr error
	if c.reconfigEnabled {
		if c.reconfiguration != nil {
			membershipErr = fmt.Errorf("checkpoint membership is not stable during reconfiguration")
		} else {
			expected, membershipErr = c.membershipHistoryLocked(seal.Index)
		}
	}
	mismatch := [9]bool{
		membershipErr != nil,
		seal.GenerationAnchorHash != anchor,
		seal.ConfigID != configID,
		!prefixOK,
		prefixOK && prefix != seal.PrefixHash,
		tip < seal.Index,
		orderErr != nil,
		orderErr == nil && !slices.Equal(order, seal.NextLeaderOrder),
		orderErr == nil && !slices.Equal(following, seal.FollowingLeaderOrder),
	}
	c.mu.RUnlock()
	invalid := false
	for _, field := range mismatch {
		invalid = invalid || field
	}
	if invalid {
		lagging := mismatch[3] && mismatch[5] && validator != nil && (!prepared || preparedIndex < seal.Index)
		for i, field := range mismatch {
			if i != 3 && i != 5 && field {
				lagging = false
			}
		}
		if lagging && c.reconfigEnabled && (seal.Membership == nil || !membershipRecordMatches(expected, *seal.Membership)) {
			lagging = false
		}
		if lagging {
			_, err := c.checkpointMembershipForSeal(seal)
			lagging = err == nil
		}
		if localtesthooks.Enabled {
			return false, nil, lagging, fmt.Errorf("checkpoint seal does not match local certified prefix [membership_error=%t anchor_mismatch=%t config_mismatch=%t prefix_absent=%t prefix_mismatch=%t tip_behind=%t order_unavailable=%t next_order_mismatch=%t following_order_mismatch=%t]", mismatch[0], mismatch[1], mismatch[2], mismatch[3], mismatch[4], mismatch[5], mismatch[6], mismatch[7], mismatch[8])
		}
		return false, nil, lagging, fmt.Errorf("checkpoint seal does not match local certified prefix")
	}
	if c.reconfigEnabled && (seal.Membership == nil || !membershipRecordMatches(expected, *seal.Membership)) {
		return false, nil, false, fmt.Errorf("checkpoint seal has stale membership history")
	}
	if _, err := c.checkpointMembershipForSeal(seal); err != nil {
		return false, nil, false, err
	}
	if prepared && seal.Index < preparedIndex {
		return false, nil, false, fmt.Errorf("checkpoint index %d is below prepared fence %d", seal.Index, preparedIndex)
	}
	if prepared && seal.Index == preparedIndex {
		if preparedRoot != seal.RootHash {
			return false, nil, false, fmt.Errorf("checkpoint index %d is already prepared with another root", seal.Index)
		}
		return true, validator, false, nil
	}
	return false, validator, false, nil
}

// checkCheckpointRecordEligibilityLocked repeats only the local identity and
// fence checks needed at the receipt-append linearization point. Full object
// and membership-proof validation remains outside c.mu in validateCheckpointValue.
func (c *Core) checkCheckpointRecordEligibilityLocked(hash ValueHash) error {
	value, ok := c.values[hash]
	if !ok {
		return fmt.Errorf("proposal value is unavailable")
	}
	seal, checkpoint, err := DecodeCheckpointSeal(value)
	if err != nil || !checkpoint {
		return err
	}
	if err := c.checkCheckpointIdentityLocked(seal); err != nil {
		return err
	}
	preparedIndex, preparedRoot, prepared := c.latestPreparedCheckpointLocked()
	if prepared && seal.Index < preparedIndex {
		return fmt.Errorf("checkpoint index %d is below prepared fence %d", seal.Index, preparedIndex)
	}
	if prepared && seal.Index == preparedIndex && preparedRoot != seal.RootHash {
		return fmt.Errorf("checkpoint index %d is already prepared with another root", seal.Index)
	}
	for index, pending := range c.pendingPrepares {
		if index > seal.Index || index == seal.Index && pending.identity != hash {
			return fmt.Errorf("%w: checkpoint record is below an unresolved prepared candidate", ErrCheckpointPreparePending)
		}
		if index == seal.Index {
			return fmt.Errorf("%w: checkpoint candidate marker is not yet durable", ErrCheckpointPreparePending)
		}
	}
	return nil
}

// checkCheckpointIdentityLocked validates the immutable local history fields
// under the caller's c.mu lock without invoking the object validator.
func (c *Core) checkCheckpointIdentityLocked(seal CheckpointSeal) error {
	if c.reconfigEnabled {
		if c.reconfiguration != nil {
			return fmt.Errorf("checkpoint membership is not stable during reconfiguration")
		}
	} else if seal.Membership != nil {
		return fmt.Errorf("fixed-membership checkpoint includes membership history")
	}
	prefix, prefixOK := c.prefixHashLocked(seal.Index)
	if seal.GenerationAnchorHash != c.generationAnchorHash || seal.ConfigID != c.clusterForSlotLocked(seal.Index+1).ConfigID || !prefixOK || prefix != seal.PrefixHash || c.tip < seal.Index {
		return fmt.Errorf("checkpoint seal does not match local certified prefix")
	}
	next, following, err := c.checkpointLeaderOrdersLocked(seal.Index)
	if err != nil || !slices.Equal(next, seal.NextLeaderOrder) || !slices.Equal(following, seal.FollowingLeaderOrder) {
		return fmt.Errorf("checkpoint seal does not match local certified prefix")
	}
	if c.reconfigEnabled {
		expected, err := c.membershipHistoryLocked(seal.Index)
		if err != nil {
			return fmt.Errorf("checkpoint membership is not stable during reconfiguration")
		}
		if seal.Membership == nil || !membershipRecordMatches(expected, *seal.Membership) {
			return fmt.Errorf("checkpoint seal has stale membership history")
		}
	}
	if _, err := c.checkpointMembershipForSeal(seal); err != nil {
		return err
	}
	return nil
}

// pendingCheckpointSealLocked rejects undecided older checkpoint proposals
// and returns actual older certificates whose decision markers must share the
// candidate marker's Sync.
func (c *Core) pendingCheckpointSealLocked(candidate CheckpointSeal) ([]SlotValue, error) {
	candidateValue, err := EncodeCheckpointSeal(candidate)
	if err != nil {
		return nil, err
	}
	candidateHash := ValueHash(sha256.Sum256(candidateValue))
	for slot, state := range c.recorders {
		if c.isDecidedLocked(slot) {
			continue
		}
		for _, proposal := range []*Proposal{state.FirstCurrent, state.AggregateCurrent, state.AggregatePrior} {
			if proposal == nil {
				continue
			}
			value, ok := c.values[proposal.Hash]
			if !ok {
				return nil, fmt.Errorf("%w: recorder proposal identity is unavailable", ErrCheckpointPreparePending)
			}
			pending, checkpoint, err := DecodeCheckpointSeal(value)
			if err != nil {
				return nil, fmt.Errorf("%w: recorder checkpoint identity is invalid", ErrCheckpointPreparePending)
			}
			if checkpoint && (pending.Index < candidate.Index || pending.Index == candidate.Index && proposal.Hash != candidateHash) {
				return nil, fmt.Errorf("%w: an older checkpoint seal remains in an undecided recorder", ErrCheckpointPreparePending)
			}
		}
	}
	var pendingDurability []SlotValue
	for slot, decision := range c.decided {
		if c.isDurableLocked(slot) {
			continue
		}
		pending, checkpoint, err := DecodeCheckpointSeal(decision.Value)
		if err != nil {
			return nil, fmt.Errorf("%w: certified checkpoint identity is invalid", ErrCheckpointPreparePending)
		}
		if checkpoint && pending.Index == candidate.Index && decision.Hash != candidateHash {
			return nil, fmt.Errorf("%w: a conflicting certified checkpoint exists at the candidate cut", ErrCheckpointPreparePending)
		}
		if checkpoint && (pending.Index < candidate.Index || pending.Index == candidate.Index && decision.Hash == candidateHash) {
			if !c.isLoggedLocked(slot) {
				if err := c.appendDecision(decision); err != nil {
					return nil, err
				}
				c.markDecisionLoggedLocked(slot)
			}
			pendingDurability = append(pendingDurability, SlotValue{Slot: slot, Hash: decision.Hash})
		}
	}
	return pendingDurability, nil
}

// validateRecoveredPreparedCheckpoint checks a durable marker against the
// recovered history at its own cut. Unlike new prepare/record eligibility,
// later transitions (including an incomplete freeze) do not rewrite history
// before the marker's cut or make the marker current authority.
func (c *Core) validateRecoveredPreparedCheckpoint(seal CheckpointSeal) error {
	c.mu.RLock()
	prefix, prefixOK := c.prefixHashLocked(seal.Index)
	preparedIndex, preparedRoot, prepared := c.latestPreparedCheckpointLocked()
	order, following, orderErr := c.checkpointLeaderOrdersLocked(seal.Index)
	tip := c.tip
	anchor := c.generationAnchorHash
	configID := c.clusterForSlotLocked(seal.Index + 1).ConfigID
	var expected MembershipRecord
	var membershipErr error
	if c.reconfigEnabled {
		expected, membershipErr = c.checkpointMembershipAtLocked(seal.Index)
	}
	c.mu.RUnlock()
	if membershipErr != nil {
		return fmt.Errorf("checkpoint membership at recovered cut: %w", membershipErr)
	}
	if seal.GenerationAnchorHash != anchor || seal.ConfigID != configID || !prefixOK || prefix != seal.PrefixHash || tip < seal.Index || orderErr != nil || !slices.Equal(order, seal.NextLeaderOrder) || !slices.Equal(following, seal.FollowingLeaderOrder) {
		return fmt.Errorf("checkpoint marker does not match recovered historical cut")
	}
	if c.reconfigEnabled && (seal.Membership == nil || !membershipRecordMatches(expected, *seal.Membership)) {
		return fmt.Errorf("checkpoint marker membership differs from recovered historical cut")
	}
	if _, err := c.checkpointMembershipForSeal(seal); err != nil {
		return err
	}
	if prepared && seal.Index < preparedIndex {
		return fmt.Errorf("checkpoint index %d is below prepared fence %d", seal.Index, preparedIndex)
	}
	if prepared && seal.Index == preparedIndex && preparedRoot != seal.RootHash {
		return fmt.Errorf("checkpoint index %d is already prepared with another root", seal.Index)
	}
	return nil
}

// RequirePreparedCheckpoint is the bounded Record-path check. Full object
// verification happens before consensus through PrepareCheckpoint.
func (c *Core) RequirePreparedCheckpoint(seal CheckpointSeal) error {
	verified, _, err := c.checkpointIdentity(seal)
	if err != nil {
		return err
	}
	if !verified {
		return fmt.Errorf("checkpoint root is not prepared")
	}
	return nil
}

// PrepareCheckpoint verifies a candidate outside Record RPC and persists the
// verified identity before this node may vote for its seal.
func (c *Core) PrepareCheckpoint(ctx context.Context, seal CheckpointSeal) error {
	if c.localMode {
		if err := c.acquireLocalCheckpoint(ctx); err != nil {
			return err
		}
		defer c.releaseLocalCheckpoint()
		if err := c.acquireLocalExecution(ctx); err != nil {
			return err
		}
		defer c.releaseLocalExecution()
	}
	if err := c.verifyMembershipAnchorContext(ctx, seal); err != nil {
		return err
	}
	if err := c.prepareCheckpointOwned(ctx, seal); err != nil {
		return err
	}
	if c.diskWAL != nil {
		payload, err := EncodeCheckpointSeal(seal)
		if err != nil {
			return err
		}
		c.mu.Lock()
		if seal.Index >= c.diskWAL.preparedIndex {
			c.diskWAL.preparedIndex = seal.Index
			c.diskWAL.preparedHash = sha256.Sum256(payload)
		}
		c.mu.Unlock()
	}
	return nil
}

func (c *Core) prepareCheckpointOwned(ctx context.Context, seal CheckpointSeal) error {
	return c.prepareCheckpointOwnedWithAdmission(ctx, seal, true)
}

func (c *Core) prepareCheckpointOwnedWithAdmission(ctx context.Context, seal CheckpointSeal, admission bool) error {
	c.checkpointMu.Lock()
	defer c.checkpointMu.Unlock()
	payload, err := EncodeCheckpointSeal(seal)
	if err != nil {
		return err
	}
	identity := ValueHash(sha256.Sum256(payload))
	for {
		c.mu.RLock()
		var previousIndex Slot
		var previous *pendingCheckpointPrepare
		for index, pending := range c.pendingPrepares {
			copy := pending
			copy.durable = append([]SlotValue(nil), pending.durable...)
			previousIndex, previous = index, &copy
			break
		}
		c.mu.RUnlock()
		if previous == nil {
			break
		}
		pendingSeal := CheckpointSeal{Index: previousIndex, RootHash: previous.root}
		if previousIndex == seal.Index && previous.identity == identity {
			return c.finishPendingCheckpointPrepare(ctx, pendingSeal, identity, previous.durable)
		}
		if err := c.finishPendingCheckpointPrepare(ctx, pendingSeal, previous.identity, previous.durable); err != nil {
			return fmt.Errorf("%w: prior candidate marker durability is unresolved: %w", ErrCheckpointPreparePending, err)
		}
	}
	verified, validator, err := c.checkpointIdentity(seal)
	if err != nil {
		return err
	}
	if verified {
		return nil
	}
	if validator == nil {
		return fmt.Errorf("checkpoint validation is unavailable")
	}
	if c.localMode && admission {
		if err := c.localValidateDecisionPrefixOwned(seal.Index); err != nil {
			return err
		}
		missing, err := c.localMissingDecisionBytesOwned(0, seal.Index)
		if err != nil {
			return err
		}
		marker := qlog.Entry{Slot: uint64(seal.Index), Hash: seal.RootHash, Type: qlog.EntryCheckpointVerified, Payload: payload}
		immediate, err := checkedAdd(missing, uint64(len(marker.Encode())))
		if err != nil {
			return err
		}
		if err := c.localCapacityAdmissionOwned("prepare_checkpoint", "checkpoint_required", immediate, c.localCost.maxCheckpointCostBytes); err != nil {
			return err
		}
	}
	if err := validator(ctx, seal); err != nil {
		return err
	}
	pending, err := c.appendUndurablePrefix(ctx, seal.Index)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	if err := c.checkCheckpointIdentityLocked(seal); err != nil {
		c.mu.Unlock()
		return err
	}
	if preparedIndex, preparedRoot, prepared := c.latestPreparedCheckpointLocked(); prepared && seal.Index < preparedIndex {
		c.mu.Unlock()
		return fmt.Errorf("checkpoint index %d is below prepared fence %d", seal.Index, preparedIndex)
	} else if prepared && seal.Index == preparedIndex && preparedRoot != seal.RootHash {
		c.mu.Unlock()
		return fmt.Errorf("checkpoint index %d is already prepared with another root", seal.Index)
	}
	if len(c.pendingPrepares) != 0 {
		c.mu.Unlock()
		return fmt.Errorf("%w: another prepared candidate has unresolved marker durability", ErrCheckpointPreparePending)
	}
	extra, err := c.pendingCheckpointSealLocked(seal)
	if err != nil {
		c.mu.Unlock()
		return err
	}
	if c.localMode && len(extra) != 0 {
		c.mu.Unlock()
		return fmt.Errorf("%w: local checkpoint prepare found an undurable certified seal", ErrCheckpointPreparePending)
	}
	pending = mergePendingSlotValues(pending, extra)
	marker := qlog.Entry{Slot: uint64(seal.Index), Hash: seal.RootHash, Type: qlog.EntryCheckpointVerified, Payload: payload}
	if c.diskWAL != nil {
		if err := c.diskWAL.check(c.wal, 0, c.diskWAL.header+int64(len(payload))); err != nil {
			c.mu.Unlock()
			return err
		}
	}
	if err := c.wal.Append(marker); err != nil {
		c.mu.Unlock()
		return err
	}
	c.pendingPrepares[seal.Index] = pendingCheckpointPrepare{identity: identity, root: seal.RootHash, durable: append([]SlotValue(nil), pending...)}
	c.mu.Unlock()
	return c.finishPendingCheckpointPrepare(ctx, seal, identity, pending)
}

func mergePendingSlotValues(prefix, extra []SlotValue) []SlotValue {
	bySlot := make(map[Slot]ValueHash, len(prefix)+len(extra))
	for _, value := range prefix {
		bySlot[value.Slot] = value.Hash
	}
	for _, value := range extra {
		bySlot[value.Slot] = value.Hash
	}
	merged := make([]SlotValue, 0, len(bySlot))
	for slot, hash := range bySlot {
		merged = append(merged, SlotValue{Slot: slot, Hash: hash})
	}
	sort.Slice(merged, func(i, j int) bool { return merged[i].Slot < merged[j].Slot })
	return merged
}

func (c *Core) finishPendingCheckpointPrepare(ctx context.Context, seal CheckpointSeal, identity ValueHash, durable []SlotValue) error {
	if err := c.commits.Sync(ctx); err != nil {
		return err
	}
	if c.localMode {
		hitLocalCheckpointCrashBoundary("after-prepared-marker-sync-before-seal")
	} else {
		localtesthooks.Hit("core:after-prepared-marker-sync-before-seal")
	}
	c.mu.Lock()
	pending, ok := c.pendingPrepares[seal.Index]
	if !ok || pending.identity != identity || pending.root != seal.RootHash {
		c.mu.Unlock()
		return fmt.Errorf("%w: prepared candidate identity changed before durable acknowledgement", ErrCheckpointPreparePending)
	}
	for _, value := range durable {
		if hash, exists := c.decisionHashLocked(value.Slot); exists && hash == value.Hash {
			if value.Slot > c.durableThrough {
				c.durable[value.Slot] = true
			}
			c.valueDurable[value.Hash] = true
		}
	}
	clear(c.preparedCheckpoints)
	c.preparedCheckpoints[seal.Index] = seal.RootHash
	delete(c.pendingPrepares, seal.Index)
	c.advanceDurableThroughLocked()
	c.evictColdDecisionsLocked()
	c.mu.Unlock()
	return nil
}

// EnsureLoggedThrough appends EntryDecide markers through `through` to the
// local WAL without calling fsync or marking slots durable.
func (c *Core) EnsureLoggedThrough(ctx context.Context, through Slot) error {
	if c.localMode {
		if err := c.acquireLocalExecution(ctx); err != nil {
			return err
		}
		defer c.releaseLocalExecution()
		if err := c.localValidateDecisionPrefixOwned(through); err != nil {
			return err
		}
		missing, err := c.localMissingDecisionBytesOwned(0, through)
		if err != nil {
			return err
		}
		if missing != 0 {
			if err := c.localCapacityAdmissionOwned("ensure_logged_through", "checkpoint_required", missing, c.localCost.maxCheckpointCostBytes); err != nil {
				return err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := c.appendUndurablePrefix(ctx, through)
	return err
}

func (c *Core) appendUndurablePrefix(ctx context.Context, through Slot) ([]SlotValue, error) {
	c.mu.RLock()
	floor := max(c.floor, c.durableThrough)
	c.mu.RUnlock()
	pending := make([]SlotValue, 0)
	if floor >= through {
		return pending, nil
	}
	for slot := floor + 1; ; slot++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		lock := &c.recordLocks[uint64(slot)%uint64(len(c.recordLocks))]
		lock.Lock()
		c.mu.RLock()
		if slot <= c.floor {
			// Compaction may have covered this slot since the scan began.
			slot = min(c.floor, through)
			c.mu.RUnlock()
			lock.Unlock()
			if slot == through {
				break
			}
			continue
		}
		if c.isLoggedLocked(slot) {
			if !c.isDurableLocked(slot) {
				if hash, ok := c.decisionHashLocked(slot); ok {
					pending = append(pending, SlotValue{Slot: slot, Hash: hash})
				}
			}
			c.mu.RUnlock()
			lock.Unlock()
			if slot == through {
				break
			}
			continue
		}
		decided, ok, err := c.loadDecidedLocked(slot)
		c.mu.RUnlock()
		if err != nil {
			lock.Unlock()
			return nil, err
		}
		if !ok {
			lock.Unlock()
			return nil, fmt.Errorf("slot %d is not decided", slot)
		}
		entry, err := validatedDecisionEntry(decided)
		if err != nil {
			lock.Unlock()
			return nil, err
		}
		preencoded, release := qlog.EncodeEntryPooled(entry)
		c.mu.Lock()
		if slot <= c.floor {
			slot = min(c.floor, through)
			c.mu.Unlock()
			release()
			lock.Unlock()
			if slot == through {
				break
			}
			continue
		}
		if !c.isLoggedLocked(slot) {
			if err := c.appendDecisionPreencodedLocked(decided, entry, preencoded); err != nil {
				c.mu.Unlock()
				release()
				lock.Unlock()
				return nil, err
			}
			c.markDecisionLoggedLocked(slot)
		}
		if !c.isDurableLocked(slot) {
			pending = append(pending, SlotValue{Slot: slot, Hash: decided.Hash})
		}
		c.mu.Unlock()
		release()
		lock.Unlock()
		if slot == through {
			break
		}
	}
	return pending, nil
}

// VerifyCheckpoint preserves the public API while using the prepare protocol.
func (c *Core) VerifyCheckpoint(ctx context.Context, seal CheckpointSeal) error {
	if c.localMode {
		if err := c.acquireLocalExecution(ctx); err != nil {
			return err
		}
		defer c.releaseLocalExecution()
		return c.prepareCheckpointOwned(ctx, seal)
	}
	return c.PrepareCheckpoint(ctx, seal)
}

// AcceptDecision validates Algorithm 4 quorum evidence and records the decision durably.
func (c *Core) AcceptDecision(decision Decision) error {
	if c.localMode {
		return errLocalExternalMutation
	}
	return c.acceptDecisionDurable(decision)
}

func (c *Core) acceptDecisionDurable(decision Decision) error {
	lock := &c.recordLocks[uint64(decision.Slot)%uint64(len(c.recordLocks))]
	lock.Lock()
	defer lock.Unlock()
	if err := c.acceptDecision(decision); err != nil {
		return err
	}
	return c.ensureDurableLocked(decision.Slot)
}

// AcceptDecisionHint installs a certified decision without a second disk
// barrier. The durable recorder quorum remains the recovery source; catch-up
// callers that require a local durable copy use AcceptDecision instead.
func (c *Core) AcceptDecisionHint(decision Decision) error {
	if c.localMode {
		return errLocalExternalMutation
	}
	if c.reconfigEnabled {
		if _, control, err := decodeReconfiguration(decision.Proposal.Value); err != nil {
			return err
		} else if control {
			return c.AcceptDecision(decision)
		}
	}
	lock := &c.recordLocks[uint64(decision.Slot)%uint64(len(c.recordLocks))]
	lock.Lock()
	defer lock.Unlock()
	return c.acceptDecision(decision)
}

// EnsureDurable ensures the slot has a durable local decision marker or is
// already covered by the certified recovery base.
func (c *Core) EnsureDurable(slot Slot) error {
	if c.localMode {
		if err := c.acquireLocalExecution(context.Background()); err != nil {
			return err
		}
		defer c.releaseLocalExecution()
		missing, err := c.localMissingDecisionBytesOwned(slot, slot)
		if err != nil {
			return err
		}
		if missing != 0 {
			if err := c.localCapacityAdmissionOwned("ensure_durable", "checkpoint_required", missing, c.localCost.maxCheckpointCostBytes); err != nil {
				return err
			}
		}
	}
	return c.ensureDurable(slot)
}

func (c *Core) ensureDurable(slot Slot) error {
	lock := &c.recordLocks[uint64(slot)%uint64(len(c.recordLocks))]
	lock.Lock()
	defer lock.Unlock()
	return c.ensureDurableLocked(slot)
}

// EnsureDurableThrough persists the retained decision prefix with one sync.
// Decisions already covered by the certified recovery base need no marker.
func (c *Core) EnsureDurableThrough(ctx context.Context, through Slot) error {
	if c.localMode {
		if err := c.acquireLocalExecution(ctx); err != nil {
			return err
		}
		defer c.releaseLocalExecution()
		if err := c.localValidateDecisionPrefixOwned(through); err != nil {
			return err
		}
		missing, err := c.localMissingDecisionBytesOwned(0, through)
		if err != nil {
			return err
		}
		if missing != 0 {
			if err := c.localCapacityAdmissionOwned("ensure_durable_through", "checkpoint_required", missing, c.localCost.maxCheckpointCostBytes); err != nil {
				return err
			}
		}
	}
	return c.ensureDurableThroughOwned(ctx, through)
}

func (c *Core) ensureDurableThroughOwned(ctx context.Context, through Slot) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.RLock()
	floor, root := c.floor, c.floorRoot
	c.mu.RUnlock()
	pending, err := c.appendUndurablePrefix(ctx, through)
	if err != nil {
		return err
	}
	if len(pending) == 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
	} else {
		if err := c.syncWriteDurable(ctx); err != nil {
			return err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, value := range pending {
		if hash, ok := c.decisionHashLocked(value.Slot); ok && hash == value.Hash {
			if value.Slot > c.durableThrough {
				c.durable[value.Slot] = true
			}
			c.valueDurable[value.Hash] = true
			delete(c.pendingDecisionSeq, value.Slot)
			delete(c.pendingValueSeq, value.Hash)
		}
	}
	// A base change owns its own frontier reset. Never extend an old scan's
	// frontier across it, even when the old sync completed successfully.
	if c.floor == floor && c.floorRoot == root {
		for c.durableThrough < through {
			next := c.durableThrough + 1
			if !c.isDecidedLocked(next) || !c.isLoggedLocked(next) || !c.isDurableLocked(next) {
				break
			}
			c.durableThrough = next
		}
		c.advanceDurableThroughLocked()
		c.evictColdDecisionsLocked()
	}
	if len(pending) == 0 {
		return ctx.Err()
	}
	return nil
}

func (c *Core) ensureDurableLocked(slot Slot) error {
	if slot == 0 {
		return fmt.Errorf("invalid QuePaxa slot")
	}
	type preencodedDecision struct {
		slot    Slot
		value   DecidedValue
		entry   qlog.Entry
		data    []byte
		release func()
	}
	var first Slot
	for {
		c.mu.RLock()
		if slot <= c.floor {
			c.mu.RUnlock()
			return nil
		}
		decided, ok, err := c.loadDecidedLocked(slot)
		if err != nil {
			c.mu.RUnlock()
			return err
		}
		if !ok {
			c.mu.RUnlock()
			return fmt.Errorf("slot %d is not decided", slot)
		}
		if c.isDurableLocked(slot) {
			c.mu.RUnlock()
			return nil
		}
		first = slot
		if control, ok, err := decodeReconfiguration(decided.Value); err != nil {
			c.mu.RUnlock()
			return err
		} else if ok && control.Terminal {
			if c.tip < slot {
				c.mu.RUnlock()
				return fmt.Errorf("terminal prefix is incomplete")
			}
			// A new epoch must remain reconstructible after a crash, even if earlier
			// ordinary decisions were learned without local decision markers.
			// A verified recovery base already contains the certified membership
			// history below floor, so only the retained suffix needs decision WAL
			// markers before a new terminal becomes durable.
			first = c.floor + 1
		}
		var toEncode []DecidedValue
		for index := first; index <= slot; index++ {
			if c.isLoggedLocked(index) {
				continue
			}
			value, ok, err := c.loadDecidedLocked(index)
			if err != nil {
				c.mu.RUnlock()
				return err
			}
			if !ok {
				c.mu.RUnlock()
				return fmt.Errorf("slot %d is not decided", index)
			}
			toEncode = append(toEncode, value)
		}
		c.mu.RUnlock()

		if len(toEncode) == 0 {
			c.mu.Lock()
			if slot <= c.floor || c.isDurableLocked(slot) {
				c.mu.Unlock()
				return nil
			}
			needRetry := false
			for index := max(first, c.floor+1); index <= slot; index++ {
				if !c.isLoggedLocked(index) {
					needRetry = true
					break
				}
			}
			if !needRetry {
				c.mu.Unlock()
				break
			}
			c.mu.Unlock()
			continue
		}

		encoded := make([]preencodedDecision, 0, len(toEncode))
		releaseAll := func() {
			for i := range encoded {
				if encoded[i].release != nil {
					encoded[i].release()
				}
			}
		}
		for _, value := range toEncode {
			entry, err := validatedDecisionEntry(value)
			if err != nil {
				releaseAll()
				return err
			}
			data, release := qlog.EncodeEntryPooled(entry)
			encoded = append(encoded, preencodedDecision{
				slot:    value.Slot,
				value:   value,
				entry:   entry,
				data:    data,
				release: release,
			})
		}

		c.mu.Lock()
		if slot <= c.floor || c.isDurableLocked(slot) {
			c.mu.Unlock()
			releaseAll()
			return nil
		}
		encodedIdx := 0
		needRetry := false
		for index := max(first, c.floor+1); index <= slot; index++ {
			if c.isLoggedLocked(index) {
				continue
			}
			for encodedIdx < len(encoded) && encoded[encodedIdx].slot < index {
				encodedIdx++
			}
			if encodedIdx >= len(encoded) || encoded[encodedIdx].slot != index {
				needRetry = true
				break
			}
			item := encoded[encodedIdx]
			if err := c.appendDecisionPreencodedLocked(item.value, item.entry, item.data); err != nil {
				c.mu.Unlock()
				releaseAll()
				return err
			}
			c.markDecisionLoggedLocked(index)
		}
		c.mu.Unlock()
		releaseAll()
		if !needRetry {
			break
		}
	}
	if err := c.syncWriteDurable(context.Background()); err != nil {
		return err
	}
	c.mu.Lock()
	for index := max(first, c.floor+1); index <= slot; index++ {
		if index > c.durableThrough {
			c.durable[index] = true
		}
		delete(c.pendingDecisionSeq, index)
		if hash, ok := c.decisionHashLocked(index); ok {
			c.valueDurable[hash] = true
			delete(c.pendingValueSeq, hash)
		}
	}
	c.advanceDurableThroughLocked()
	c.evictColdDecisionsLocked()
	c.mu.Unlock()
	return nil
}

// CompleteDecision makes an existing decision safe to acknowledge by
// re-establishing the learner quorum required by ReadIndex.
func (c *Core) CompleteDecision(ctx context.Context, slot Slot) (DecidedValue, error) {
	if c.localMode {
		if err := c.acquireLocalExecution(ctx); err != nil {
			return DecidedValue{}, err
		}
		defer c.releaseLocalExecution()
	}
	if c.localMode {
		if err := c.admitLocalCompletionOwned(slot); err != nil {
			return DecidedValue{}, err
		}
	}
	return c.completeDecision(ctx, slot, true)
}

func (c *Core) admitLocalCompletionOwned(slot Slot) error {
	c.mu.RLock()
	_, ok := c.decided[slot]
	logged := c.logged[slot]
	compacted := slot <= c.floor
	c.mu.RUnlock()
	if compacted || !ok || logged {
		return nil // compacted/missing errors and sync-only completion are not capacity denials.
	}
	missing, err := c.localMissingDecisionBytesOwned(slot, slot)
	if err != nil {
		return err
	}
	if missing == 0 {
		return nil
	}
	return c.localCapacityAdmissionOwned("complete_decision", "checkpoint_required", missing, c.localCost.maxCheckpointCostBytes)
}

func (c *Core) completeDecision(ctx context.Context, slot Slot, syncLocal bool) (DecidedValue, error) {
	var result DecidedValue
	err := c.completeDecisionInto(ctx, slot, syncLocal, &result)
	return result, err
}

// A proposal needs only the completion error. With no result to return, the
// transport can own the detached payload without making a second copy.
func (c *Core) completeDecisionInto(ctx context.Context, slot Slot, syncLocal bool, result *DecidedValue) error {
	if c.observer {
		return ErrQuorumUnavailable
	}
	lock := &c.recordLocks[uint64(slot)%uint64(len(c.recordLocks))]
	lock.Lock()
	if syncLocal {
		if err := c.ensureDurableLocked(slot); err != nil {
			lock.Unlock()
			return err
		}
	} else {
		c.mu.RLock()
		value, ok, loadErr := c.loadDecidedLocked(slot)
		logged := ok && c.isLoggedLocked(slot)
		c.mu.RUnlock()
		if loadErr != nil {
			lock.Unlock()
			return loadErr
		}
		if !ok {
			lock.Unlock()
			return fmt.Errorf("slot %d is not decided", slot)
		}
		if !logged {
			entry, err := validatedDecisionEntry(value)
			if err != nil {
				lock.Unlock()
				return err
			}
			preencoded, release := qlog.EncodeEntryPooled(entry)
			c.mu.Lock()
			if slot > c.floor && !c.isLoggedLocked(slot) {
				if err := c.appendDecisionPreencodedLocked(value, entry, preencoded); err != nil {
					c.mu.Unlock()
					release()
					lock.Unlock()
					return err
				}
				c.markDecisionLoggedLocked(slot)
			}
			c.mu.Unlock()
			release()
		}
	}
	c.mu.RLock()
	value, ok, loadErr := c.loadDecidedLocked(slot)
	compacted := slot <= c.floor
	value.Value = append([]byte(nil), value.Value...)
	value.Certificate = append([]byte(nil), value.Certificate...)
	c.mu.RUnlock()
	lock.Unlock()
	if compacted {
		return fmt.Errorf("%w: slot %d is covered by the recovery floor", ErrCompacted, slot)
	}
	if loadErr != nil {
		return loadErr
	}
	if !ok {
		return fmt.Errorf("slot %d is not decided", slot)
	}
	decision, err := c.decodeCertifiedMetadata(value)
	if err != nil {
		return err
	}
	if err := c.WaitTip(ctx, slot); err != nil {
		return err
	}
	cluster := *c.config
	if c.reconfigEnabled {
		cluster = c.clusterForSlot(slot)
	}
	if len(cluster.Members) > 1 {
		if c.transport == nil {
			return ErrQuorumUnavailable
		}
		decision.Proposal.Value = value.Value
		if result != nil {
			// SendDecision may mutate or retain its argument, even on error.
			decision.Proposal.Value = bytes.Clone(value.Value)
		}
		if err := c.transport.SendDecision(ctx, decision); err != nil {
			return fmt.Errorf("%w: learn decision: %v", ErrQuorumUnavailable, err)
		}
	}
	if result != nil {
		*result = value
	}
	return nil
}

func (c *Core) acceptDecision(decision Decision) error {
	if err := c.validateDecisionAtFloor(decision); err != nil {
		return err
	}
	cluster := *c.config
	if c.reconfigEnabled {
		cluster = c.clusterForSlot(decision.Slot)
	}
	if decision.ConfigID != 0 && decision.ConfigID != cluster.ConfigID {
		return fmt.Errorf("decision config ID does not match slot")
	}
	decision.ConfigID = cluster.ConfigID
	certificate, err := encodeCertificate(cluster.ConfigID, decision)
	if err != nil {
		return err
	}
	c.mu.Lock()
	beforeTip := c.tip
	if decision.Slot <= c.floor {
		c.mu.Unlock()
		return nil
	}
	if existing, ok, err := c.loadDecidedLocked(decision.Slot); err != nil {
		c.mu.Unlock()
		return err
	} else if ok {
		if existing.Hash != decision.Proposal.Hash || !bytes.Equal(existing.Value, decision.Proposal.Value) {
			c.mu.Unlock()
			return fmt.Errorf("slot %d already decided with another value", decision.Slot)
		}
		if c.reconfigEnabled && decision.Slot == c.tip+1 {
			if err := c.advanceReconfigurationTipLocked(); err != nil {
				c.mu.Unlock()
				return err
			}
		}
		newTip := c.tip
		hook := c.tipAdvanceHook
		recovering := c.recovering
		c.mu.Unlock()
		if hook != nil && newTip > beforeTip && !recovering {
			hook(newTip)
		}
		return nil
	}
	value := DecidedValue{Slot: decision.Slot, Hash: decision.Proposal.Hash, Value: append([]byte(nil), decision.Proposal.Value...), Certificate: certificate}
	c.values[decision.Proposal.Hash] = append([]byte(nil), decision.Proposal.Value...)
	if seal, checkpoint, _ := DecodeCheckpointSeal(decision.Proposal.Value); checkpoint {
		c.sealedRoots[seal.RootHash] = SealedCheckpoint{CheckpointSeal: seal, DecisionSlot: decision.Slot}
	}
	c.putDecidedLocked(decision.Slot, value)
	c.durable[decision.Slot] = false
	c.logged[decision.Slot] = false
	if c.wal != nil {
		c.recordSlotAppendBytesLocked(decision.Slot, c.wal.AppendBytes())
	}
	if c.localMode {
		c.localUnloggedCount++
	}
	c.updateHashIndexLocked(decision.Proposal.Hash, decision.Slot)
	delete(c.recorders, decision.Slot)
	if c.reconfigEnabled {
		if err := c.advanceReconfigurationTipLocked(); err != nil {
			c.mu.Unlock()
			return err
		}
	} else {
		c.advanceTipLocked()
	}
	newTip := c.tip
	hook := c.tipAdvanceHook
	recovering := c.recovering
	listeners := append([]chan SlotValue(nil), c.listeners...)
	c.mu.Unlock()

	if hook != nil && newTip > beforeTip && !recovering {
		hook(newTip)
	}
	for _, listener := range listeners {
		select {
		case listener <- SlotValue{Slot: decision.Slot, Hash: decision.Proposal.Hash}:
		default:
		}
	}
	return nil
}

// advanceReconfigurationTipLocked applies controls only as they enter the
// contiguous prefix. Sparse certified slots stay buffered until their prefix
// arrives, preserving the normal 16-slot pipeline after a crash.
func (c *Core) validateScheduledValueLocked(slot Slot, value []byte) error {
	if c.isLeaderScheduleSlotLocked(slot) {
		order, scheduled, err := DecodeLeaderSchedule(value)
		if err != nil || !scheduled || !validateLeaderSchedule(c.clusterForSlotLocked(slot), order) {
			return fmt.Errorf("incompatible leader schedule history at slot %d", slot)
		}
	}
	return nil
}

func (c *Core) advanceReconfigurationTipLocked() error {
	before := c.tip
	defer func() {
		if c.tip != before {
			close(c.tipChanged)
			c.tipChanged = make(chan struct{})
		}
	}()
	for {
		decision, ok := c.decided[c.tip+1]
		if !ok {
			break
		}
		if err := c.validateScheduledValueLocked(c.tip+1, decision.Value); err != nil {
			return err
		}
		if bytes.HasPrefix(decision.Value, reconfigurationMagic) {
			decoded, err := decodeDecision(decision.Certificate)
			if err != nil {
				return err
			}
			decoded.Proposal.Value = decision.Value
			if err := c.validateFreezeBindingLocked(decoded); err != nil {
				return err
			}
			if err := c.applyReconfigurationLocked(decoded); err != nil {
				return err
			}
			if control, ok, _ := decodeReconfiguration(decision.Value); ok && control.Terminal {
				c.membershipVersion++
			}
		}
		c.tip++
		prevPrefix, _ := c.prefixHashLocked(c.tip - 1)
		c.prefixes[c.tip] = AdvancePrefixHash(prevPrefix, c.tip, decision.Hash)
		c.observeLeaderEpochLocked(c.tip)
	}
	return nil
}

// appendDecision writes metadata already validated when the value was installed.
func (c *Core) appendDecision(value DecidedValue) error {
	entry, err := validatedDecisionEntry(value)
	if err != nil {
		return err
	}
	preencoded, release := qlog.EncodeEntryPooled(entry)
	defer release()
	return c.appendDecisionPreencodedLocked(value, entry, preencoded)
}

func (c *Core) appendDecisionPreencodedLocked(value DecidedValue, entry qlog.Entry, preencoded []byte) error {
	if c.diskWAL != nil {
		if err := c.diskWAL.check(c.wal, value.Slot, int64(len(entry.Payload))+c.diskWAL.header); err != nil {
			return err
		}
	}
	loc, seq, err := c.wal.AppendPreencodedAtWithSeq(preencoded)
	if err != nil {
		return err
	}
	if c.diskWAL != nil {
		delete(c.diskWAL.pending, value.Slot)
	}
	if c.decisionLocs == nil {
		c.decisionLocs = make(map[Slot]qlog.EntryLocation)
	}
	c.decisionLocs[value.Slot] = loc
	if c.decisionSeq == nil {
		c.decisionSeq = make(map[Slot]uint64)
	}
	c.decisionSeq[value.Slot] = seq
	c.recordSlotAppendBytesLocked(value.Slot, c.wal.AppendBytes())
	return nil
}

func (c *Core) recordSlotAppendBytesLocked(slot Slot, appendBytes int64) {
	if slot == 0 {
		return
	}
	if c.slotAppendBytes == nil {
		c.slotAppendBytes = make(map[Slot]int64)
	}
	if appendBytes > c.slotAppendBytes[slot] {
		c.slotAppendBytes[slot] = appendBytes
	}
}

// SetTipAdvanceHook registers a callback invoked outside Core.mu whenever
// Core.Tip advances outside recovery. Passing nil clears any existing hook.
func (c *Core) SetTipAdvanceHook(hook func(Slot)) {
	c.mu.Lock()
	c.tipAdvanceHook = hook
	c.mu.Unlock()
}

// UnarchivedBytes returns the WAL bytes appended after archivedTip, clamped to
// [0, wal.Bytes()]. It returns 0 immediately when archivedTip >= Core.Tip(),
// and prunes tracked entries <= min(floor, archivedTip).
func (c *Core) UnarchivedBytes(archivedTip Slot) int64 {
	if c.wal == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	pruneThrough := min(c.floor, archivedTip)
	if pruneThrough > 0 {
		for slot := range c.slotAppendBytes {
			if slot <= pruneThrough {
				delete(c.slotAppendBytes, slot)
			}
		}
	}
	if archivedTip >= c.tip {
		return 0
	}
	currentAppendBytes := c.wal.AppendBytes()
	walBytes := c.wal.Bytes()
	var baseBytes int64
	if archivedTip <= c.floor {
		baseBytes = c.floorAppendBytes
	} else if b, ok := c.slotAppendBytes[archivedTip]; ok {
		baseBytes = b
	} else {
		baseBytes = c.floorAppendBytes
		var bestSlot Slot
		for slot, b := range c.slotAppendBytes {
			if slot <= archivedTip && slot > bestSlot {
				bestSlot = slot
				baseBytes = b
			}
		}
	}
	unarchived := currentAppendBytes - baseBytes
	if unarchived <= 0 {
		return 0
	}
	if unarchived > walBytes {
		return walBytes
	}
	return unarchived
}

// markDecisionLoggedLocked updates the small Local debt indicator while the
// caller holds c.mu. It lets the clean foreground path skip retained history.
func (c *Core) markDecisionLoggedLocked(slot Slot) {
	if c.isLoggedLocked(slot) {
		return
	}
	c.logged[slot] = true
	if c.localMode && c.localUnloggedCount > 0 {
		c.localUnloggedCount--
	}
}

// RecorderTip returns the highest slot represented by recovered durable ISR
// state, including a decision whose certificate marker may have been lost.
func (c *Core) RecorderTip() Slot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	tip := c.floor
	if c.tip > tip {
		tip = c.tip
	}
	for slot := range c.decided {
		if slot > tip {
			tip = slot
		}
	}
	for slot := range c.recorders {
		if slot > tip {
			tip = slot
		}
	}
	return tip
}

func (c *Core) highestKnownSlotLocked() Slot {
	tip := c.floor
	if c.tip > tip {
		tip = c.tip
	}
	for slot := range c.decided {
		if slot > tip {
			tip = slot
		}
	}
	for slot := range c.recorders {
		if slot > tip {
			tip = slot
		}
	}
	return tip
}

// RecoverThrough re-drives undecided slots from durable recorder state. It
// deliberately disables the leader fast path so a restarted leader cannot
// introduce a different highest-priority value for an old slot.
func (c *Core) RecoverThrough(ctx context.Context, through Slot) error {
	if c.observer {
		return ErrQuorumUnavailable
	}
	if err := c.acquireLocalExecution(ctx); err != nil {
		return err
	}
	if c.localMode {
		defer c.releaseLocalExecution()
	}
	return c.recoverThroughOwned(ctx, through)
}

// recoverThroughOwned is used when the caller already owns local execution or
// when ordinary clustered proposal internals recover a gap themselves.
func (c *Core) recoverThroughOwned(ctx context.Context, through Slot) error {
	if c.localMode {
		if through <= c.Tip() {
			return nil
		}
		needed, err := c.localRecoveryBytesOwned(through, "recover_through", 0, c.localCost.maxCheckpointCostBytes)
		if err != nil {
			return err
		}
		if err := c.localCapacityAdmissionOwned("recover_through", "checkpoint_required", needed, c.localCost.maxCheckpointCostBytes); err != nil {
			return err
		}
	}
	return c.recoverThroughOwnedAdmitted(ctx, through)
}

func (c *Core) recoverThroughOwnedAdmitted(ctx context.Context, through Slot) error {
	if c.observer {
		return ErrQuorumUnavailable
	}
	// A proposal may hold the last frontend permit while waiting for this gap.
	// Recovery must be able to re-drive it independently of the write pipeline.
	select {
	case c.recoveryGate <- struct{}{}:
		defer func() { <-c.recoveryGate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	for {
		tip := c.Tip()
		if tip >= through {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		slot := tip + 1
		var decision Decision
		if decided, ok := c.decision(slot); ok {
			var err error
			decision, err = decodeDecision(decided.Certificate)
			if err != nil {
				return fmt.Errorf("recover slot %d certificate: %w", slot, err)
			}
			decision.Proposal.Value = append([]byte(nil), decided.Value...)
		} else {
			if c.localMode {
				if err := c.validateLocalPendingISR(slot); err != nil {
					return err
				}
			}
			value, err := c.recoveryValue(ctx, slot)
			if err != nil {
				return fmt.Errorf("recover slot %d value: %w", slot, err)
			}
			decision, err = c.runSlot(ctx, slot, value, false)
			if err != nil {
				return fmt.Errorf("recover slot %d: %w", slot, err)
			}
		}
		if err := c.acceptDecisionDurable(decision); err != nil {
			return fmt.Errorf("persist recovered slot %d: %w", slot, err)
		}
		if c.Tip() < slot {
			return fmt.Errorf("recover slot %d made no checked prefix progress", slot)
		}
	}
}

func (c *Core) acquireLocalExecution(ctx context.Context) error {
	if !c.localMode {
		return nil
	}
	select {
	case c.localExecutionOwner <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Core) releaseLocalExecution() { <-c.localExecutionOwner }

func (c *Core) acquireLocalCheckpoint(ctx context.Context) error {
	select {
	case c.localCheckpointGate <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Core) releaseLocalCheckpoint() { <-c.localCheckpointGate }

// LocalCheckpointGuard serializes Local checkpoint lifecycles without blocking foreground operations.
type LocalCheckpointGuard struct {
	core   *Core
	scope  sync.RWMutex
	active atomic.Bool
	inUse  atomic.Bool
}

// WithLocalCheckpoint serializes Local checkpoint work before its caller drains foreground requests.
func (c *Core) WithLocalCheckpoint(ctx context.Context, fn func(*LocalCheckpointGuard) error) error {
	if !c.localMode || fn == nil {
		return errLocalCostsUnavailable
	}
	if err := c.acquireLocalCheckpoint(ctx); err != nil {
		return err
	}
	defer c.releaseLocalCheckpoint()
	guard := &LocalCheckpointGuard{core: c}
	guard.active.Store(true)
	defer func() {
		guard.scope.Lock()
		guard.active.Store(false)
		guard.scope.Unlock()
	}()
	return fn(guard)
}

func (c *Core) takeLocalRecordAttempt(attempts *int) bool {
	limit := c.localRecordAttemptLimit
	if limit == 0 {
		limit = 3
	}
	if *attempts >= limit {
		return false
	}
	(*attempts)++
	return true
}

func (c *Core) validateLocalPendingISR(slot Slot) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.validateLocalISRLocked(slot, c.recorders[slot], nil)
}

// validateLocalISRLocked accepts only reachable one-voter recorder states.
// Existing references must already resolve to retained, hash-matching values;
// incoming is permitted only for a reference introduced by this transition.
func (c *Core) validateLocalISRLocked(slot Slot, state ISR, incoming *Proposal) error {
	invalid := func(reason string) error {
		return fmt.Errorf("unsupported pending local ISR at slot %d: %s", slot, reason)
	}
	validRef := func(proposal *Proposal) error {
		if proposal == nil {
			return nil
		}
		if proposal.ProposerID != c.nodeID || len(proposal.Value) != 0 {
			return invalid("proposal reference is not value-stripped local state")
		}
		value, ok := c.values[proposal.Hash]
		if incoming != nil && sameProposal(proposal, incoming) && len(incoming.Value) != 0 {
			value, ok = incoming.Value, true
		}
		if !ok || len(value) == 0 || sha256.Sum256(value) != proposal.Hash {
			return invalid("proposal reference has no retained hash-matching value")
		}
		if _, err := c.localCost.estimate(len(value)); err != nil {
			return invalid("proposal value exceeds the supported Local cost bound")
		}
		return nil
	}
	for _, proposal := range []*Proposal{state.FirstCurrent, state.AggregateCurrent, state.AggregatePrior} {
		if err := validRef(proposal); err != nil {
			return err
		}
	}
	switch state.Step {
	case 0:
		if state.FirstCurrent != nil || state.AggregateCurrent != nil || state.AggregatePrior != nil {
			return invalid("step 0 requires an empty register")
		}
	case 4:
		if state.FirstCurrent == nil || state.AggregateCurrent == nil || state.AggregatePrior != nil || compareProposal(state.AggregateCurrent, state.FirstCurrent) < 0 {
			return invalid("step 4 requires F and A with A >= F and no P")
		}
	case 5:
		if state.FirstCurrent == nil || state.AggregateCurrent == nil || state.AggregatePrior == nil || !sameProposal(state.FirstCurrent, state.AggregateCurrent) || compareProposal(state.AggregatePrior, state.FirstCurrent) < 0 {
			return invalid("step 5 requires F = A and P >= F")
		}
	case 6:
		if state.FirstCurrent == nil || state.AggregateCurrent == nil || state.AggregatePrior == nil || !sameProposal(state.FirstCurrent, state.AggregateCurrent) || !sameProposal(state.FirstCurrent, state.AggregatePrior) {
			return invalid("step 6 requires F = A = P")
		}
	default:
		return invalid("step is not reachable by the local proposer")
	}
	return nil
}

func (c *Core) recoveryValue(ctx context.Context, slot Slot) ([]byte, error) {
	c.mu.RLock()
	state := c.recorders[slot]
	if proposal := maxProposal(maxProposal(state.FirstCurrent, state.AggregateCurrent), state.AggregatePrior); proposal != nil {
		value := append([]byte(nil), c.values[proposal.Hash]...)
		c.mu.RUnlock()
		if len(value) != 0 {
			return value, nil
		}
		cluster := *c.config
		if c.reconfigEnabled {
			cluster = c.clusterForSlot(slot)
		}
		sources := make([]NodeID, len(cluster.Members))
		for i := range cluster.Members {
			sources[i] = cluster.Members[i].ID
		}
		if err := c.hydrateProposal(ctx, proposal, sources...); err != nil {
			return nil, err
		}
		return proposal.Value, nil
	}
	c.mu.RUnlock()
	if c.isLeaderScheduleSlot(slot) {
		order, err := c.calculateLeaderSchedule(slot)
		if err != nil {
			return nil, err
		}
		return EncodeLeaderSchedule(order)
	}
	seed := sha256.Sum256([]byte(fmt.Sprintf("rhiza-recovery:%s:%d", c.nodeID, slot)))
	var nonce [ReadBarrierNonceSize]byte
	copy(nonce[:], seed[:])
	return EncodeReadBarrier(nonce), nil
}

func (c *Core) validateDecision(decision Decision) error {
	return c.validateDecisionForRecovery(decision, false)
}

// Call with c.mu held once the decision is next in the certified prefix.
func (c *Core) validateFreezeBindingLocked(decision Decision) error {
	control, ok, err := decodeReconfiguration(decision.Proposal.Value)
	if err != nil || !ok || control.Terminal {
		return err
	}
	expected := decision.Proposal.Hash
	var active ValueHash
	hasActive := false
	if state := c.reconfiguration; state != nil && decision.Slot > state.freeze && decision.Slot < state.terminal {
		active = state.id
		hasActive = true
	}
	for _, summary := range decision.Summaries {
		if summary.ReconfigurationID != expected && !(hasActive && summary.ReconfigurationID == active) {
			return fmt.Errorf("freeze quorum lacks reconfiguration capability")
		}
	}
	return nil
}

func (c *Core) validateDecisionForRecovery(decision Decision, allowMissingLeader bool) error {
	if err := c.checkValue(decision.Proposal.Value); err != nil {
		return err
	}
	if decision.Slot == 0 || sha256.Sum256(decision.Proposal.Value) != decision.Proposal.Hash {
		return fmt.Errorf("invalid QuePaxa decision value")
	}
	if order, schedule, err := DecodeLeaderSchedule(decision.Proposal.Value); err != nil {
		return fmt.Errorf("decode leader schedule: %w", err)
	} else if schedule && (!c.isLeaderScheduleSlot(decision.Slot) || !(func() bool {
		if c.reconfigEnabled {
			return validateLeaderSchedule(c.clusterForSlot(decision.Slot), order)
		}
		return c.validateLeaderSchedule(order)
	})()) {
		return fmt.Errorf("invalid QuePaxa leader schedule")
	}
	if _, err := DecodeReadBarrier(decision.Proposal.Value); err != nil {
		return fmt.Errorf("decode read barrier: %w", err)
	}
	cluster := c.clusterForSlot(decision.Slot)
	if decision.ConfigID != 0 && decision.ConfigID != cluster.ConfigID {
		return fmt.Errorf("decision config ID does not match slot")
	}
	members := cluster.MemberSet()
	seen := make(map[NodeID]struct{}, len(decision.Summaries))
	for _, summary := range decision.Summaries {
		if _, ok := members[summary.RecorderID]; !ok {
			return fmt.Errorf("decision contains non-member recorder %q", summary.RecorderID)
		}
		if _, duplicate := seen[summary.RecorderID]; duplicate {
			return fmt.Errorf("decision contains duplicate recorder %q", summary.RecorderID)
		}
		seen[summary.RecorderID] = struct{}{}
		if summary.Step != decision.Step {
			return fmt.Errorf("decision mixes QuePaxa steps")
		}
	}
	if len(seen) < cluster.QuorumSize() {
		return ErrQuorumUnavailable
	}
	if control, controlOK, err := decodeReconfiguration(decision.Proposal.Value); err != nil {
		return err
	} else if controlOK {
		if !c.reconfigEnabled {
			return fmt.Errorf("reconfiguration control is disabled")
		}
		if !control.Terminal {
			c.mu.RLock()
			contiguous := decision.Slot == c.tip+1
			if contiguous {
				err = c.validateFreezeBindingLocked(decision)
			}
			c.mu.RUnlock()
			if err != nil {
				return err
			}
		} else {
			c.mu.RLock()
			freezeHash, known := c.decisionHashLocked(control.Freeze)
			c.mu.RUnlock()
			if known {
				for _, summary := range decision.Summaries {
					if summary.ReconfigurationID != freezeHash {
						return fmt.Errorf("terminal quorum does not bind its freeze")
					}
				}
			}
		}
	}

	switch decision.Step % 4 {
	case 0:
		order, err := c.LeaderOrder(decision.Slot)
		if err != nil {
			c.mu.RLock()
			epoch, start, exploration := c.checkpointEpochLocked(decision.Slot - 1)
			controlSlot := start
			if epoch > 0 {
				controlSlot += Slot(epoch-1) * leaderEpochSize
			}
			knownControl := c.isDecidedLocked(controlSlot)
			missingControl := epoch >= exploration && !knownControl
			c.mu.RUnlock()
			if !allowMissingLeader || !missingControl {
				return err
			}
		}
		if decision.Step != 4 || (len(order) > 0 && decision.Proposal.ProposerID != order[0]) || decision.Proposal.Priority != highestPriority {
			return fmt.Errorf("invalid QuePaxa fast-path decision")
		}
		for _, summary := range decision.Summaries {
			if summary.FirstCurrent == nil || summary.FirstCurrent.Priority != highestPriority || !sameProposal(summary.FirstCurrent, &decision.Proposal) {
				return fmt.Errorf("invalid QuePaxa fast-path quorum")
			}
		}
	case 2:
		if !sameProposal(maxPrior(decision.Summaries), &decision.Proposal) {
			return fmt.Errorf("invalid QuePaxa phase-2 decision")
		}
	default:
		return fmt.Errorf("QuePaxa cannot decide in phase %d", decision.Step%4)
	}
	return nil
}

func (c *Core) decision(slot Slot) (DecidedValue, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	decision, ok, err := c.loadDecidedLocked(slot)
	if err != nil {
		return DecidedValue{}, false
	}
	return decision, ok
}

func decodeDecision(certificate []byte) (Decision, error) {
	_, decision, err := decodeCertificate(certificate)
	return decision, err
}

// AcceptCertifiedValue binds catch-up metadata to its certificate before mutation.
func (c *Core) AcceptCertifiedValue(value DecidedValue) error {
	if c.localMode {
		return errLocalExternalMutation
	}
	return c.AcceptCertifiedValues([]DecidedValue{value})
}

// AcceptCertifiedValueForAck installs a proposer-returned decision. A voter
// already named by its durable recorder certificate does not need a second
// local disk barrier; every other voter persists the decision before ACK.
func (c *Core) AcceptCertifiedValueForAck(value DecidedValue) error {
	if c.localMode {
		return errLocalExternalMutation
	}
	decision, err := c.certifiedDecision(value)
	if err != nil {
		return err
	}
	for _, summary := range decision.Summaries {
		cluster := *c.config
		if c.reconfigEnabled {
			cluster = c.clusterForSlot(value.Slot)
		}
		if summary.RecorderID == c.nodeID && len(cluster.Members) > 1 {
			c.mu.RLock()
			state := c.recorders[value.Slot]
			recorded := sameProposal(state.FirstCurrent, &decision.Proposal) ||
				sameProposal(state.AggregateCurrent, &decision.Proposal) ||
				sameProposal(state.AggregatePrior, &decision.Proposal)
			durable := c.isValueDurableLocked(value.Hash)
			c.mu.RUnlock()
			if recorded && durable {
				return c.AcceptCertifiedHints([]DecidedValue{value})
			}
		}
	}
	return c.AcceptCertifiedValue(value)
}

// AcceptCertifiedValues validates and persists a catch-up page with one sync.
func (c *Core) AcceptCertifiedValues(values []DecidedValue) error {
	if c.localMode {
		return errLocalExternalMutation
	}
	return c.acceptCertifiedValues(values, true)
}

// AcceptCertifiedHints installs an on-demand page without adding a frontend
// disk barrier; the source recorder quorum remains durable.
func (c *Core) AcceptCertifiedHints(values []DecidedValue) error {
	if c.localMode {
		return errLocalExternalMutation
	}
	return c.acceptCertifiedValues(values, false)
}

func (c *Core) acceptCertifiedValues(values []DecidedValue, durable bool) error {
	if c.reconfigEnabled {
		return c.acceptReconfigurationValues(values, durable)
	}
	decisions := make([]Decision, len(values))
	for i, value := range values {
		decision, err := c.certifiedDecision(value)
		if err != nil {
			return err
		}
		decisions[i] = decision
	}
	unlock := c.lockDecisionSlots(values)
	defer unlock()
	c.mu.RLock()
	for _, decision := range decisions {
		if err := c.compactedErrorLocked(decision.Slot); err != nil {
			c.mu.RUnlock()
			return err
		}
	}
	c.mu.RUnlock()
	slots := make([]Slot, 0, len(values))
	for i, value := range values {
		decision := decisions[i]
		if err := c.acceptDecision(decision); err != nil {
			return err
		}
		if durable {
			c.mu.Lock()
			if err := c.compactedErrorLocked(decision.Slot); err != nil {
				c.mu.Unlock()
				return err
			}
			if !c.isLoggedLocked(decision.Slot) {
				if err := c.appendDecision(value); err != nil {
					c.mu.Unlock()
					return err
				}
				c.markDecisionLoggedLocked(decision.Slot)
			}
			c.mu.Unlock()
		}
		slots = append(slots, decision.Slot)
	}
	if !durable || len(slots) == 0 {
		return nil
	}
	if err := c.syncWriteDurable(context.Background()); err != nil {
		return err
	}
	c.mu.Lock()
	for _, slot := range slots {
		if slot > c.durableThrough {
			c.durable[slot] = true
		}
		delete(c.pendingDecisionSeq, slot)
		if hash, ok := c.decisionHashLocked(slot); ok {
			c.valueDurable[hash] = true
			delete(c.pendingValueSeq, hash)
		}
	}
	c.advanceDurableThroughLocked()
	c.evictColdDecisionsLocked()
	c.mu.Unlock()
	return nil
}

func (c *Core) acceptReconfigurationValues(values []DecidedValue, durable bool) error {
	values = append([]DecidedValue(nil), values...)
	sort.Slice(values, func(i, j int) bool { return values[i].Slot < values[j].Slot })
	for _, value := range values {
		if _, control, err := decodeReconfiguration(value.Value); err != nil {
			return err
		} else if control {
			durable = true
		}
	}
	unlock := c.lockDecisionSlots(values)
	defer unlock()
	slots := make([]Slot, 0, len(values))
	for _, value := range values {
		decision, err := c.certifiedDecision(value)
		if err != nil {
			return err
		}
		if err := c.acceptDecision(decision); err != nil {
			return err
		}
		if durable {
			c.mu.Lock()
			if err := c.compactedErrorLocked(decision.Slot); err != nil {
				c.mu.Unlock()
				return err
			}
			if !c.isLoggedLocked(decision.Slot) {
				if err := c.appendDecision(value); err != nil {
					c.mu.Unlock()
					return err
				}
				c.markDecisionLoggedLocked(decision.Slot)
			}
			c.mu.Unlock()
			if control, ok, _ := decodeReconfiguration(value.Value); ok && control.Terminal {
				if err := c.ensureDurableLocked(decision.Slot); err != nil {
					return err
				}
			}
		}
		slots = append(slots, decision.Slot)
	}
	if !durable || len(slots) == 0 {
		return nil
	}
	if err := c.syncWriteDurable(context.Background()); err != nil {
		return err
	}
	c.mu.Lock()
	for _, slot := range slots {
		if slot > c.durableThrough {
			c.durable[slot] = true
		}
		delete(c.pendingDecisionSeq, slot)
		if hash, ok := c.decisionHashLocked(slot); ok {
			c.valueDurable[hash] = true
			delete(c.pendingValueSeq, hash)
		}
	}
	c.advanceDurableThroughLocked()
	c.evictColdDecisionsLocked()
	c.mu.Unlock()
	return nil
}

func (c *Core) validateDecisionAtFloor(decision Decision) error {
	c.mu.RLock()
	covered := decision.Slot <= c.floor
	c.mu.RUnlock()
	return c.validateDecisionForRecovery(decision, covered)
}

func (c *Core) lockDecisionSlots(values []DecidedValue) func() {
	indexes := make([]int, 0, len(values))
	seen := make(map[int]struct{}, len(values))
	for _, value := range values {
		index := int(uint64(value.Slot) % uint64(len(c.recordLocks)))
		if _, ok := seen[index]; ok {
			continue
		}
		seen[index] = struct{}{}
		indexes = append(indexes, index)
	}
	sort.Ints(indexes)
	for _, index := range indexes {
		c.recordLocks[index].Lock()
	}
	return func() {
		for i := len(indexes) - 1; i >= 0; i-- {
			c.recordLocks[indexes[i]].Unlock()
		}
	}
}

func (c *Core) rejectCompacted(slot Slot) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.compactedErrorLocked(slot)
}

func (c *Core) compactedErrorLocked(slot Slot) error {
	if slot <= c.floor {
		return fmt.Errorf("%w: slot %d is at or below floor %d", ErrCompacted, slot, c.floor)
	}
	return nil
}

func (c *Core) updateHashIndexLocked(hash ValueHash, slot Slot) {
	if current, ok := c.byHash[hash]; !ok || slot < current {
		c.byHash[hash] = slot
	}
}

func (c *Core) certifiedDecision(value DecidedValue) (Decision, error) {
	decision, err := c.decodeCertifiedMetadata(value)
	if err != nil {
		return Decision{}, err
	}
	decision.Proposal.Value = bytes.Clone(value.Value)
	return decision, nil
}

// decodeCertifiedMetadata verifies the payload but leaves Proposal.Value
// unset so the caller can attach an independently owned buffer if needed.
func (c *Core) decodeCertifiedMetadata(value DecidedValue) (Decision, error) {
	configID, decision, err := decodeCertificate(value.Certificate)
	if err != nil {
		return Decision{}, err
	}
	cluster := *c.config
	if c.reconfigEnabled {
		cluster = c.clusterForSlot(value.Slot)
	}
	if configID != cluster.ConfigID || decision.Slot != value.Slot || decision.Proposal.Hash != value.Hash || sha256.Sum256(value.Value) != value.Hash {
		return Decision{}, fmt.Errorf("catch-up value does not match QuePaxa certificate: certificate config=%d slot=%d local config=%d value slot=%d", configID, decision.Slot, cluster.ConfigID, value.Slot)
	}
	decision.ConfigID = configID
	return decision, nil
}

// CertifiedValue returns a decided value even if an earlier slot is still missing.
func (c *Core) CertifiedValue(slot Slot) (DecidedValue, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	value, ok, err := c.loadDecidedLocked(slot)
	if err != nil || !ok {
		return DecidedValue{}, false
	}
	value.Value = append([]byte(nil), value.Value...)
	value.Certificate = append([]byte(nil), value.Certificate...)
	return value, true
}

func (c *Core) DecidedSlot(value []byte) (Slot, bool) {
	decision, ok := c.decisionByValue(sha256.Sum256(value), value)
	return decision.Slot, ok
}

func (c *Core) Learn(ctx context.Context, from Slot) (<-chan SlotValue, error) {
	ch := make(chan SlotValue, 100)
	c.mu.Lock()
	c.listeners = append(c.listeners, ch)
	if from <= c.evictedThrough && len(c.cold) > 0 {
		start := 0
		if from > c.coldBase {
			start = int(from - c.coldBase)
		}
		for i := start; i < len(c.cold); i++ {
			entry := c.cold[i]
			if entry.loc.Length <= 0 {
				continue
			}
			select {
			case ch <- SlotValue{Slot: c.coldBase + Slot(i), Hash: entry.hash}:
			default:
			}
		}
	}
	for slot, value := range c.decided {
		if slot >= from {
			select {
			case ch <- SlotValue{Slot: slot, Hash: value.Hash}:
			default:
			}
		}
	}
	c.mu.Unlock()
	go func() {
		<-ctx.Done()
		c.mu.Lock()
		for i, listener := range c.listeners {
			if listener == ch {
				c.listeners = append(c.listeners[:i], c.listeners[i+1:]...)
				break
			}
		}
		c.mu.Unlock()
	}()
	return ch, nil
}

func (c *Core) DecisionsFrom(from Slot, limit int) ([]DecidedValue, Slot, error) {
	if from == 0 {
		from = 1
	}
	if limit <= 0 {
		limit = 256
	}
	return c.decisionsFromBounded(from, limit, int(^uint(0)>>1))
}

// DecisionsFromBounded returns a contiguous decision prefix bounded by both
// item count and the combined Value and Certificate payload bytes.
func (c *Core) DecisionsFromBounded(from Slot, itemLimit, payloadByteLimit int) ([]DecidedValue, Slot, error) {
	if from == 0 {
		from = 1
	}
	if itemLimit <= 0 || payloadByteLimit <= 0 {
		return nil, 0, fmt.Errorf("decision item and payload limits must be positive")
	}
	return c.decisionsFromBounded(from, itemLimit, payloadByteLimit)
}

func (c *Core) decisionsFromBounded(from Slot, itemLimit, payloadByteLimit int) ([]DecidedValue, Slot, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if from <= c.floor {
		return nil, c.tip, fmt.Errorf("%w: requested slot %d is at or below floor %d", ErrCompacted, from, c.floor)
	}
	capacity := 0
	if from <= c.tip {
		capacity = min(itemLimit, 1024)
		if remaining := c.tip - from; remaining < Slot(capacity-1) {
			capacity = int(remaining) + 1
		}
	}
	page := make([]DecidedValue, 0, capacity)
	usedBytes := 0
	for slot := from; slot <= c.tip && len(page) < itemLimit; {
		decision, ok, err := c.loadDecidedLocked(slot)
		if err != nil {
			return nil, c.tip, err
		}
		if !ok {
			return nil, 0, fmt.Errorf("decision gap at slot %d", slot)
		}
		remaining := payloadByteLimit - usedBytes
		if len(decision.Value) > remaining || len(decision.Certificate) > remaining-len(decision.Value) {
			if len(page) == 0 {
				return nil, c.tip, fmt.Errorf("decision %d exceeds bounded payload limit of %d bytes", slot, payloadByteLimit)
			}
			break
		}
		decision.Value = append([]byte(nil), decision.Value...)
		decision.Certificate = append([]byte(nil), decision.Certificate...)
		page = append(page, decision)
		usedBytes += len(decision.Value)
		usedBytes += len(decision.Certificate)
		if slot == c.tip {
			break
		}
		slot++
	}
	return page, c.tip, nil
}

func (c *Core) Tip() Slot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.tip
}

func (c *Core) PrefixHash(slot Slot) ([32]byte, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.prefixHashLocked(slot)
}

// DurablePrefix synchronizes every retained decision through through and
// returns the authenticated decision-prefix hash. Reconfiguration mode keeps
// the whole WAL, so a compacted floor is deliberately rejected here.
func (c *Core) DurablePrefix(through Slot) ([32]byte, error) {
	if c.localMode {
		if err := c.acquireLocalExecution(context.Background()); err != nil {
			return [32]byte{}, err
		}
		defer c.releaseLocalExecution()
		if err := c.localValidateDecisionPrefixOwned(through); err != nil {
			return [32]byte{}, err
		}
		missing, err := c.localMissingDecisionBytesOwned(0, through)
		if err != nil {
			return [32]byte{}, err
		}
		if missing != 0 {
			if err := c.localCapacityAdmissionOwned("durable_prefix", "checkpoint_required", missing, c.localCost.maxCheckpointCostBytes); err != nil {
				return [32]byte{}, err
			}
		}
	}
	return c.durablePrefixOwned(through)
}

func (c *Core) durablePrefixOwned(through Slot) ([32]byte, error) {
	if through == 0 {
		return [32]byte{}, nil
	}
	c.mu.RLock()
	if through > c.tip {
		c.mu.RUnlock()
		return [32]byte{}, fmt.Errorf("prefix %d is not decided", through)
	}
	if through <= c.floor {
		c.mu.RUnlock()
		return [32]byte{}, ErrCompacted
	}
	c.mu.RUnlock()
	for slot := Slot(1); slot <= through; slot++ {
		if err := c.ensureDurable(slot); err != nil {
			return [32]byte{}, err
		}
	}
	hash, ok := c.PrefixHash(through)
	if !ok {
		return [32]byte{}, fmt.Errorf("prefix %d is unavailable", through)
	}
	return hash, nil
}

// WaitTip waits until all decisions through slot are contiguous.
func (c *Core) WaitTip(ctx context.Context, slot Slot) error {
	for {
		c.mu.RLock()
		if c.tip >= slot {
			c.mu.RUnlock()
			return nil
		}
		changed := c.tipChanged
		c.mu.RUnlock()
		if localtesthooks.Enabled {
			localtesthooks.Hit("core:wait-tip:waiting")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

func (c *Core) NodeID() NodeID { return c.nodeID }
func (c *Core) ConfigID() uint {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.clusterForSlotLocked(c.tip + 1).ConfigID
}

func (c *Core) IsDecided(slot Slot) bool {
	_, ok := c.decision(slot)
	return ok
}

func (c *Core) IsQuorum(receipts []Receipt) bool {
	seen := make(map[NodeID]struct{}, len(receipts))
	cluster := c.CurrentCluster()
	members := cluster.MemberSet()
	for _, receipt := range receipts {
		if receipt.Accepted {
			if _, ok := members[receipt.NodeID]; ok {
				seen[receipt.NodeID] = struct{}{}
			}
		}
	}
	return len(seen) >= cluster.QuorumSize()
}

func (c *Core) recover() error {
	c.mu.Lock()
	c.recovering = true
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.recovering = false
		c.mu.Unlock()
	}()
	var prepared []CheckpointSeal
	var previousManagedMarker *CheckpointSeal
	var runningBytes int64
	if err := c.wal.ScanWithLocation(func(entry qlog.Entry, loc qlog.EntryLocation) error {
		runningBytes += int64(loc.Length)
		switch entry.Type {
		case qlog.EntryCheckpoint:
			base, decodeErr := decodeConsensusBase(entry.Payload)
			if decodeErr == nil {
				c.mu.Lock()
				decodeErr = c.installGenerationAnchorBaseLocked(base.GenerationAnchorHash)
				if decodeErr == nil {
					decodeErr = c.installMembershipBaseLocked(base)
				}
				c.mu.Unlock()
			}
			c.mu.RLock()
			configID := c.clusterForSlotLocked(base.ClosedThrough + 1).ConfigID
			leaderEpoch := c.leaderEpochKeyLocked(base.ClosedThrough + 1)
			c.mu.RUnlock()
			if decodeErr != nil || base.ConfigID != configID || uint64(base.ClosedThrough) != entry.Slot || base.RecoveryRoot != entry.Hash || base.LeaderEpoch != leaderEpoch || !c.validateCheckpointLeaderOrders(base.ClosedThrough, base.NextLeaderOrder, base.FollowingLeaderOrder) {
				if decodeErr == nil {
					decodeErr = fmt.Errorf("consensus base identity mismatch")
				}
				return fmt.Errorf("recover consensus base: %w", decodeErr)
			}
			c.mu.Lock()
			c.installBaseLocked(base)
			c.floorAppendBytes = runningBytes
			c.mu.Unlock()
		case qlog.EntryCheckpointVerified:
			seal, checkpoint, decodeErr := DecodeCheckpointSeal(entry.Payload)
			if decodeErr == nil && checkpoint {
				_, decodeErr = c.checkpointMembershipForSeal(seal)
			}
			// The marker's wire identity is checked in WAL order here. Epoch,
			// membership and leader-order checks depend on certified membership
			// history, which is replayed only after this scan; validate local
			// recovered-cut consistency below at the marker's own cut.
			if decodeErr != nil || !checkpoint || uint64(seal.Index) != entry.Slot || seal.RootHash != entry.Hash {
				if decodeErr == nil {
					decodeErr = fmt.Errorf("checkpoint verification identity mismatch")
				}
				return fmt.Errorf("recover verified checkpoint: %w", decodeErr)
			}
			if c.managedAppendOnly != nil {
				if previousManagedMarker != nil && (seal.Index < previousManagedMarker.Index || seal.Index == previousManagedMarker.Index && seal.RootHash != previousManagedMarker.RootHash) {
					return fmt.Errorf("recover verified checkpoint: managed marker ordering or identity regressed")
				}
				copy := seal
				previousManagedMarker = &copy
			}
			prepared = append(prepared, seal)
		case qlog.EntryProposal:
			if err := c.checkValue(entry.Payload); err != nil {
				return fmt.Errorf("recover QuePaxa proposal: %w", err)
			}
			if len(entry.Payload) == 0 || sha256.Sum256(entry.Payload) != entry.Hash {
				return fmt.Errorf("recover QuePaxa value identity mismatch")
			}
			c.values[entry.Hash] = entry.Payload
			c.valueDurable[entry.Hash] = true
		case qlog.EntryReceipt:
			persisted, err := decodeRecorderEntry(entry.Payload)
			if err != nil {
				return fmt.Errorf("recover QuePaxa ISR: %w", err)
			}
			for _, proposal := range []*Proposal{persisted.State.FirstCurrent, persisted.State.AggregateCurrent, persisted.State.AggregatePrior} {
				if proposal != nil && len(proposal.Value) != 0 {
					if err := c.checkValue(proposal.Value); err != nil {
						return fmt.Errorf("recover QuePaxa ISR value: %w", err)
					}
				}
			}
			if persisted.Reconfiguration && !c.reconfigEnabled {
				return fmt.Errorf("recover QuePaxa ISR: WAL requires reconfiguration protocol")
			}
			c.reconfigWAL = c.reconfigWAL || persisted.Reconfiguration
			if persisted.Slot == 0 {
				return nil
			}
			c.mu.Lock()
			if !c.isDecidedLocked(persisted.Slot) {
				c.recorders[persisted.Slot] = persisted.State
			}
			c.mu.Unlock()
		case qlog.EntryDecide:
			if !bytes.HasPrefix(entry.Payload, decisionEntryMagic) {
				return fmt.Errorf("recover QuePaxa decision: unknown WAL record format")
			}
			decision, certificate, err := decodeStoredDecision(entry.Payload[len(decisionEntryMagic):], entry.Slot, entry.Hash)
			if err != nil {
				return err
			}
			if !c.reconfigEnabled && decision.ConfigID != c.config.ConfigID {
				return fmt.Errorf("recover QuePaxa decision identity mismatch")
			}
			value := decision.Proposal.Value
			if c.reconfigEnabled {
				if err := c.checkValue(value); err != nil {
					return err
				}
			} else {
				if err := c.validateDecisionForRecovery(decision, true); err != nil {
					return fmt.Errorf("recover QuePaxa decision: %w", err)
				}
			}
			c.mu.Lock()
			if existing, ok := c.decided[decision.Slot]; ok && existing.Hash != decision.Proposal.Hash {
				c.mu.Unlock()
				return fmt.Errorf("conflicting decisions at slot %d", decision.Slot)
			}
			c.putDecidedLocked(decision.Slot, DecidedValue{Slot: decision.Slot, Hash: decision.Proposal.Hash, Value: value, Certificate: certificate})
			if c.decisionLocs == nil {
				c.decisionLocs = make(map[Slot]qlog.EntryLocation)
			}
			c.decisionLocs[decision.Slot] = loc
			c.values[decision.Proposal.Hash] = value
			c.valueDurable[decision.Proposal.Hash] = true
			if seal, checkpoint, _ := DecodeCheckpointSeal(value); checkpoint {
				c.sealedRoots[seal.RootHash] = SealedCheckpoint{CheckpointSeal: seal, DecisionSlot: decision.Slot}
			}
			c.durable[decision.Slot] = true
			c.logged[decision.Slot] = true
			if decision.Slot > c.floor {
				c.recordSlotAppendBytesLocked(decision.Slot, runningBytes)
			}
			c.updateHashIndexLocked(decision.Proposal.Hash, decision.Slot)
			delete(c.recorders, decision.Slot)
			c.mu.Unlock()
			if err := c.advanceRecoveredPrefix(); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	c.mu.RLock()
	pending := make([]Slot, 0, len(c.decided))
	for slot := range c.decided {
		if slot > c.tip {
			pending = append(pending, slot)
		}
	}
	c.mu.RUnlock()
	slices.Sort(pending)
	for _, slot := range pending {
		c.mu.RLock()
		value, ok, err := c.loadDecidedLocked(slot)
		c.mu.RUnlock()
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		decision, err := c.certifiedDecision(value)
		if err != nil {
			return err
		}
		if err := c.validateDecisionForRecovery(decision, true); err != nil {
			return fmt.Errorf("recover QuePaxa decision: %w", err)
		}
	}
	if c.managedAppendOnly == nil {
		for _, seal := range prepared {
			if err := c.validateRecoveredPreparedCheckpoint(seal); err != nil {
				return fmt.Errorf("recover verified checkpoint: %w", err)
			}
			c.mu.Lock()
			if root, exists := c.preparedCheckpoints[seal.Index]; exists && root != seal.RootHash {
				c.mu.Unlock()
				return fmt.Errorf("recover verified checkpoint: conflicting roots at index %d", seal.Index)
			}
			c.preparedCheckpoints[seal.Index] = seal.RootHash
			c.mu.Unlock()
		}
	}
	if c.reconfigEnabled {
		c.mu.Lock()
		c.membershipVersion = uint64(len(c.configHistory) - 1)
		c.mu.Unlock()
	}
	c.mu.Lock()
	c.recovering = false
	c.advanceDurableThroughLocked()
	c.evictColdDecisionsLocked()
	c.mu.Unlock()
	return nil
}

func (c *Core) advanceRecoveredPrefix() error {
	for {
		c.mu.RLock()
		value, ok := c.decided[c.tip+1]
		tip := c.tip
		c.mu.RUnlock()
		if !ok {
			return nil
		}
		decision, err := c.certifiedDecision(value)
		if err != nil {
			return err
		}
		if err := c.validateDecisionForRecovery(decision, true); err != nil {
			return fmt.Errorf("recover QuePaxa decision: %w", err)
		}
		c.mu.Lock()
		if c.tip != tip {
			c.mu.Unlock()
			continue
		}
		if c.reconfigEnabled {
			if err := c.validateScheduledValueLocked(decision.Slot, decision.Proposal.Value); err != nil {
				c.mu.Unlock()
				return fmt.Errorf("recover reconfiguration: %w", err)
			}
			if err := c.validateFreezeBindingLocked(decision); err != nil {
				c.mu.Unlock()
				return fmt.Errorf("recover reconfiguration: %w", err)
			}
			if err := c.applyReconfigurationLocked(decision); err != nil {
				c.mu.Unlock()
				return fmt.Errorf("recover reconfiguration: %w", err)
			}
			c.tip = decision.Slot
			prevPrefix, _ := c.prefixHashLocked(c.tip - 1)
			c.prefixes[c.tip] = AdvancePrefixHash(prevPrefix, c.tip, decision.Proposal.Hash)
			c.observeLeaderEpochLocked(c.tip)
		} else {
			c.advanceTipLocked()
		}
		c.advanceDurableThroughLocked()
		c.evictColdDecisionsLocked()
		c.mu.Unlock()
	}
}

func (c *Core) leaderEpochKeyLocked(slot Slot) uint64 {
	if c.reconfigEnabled {
		start := c.configEpochStartLocked(slot)
		return uint64(start + (slot-start)/leaderEpochSize*leaderEpochSize)
	}
	return leaderEpoch(slot)
}

func (c *Core) observeLeaderEpochLocked(slot Slot) {
	position := slot
	if c.reconfigEnabled {
		position = slot - c.configEpochStartLocked(slot) + 1
	}
	if position%leaderEpochSize != 0 {
		return
	}
	epoch := c.leaderEpochKeyLocked(slot)
	if started, ok := c.epochStart[epoch]; ok {
		if order, err := c.leaderOrderLocked(slot); err == nil {
			timing := c.timings[order[0]]
			duration := c.now().Sub(started)
			if timing.samples == 0 {
				timing.average = duration
			} else {
				timing.average = (timing.average + duration) / 2
			}
			timing.samples++
			c.timings[order[0]] = timing
		}
		delete(c.epochStart, epoch)
	}
}

func (c *Core) advanceTipLocked() {
	before := c.tip
	for {
		decision, ok := c.decided[c.tip+1]
		if !ok {
			break
		}
		c.tip++
		prevPrefix, _ := c.prefixHashLocked(c.tip - 1)
		c.prefixes[c.tip] = AdvancePrefixHash(prevPrefix, c.tip, decision.Hash)
		c.observeLeaderEpochLocked(c.tip)
	}
	if c.tip != before {
		close(c.tipChanged)
		c.tipChanged = make(chan struct{})
	}
}

func (c *Core) StartPeriodicSync(ctx context.Context, interval time.Duration) {
	c.periodicMu.Lock()
	if c.periodic != nil {
		c.periodic()
		c.periodicWG.Wait()
	}
	ctx, c.periodic = context.WithCancel(ctx)
	c.periodicWG.Add(1)
	c.periodicMu.Unlock()
	go func() {
		defer c.periodicWG.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				err := c.syncWALAndPromote()
				c.healthMu.Lock()
				c.periodicErr = err
				c.healthMu.Unlock()
			}
		}
	}()
}

// Health reports background durability failures that would otherwise be
// invisible until shutdown.
func (c *Core) Health() error {
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	return c.periodicErr
}

// StopPeriodicSync waits until the background loop no longer uses the WAL.
func (c *Core) StopPeriodicSync() {
	c.periodicMu.Lock()
	if c.periodic != nil {
		c.periodic()
		c.periodic = nil
	}
	c.periodicMu.Unlock()
	c.periodicWG.Wait()
}
