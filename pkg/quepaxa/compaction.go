package quepaxa

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/mrchypark/rhiza/pkg/qlog"
)

// RestoreCheckpointBase installs an object-store recovery floor only after
// verifying both the checkpoint bytes and the consensus certificate that
// sealed that exact root.
func (c *Core) RestoreCheckpointBase(ctx context.Context, seal CheckpointSeal, certified DecidedValue) error {
	if c.localMode {
		return errLocalExternalMutation
	}
	if c.Tip() >= seal.Index {
		return fmt.Errorf("invalid checkpoint recovery base")
	}
	if err := c.ValidateCheckpointBase(ctx, seal, certified); err != nil {
		return err
	}
	leaderEpoch := leaderEpoch(seal.Index + 1)
	if verifier, err := c.checkpointMembershipForSeal(seal); err == nil && verifier != nil {
		verifier.mu.RLock()
		leaderEpoch = verifier.leaderEpochKeyLocked(seal.Index + 1)
		verifier.mu.RUnlock()
	}
	base := consensusBase{ConfigID: seal.ConfigID, ClosedThrough: seal.Index, PrefixHash: seal.PrefixHash, RecoveryRoot: seal.RootHash, LeaderEpoch: leaderEpoch, NextLeaderOrder: append([]NodeID(nil), seal.NextLeaderOrder...), FollowingLeaderOrder: append([]NodeID(nil), seal.FollowingLeaderOrder...), Membership: cloneMembershipPointer(seal.Membership), GenerationAnchorHash: seal.GenerationAnchorHash}
	payload, err := json.Marshal(base)
	if err != nil {
		return err
	}
	var advancedTip Slot
	var tipHook func(Slot)
	defer func() {
		if tipHook != nil && advancedTip != 0 {
			tipHook(advancedTip)
		}
	}()
	c.checkpointMu.Lock()
	defer c.checkpointMu.Unlock()
	c.lockCompactionBarrier()
	defer c.unlockCompactionBarrier()
	c.mu.Lock()
	defer c.mu.Unlock()
	beforeTip := c.tip
	if c.tip >= seal.Index {
		return fmt.Errorf("checkpoint recovery base no longer advances the certified tip")
	}
	retained, err := c.liveProposalValuesAboveLocked(seal.Index)
	if err != nil {
		return err
	}
	verified, err := c.verifyBaseSuffixLocked(base)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := c.wal.Compact(qlog.Entry{Slot: uint64(seal.Index), Hash: seal.RootHash, Type: qlog.EntryCheckpoint, Payload: payload}, retained); err != nil {
		return err
	}
	c.installVerifiedBaseLocked(base, verified)
	c.pruneSlotAllocatorLocked()
	c.preparedCheckpoints[seal.Index] = seal.RootHash
	if c.tip > beforeTip {
		advancedTip = c.tip
		tipHook = c.tipAdvanceHook
	}
	return nil
}

// InstallFencedGenerationBase installs a fresh target WAL's externally
// verified recovery floor. Its anchor is administrative lineage evidence, not
// a substitute for a source quorum certificate.
func (c *Core) InstallFencedGenerationBase(ctx context.Context, fenced FencedGenerationBase) error {
	if c.localMode {
		return errLocalExternalMutation
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if fenced.ConfigID == 0 || fenced.Index == 0 || fenced.Index == ^Slot(0) || fenced.PrefixHash == ([32]byte{}) || fenced.RootHash == ([32]byte{}) || fenced.AnchorHash == ([32]byte{}) {
		return fmt.Errorf("invalid fenced generation base")
	}
	var advancedTip Slot
	var tipHook func(Slot)
	defer func() {
		if tipHook != nil && advancedTip != 0 {
			tipHook(advancedTip)
		}
	}()
	c.checkpointMu.Lock()
	defer c.checkpointMu.Unlock()
	c.lockCompactionBarrier()
	defer c.unlockCompactionBarrier()
	c.mu.Lock()
	defer c.mu.Unlock()
	beforeTip := c.tip
	if c.generationAnchorHash != ([32]byte{}) {
		if c.generationAnchorHash != fenced.AnchorHash {
			return fmt.Errorf("fenced generation base anchor does not match local lineage")
		}
		if c.config.ConfigID < fenced.ConfigID {
			return fmt.Errorf("fenced generation base config does not match target bootstrap configuration")
		}
		if c.floor > fenced.Index {
			return nil
		}
		prefix, ok := c.prefixHashLocked(fenced.Index)
		if c.floor != fenced.Index || c.floorRoot != fenced.RootHash || !ok || prefix != fenced.PrefixHash {
			return fmt.Errorf("fenced generation base is inconsistent with local lineage")
		}
		return nil
	}
	if fenced.ConfigID != c.config.ConfigID {
		return fmt.Errorf("fenced generation base config does not match target bootstrap configuration")
	}
	if c.tip != 0 || c.floor != 0 || len(c.decided) != 0 || len(c.cold) != 0 || len(c.recorders) != 0 || len(c.preparedCheckpoints) != 0 || c.reconfiguration != nil || len(c.configHistory) != 1 {
		return fmt.Errorf("fenced generation base requires an empty target core")
	}
	if err := c.freshFencedGenerationWALLocked(); err != nil {
		return err
	}
	leaderKey := c.leaderEpochKeyLocked(fenced.Index + 1)
	first := uint64(leaderKey)
	if c.reconfigEnabled {
		first = uint64((Slot(leaderKey) - 1) / leaderEpochSize)
	}
	base := consensusBase{
		ConfigID: fenced.ConfigID, ClosedThrough: fenced.Index,
		PrefixHash: fenced.PrefixHash, RecoveryRoot: fenced.RootHash,
		LeaderEpoch:          leaderKey,
		NextLeaderOrder:      rotateMembers(c.config.Members, int(first%uint64(len(c.config.Members)))),
		GenerationAnchorHash: fenced.AnchorHash,
	}
	epoch, start, exploration := c.checkpointEpochLocked(fenced.Index)
	if epoch+1 >= exploration && start+Slot(epoch)*leaderEpochSize <= fenced.Index {
		base.FollowingLeaderOrder = rotateMembers(c.config.Members, int((first+1)%uint64(len(c.config.Members))))
	}
	payload, err := json.Marshal(base)
	if err != nil {
		return err
	}
	if err := c.wal.Compact(qlog.Entry{Slot: uint64(fenced.Index), Hash: fenced.RootHash, Type: qlog.EntryCheckpoint, Payload: payload}, nil); err != nil {
		return err
	}
	if err := c.installGenerationAnchorBaseLocked(fenced.AnchorHash); err != nil {
		return err
	}
	if err := c.installMembershipBaseLocked(base); err != nil {
		return err
	}
	c.installBaseLocked(base)
	c.advanceTipLocked()
	c.pruneSlotAllocatorLocked()
	if c.tip > beforeTip {
		advancedTip = c.tip
		tipHook = c.tipAdvanceHook
	}
	return nil
}

// freshFencedGenerationWALLocked permits only the reconfiguration capability
// marker emitted while creating an otherwise empty target WAL.
func (c *Core) freshFencedGenerationWALLocked() error {
	entries, err := c.wal.Read()
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Type != qlog.EntryReceipt {
			return fmt.Errorf("fenced generation base requires an unanchored WAL without consensus history")
		}
		marker, err := decodeRecorderEntry(entry.Payload)
		if err != nil || marker.Slot != 0 || !marker.Reconfiguration {
			return fmt.Errorf("fenced generation base requires an unanchored WAL without consensus history")
		}
	}
	return nil
}

// ValidateCheckpointBase authenticates a recovery base without mutating local state.
func (c *Core) ValidateCheckpointBase(ctx context.Context, seal CheckpointSeal, certified DecidedValue) error {
	if seal.Index == 0 || seal.RootHash == ([32]byte{}) || seal.PrefixHash == ([32]byte{}) {
		return fmt.Errorf("invalid checkpoint recovery base")
	}
	verifier, err := c.checkpointMembershipForSeal(seal)
	if err != nil {
		return err
	}
	if verifier != nil && !verifier.validateCheckpointLeaderOrders(seal.Index, seal.NextLeaderOrder, seal.FollowingLeaderOrder) {
		return fmt.Errorf("invalid checkpoint recovery base")
	}
	if verifier == nil && (seal.ConfigID != c.config.ConfigID || !c.validateCheckpointLeaderOrders(seal.Index, seal.NextLeaderOrder, seal.FollowingLeaderOrder)) {
		return fmt.Errorf("invalid checkpoint recovery base")
	}
	value, checkpoint, err := DecodeCheckpointSeal(certified.Value)
	if err != nil || !checkpoint || value.ConfigID != seal.ConfigID || value.Index != seal.Index || value.RootHash != seal.RootHash || value.StateHash != seal.StateHash || value.PrefixHash != seal.PrefixHash || value.GenerationAnchorHash != seal.GenerationAnchorHash || !slices.Equal(value.NextLeaderOrder, seal.NextLeaderOrder) || !slices.Equal(value.FollowingLeaderOrder, seal.FollowingLeaderOrder) || !sameCheckpointMembership(value.Membership, seal.Membership) {
		return fmt.Errorf("checkpoint recovery decision does not match its seal")
	}
	validatorCore := c
	if verifier != nil {
		validatorCore = verifier
	}
	decision, err := validatorCore.certifiedDecision(certified)
	if err != nil {
		return err
	}
	if err := validatorCore.validateDecisionForRecovery(decision, true); err != nil {
		return fmt.Errorf("validate checkpoint recovery decision: %w", err)
	}
	c.mu.RLock()
	validator := c.checkpointValidator
	tip, floor, floorRoot, anchor := c.tip, c.floor, c.floorRoot, c.generationAnchorHash
	prefix, prefixOK := c.prefixHashLocked(seal.Index)
	c.mu.RUnlock()
	if validator == nil {
		return fmt.Errorf("checkpoint validation is unavailable")
	}
	if err := validator(ctx, seal); err != nil {
		return err
	}
	if floor > seal.Index {
		return fmt.Errorf("checkpoint recovery base regressed behind local floor")
	}
	if tip >= seal.Index && (!prefixOK || prefix != seal.PrefixHash) {
		return fmt.Errorf("local certified prefix does not match checkpoint recovery base")
	}
	if floor == seal.Index && floorRoot != seal.RootHash {
		return fmt.Errorf("local recovery root does not match checkpoint recovery base")
	}
	if seal.GenerationAnchorHash != anchor {
		return fmt.Errorf("checkpoint generation anchor does not match local lineage")
	}
	return nil
}

type consensusBase struct {
	ConfigID             uint              `json:"config_id"`
	ClosedThrough        Slot              `json:"closed_through"`
	PrefixHash           [32]byte          `json:"prefix_hash"`
	RecoveryRoot         [32]byte          `json:"recovery_root"`
	LeaderEpoch          uint64            `json:"leader_epoch"`
	NextLeaderOrder      []NodeID          `json:"next_leader_order"`
	FollowingLeaderOrder []NodeID          `json:"following_leader_order,omitempty"`
	Membership           *MembershipRecord `json:"membership,omitempty"`
	GenerationAnchorHash [32]byte          `json:"generation_anchor_hash,omitzero"`
}

// CompactThrough installs a certified local recovery floor. Callers must have
// independently verified and quorum-sealed recoveryRoot before invoking it.
func (c *Core) CompactThrough(through Slot, recoveryRoot [32]byte) error {
	if c.localMode {
		if err := c.acquireLocalCheckpoint(context.Background()); err != nil {
			return err
		}
		defer c.releaseLocalCheckpoint()
		if err := c.acquireLocalExecution(context.Background()); err != nil {
			return err
		}
		owned := true
		defer func() {
			if owned {
				c.releaseLocalExecution()
			}
		}()
		return c.compactThroughOwnedWith(through, recoveryRoot, true, func(build func() error) error {
			c.releaseLocalExecution()
			owned = false
			if err := build(); err != nil {
				return err
			}
			if err := c.acquireLocalExecution(context.Background()); err != nil {
				return err
			}
			owned = true
			return nil
		})
	}
	return c.compactThroughOwnedWith(through, recoveryRoot, true, nil)
}

func (c *Core) compactThroughOwned(through Slot, recoveryRoot [32]byte) error {
	return c.compactThroughOwnedWith(through, recoveryRoot, true, nil)
}

// CompactManagedThrough reclaims a local managed append-only WAL through a
// certified QCKP. Append-only promotion verifies the seal without writing the
// two-phase prepare marker used by vote-bearing checkpoints.
func (c *Core) CompactManagedThrough(through Slot, recoveryRoot [32]byte) error {
	if c.managedAppendOnly == nil {
		return fmt.Errorf("managed append-only compaction is unavailable")
	}
	return c.compactThroughOwnedWith(through, recoveryRoot, false, nil)
}

func (c *Core) compactThroughOwnedWith(through Slot, recoveryRoot [32]byte, requirePrepared bool, runBuild func(func() error) error) error {
	if through == 0 || recoveryRoot == ([32]byte{}) {
		return fmt.Errorf("invalid consensus compaction floor")
	}
	c.checkpointMu.Lock()
	defer c.checkpointMu.Unlock()
	c.lockCompactionBarrier()
	c.mu.Lock()
	if through <= c.floor || through > c.tip {
		c.mu.Unlock()
		c.unlockCompactionBarrier()
		return fmt.Errorf("compaction floor %d is outside retained range (%d,%d]", through, c.floor, c.tip)
	}
	seal, sealed := c.sealedRoots[recoveryRoot]
	preparedRoot, prepared := c.preparedCheckpoints[through]
	if !sealed || seal.Index != through || requirePrepared && (!prepared || preparedRoot != recoveryRoot) || prepared && preparedRoot != recoveryRoot {
		c.mu.Unlock()
		c.unlockCompactionBarrier()
		return fmt.Errorf("recovery root is not locally verified and quorum sealed through %d", through)
	}
	if !requirePrepared {
		if _, durableSeal := c.durableSealSlotLocked(through, recoveryRoot); !durableSeal {
			c.mu.Unlock()
			c.unlockCompactionBarrier()
			return fmt.Errorf("managed compaction seal decision at slot %d is not durably logged through %d", seal.DecisionSlot, c.durableThrough)
		}
	}
	prefix, ok := c.prefixHashLocked(through)
	if !ok {
		c.mu.Unlock()
		c.unlockCompactionBarrier()
		return fmt.Errorf("prefix hash at slot %d is unavailable", through)
	}
	order, following, err := c.checkpointLeaderOrdersLocked(through)
	if err != nil {
		c.mu.Unlock()
		c.unlockCompactionBarrier()
		return err
	}
	base := consensusBase{
		ConfigID: seal.ConfigID, ClosedThrough: through,
		PrefixHash: prefix, RecoveryRoot: recoveryRoot, LeaderEpoch: c.leaderEpochKeyLocked(through + 1), NextLeaderOrder: order, FollowingLeaderOrder: following,
	}
	base.GenerationAnchorHash = c.generationAnchorHash
	if c.reconfigEnabled {
		if c.reconfiguration != nil {
			c.mu.Unlock()
			c.unlockCompactionBarrier()
			return fmt.Errorf("compaction cannot cross active reconfiguration")
		}
		membership, membershipErr := c.membershipHistoryLocked(through)
		if membershipErr != nil || seal.Membership == nil || !sameMembershipRecord(membership, *seal.Membership) {
			c.mu.Unlock()
			c.unlockCompactionBarrier()
			return fmt.Errorf("compaction seal has stale membership history")
		}
		base.Membership = cloneMembershipPointer(seal.Membership)
	}
	membershipVersion := c.membershipVersion
	payload, err := json.Marshal(base)
	if err != nil {
		c.mu.Unlock()
		c.unlockCompactionBarrier()
		return err
	}
	retained, err := c.liveProposalValuesAboveLocked(through)
	if err != nil {
		c.mu.Unlock()
		c.unlockCompactionBarrier()
		return err
	}
	if _, err := c.verifyBaseSuffixLocked(base); err != nil {
		c.mu.Unlock()
		c.unlockCompactionBarrier()
		return err
	}
	var rewriteBytes uint64
	if c.localMode {
		baseEntry := qlog.Entry{Slot: uint64(through), Hash: recoveryRoot, Type: qlog.EntryCheckpoint, Payload: payload}
		var estimateErr error
		rewriteBytes, estimateErr = c.wal.EstimateCompactedBytes(baseEntry, retained)
		if estimateErr != nil {
			c.mu.Unlock()
			c.unlockCompactionBarrier()
			return estimateErr
		}
		capacity := c.wal.Capacity()
		if capacity.Fatal != nil {
			c.mu.Unlock()
			c.unlockCompactionBarrier()
			return capacity.Fatal
		}
		if capacity.Limit <= 0 || rewriteBytes > uint64(capacity.Limit) {
			c.mu.Unlock()
			c.unlockCompactionBarrier()
			return fmt.Errorf("%w: exact compacted WAL requires %d bytes (limit %d)", qlog.ErrCapacity, rewriteBytes, capacity.Limit)
		}
	}
	compaction, err := c.beginReservedCompactionLocked(qlog.Entry{Slot: uint64(through), Hash: recoveryRoot, Type: qlog.EntryCheckpoint, Payload: payload}, retained, rewriteBytes)
	c.mu.Unlock()
	c.unlockCompactionBarrier()
	if err != nil {
		return err
	}
	defer c.finishCompaction()
	defer compaction.Abort()
	if runBuild == nil {
		if err := compaction.Build(); err != nil {
			return err
		}
	} else {
		c.checkpointMu.Unlock()
		buildErr := runBuild(compaction.Build)
		c.checkpointMu.Lock()
		if buildErr != nil {
			return buildErr
		}
	}

	c.lockCompactionBarrier()
	defer c.unlockCompactionBarrier()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.floor >= through || c.membershipVersion != membershipVersion || c.reconfiguration != nil {
		return fmt.Errorf("compaction floor advanced while rewrite was running")
	}
	if !requirePrepared {
		if _, durableSeal := c.durableSealSlotLocked(through, recoveryRoot); !durableSeal {
			return fmt.Errorf("managed compaction seal decision is no longer durably logged")
		}
	}
	verified, err := c.verifyBaseSuffixLocked(base)
	if err != nil {
		return err
	}
	if err := compaction.Commit(); err != nil {
		return err
	}
	c.installVerifiedBaseLocked(base, verified)
	c.pruneSlotAllocatorLocked()
	return nil
}

// estimateLocalCompactionOwned uses the same base encoding and retained-entry
// selection as compactThroughOwned before the checkpoint seal is written.
func (c *Core) estimateLocalCompactionOwned(seal CheckpointSeal) (uint64, error) {
	c.mu.RLock()
	if seal.Index <= c.floor || seal.Index > c.tip {
		c.mu.RUnlock()
		return 0, fmt.Errorf("Local checkpoint floor is outside retained history")
	}
	prefix, ok := c.prefixHashLocked(seal.Index)
	if !ok {
		c.mu.RUnlock()
		return 0, fmt.Errorf("Local checkpoint prefix is unavailable")
	}
	order, following, err := c.checkpointLeaderOrdersLocked(seal.Index)
	if err != nil {
		c.mu.RUnlock()
		return 0, err
	}
	base := consensusBase{
		ConfigID: seal.ConfigID, ClosedThrough: seal.Index,
		PrefixHash: prefix, RecoveryRoot: seal.RootHash,
		LeaderEpoch: c.leaderEpochKeyLocked(seal.Index + 1), NextLeaderOrder: order,
		FollowingLeaderOrder: following, GenerationAnchorHash: c.generationAnchorHash,
	}
	if c.reconfigEnabled {
		membership, err := c.membershipHistoryLocked(seal.Index)
		if err != nil {
			c.mu.RUnlock()
			return 0, err
		}
		membershipCopy := membership
		base.Membership = &membershipCopy
	}
	retained, err := c.liveProposalValuesAboveLocked(seal.Index)
	c.mu.RUnlock()
	if err != nil {
		return 0, err
	}
	payload, err := json.Marshal(base)
	if err != nil {
		return 0, err
	}
	return c.wal.EstimateCompactedBytes(qlog.Entry{Slot: uint64(seal.Index), Hash: seal.RootHash, Type: qlog.EntryCheckpoint, Payload: payload}, retained)
}

// Verify the exact retained contiguous suffix under the final barrier before
// replacing the WAL. A rejected decision must remain evidence, not become tip.
func (c *Core) verifyBaseSuffixLocked(base consensusBase) (*Core, error) {
	v := newCore(c.nodeID, c.config, nil, nil)
	v.validateValue = c.validateValue
	v.reconfigEnabled = c.reconfigEnabled
	v.generationAnchorHash = c.generationAnchorHash
	if err := v.installGenerationAnchorBaseLocked(base.GenerationAnchorHash); err != nil {
		return nil, err
	}
	if err := v.installMembershipBaseLocked(base); err != nil {
		return nil, err
	}
	v.installBaseLocked(base)
	slots := make([]Slot, 0, len(c.decided)+len(c.cold))
	for i, entry := range c.cold {
		if entry.loc.Length <= 0 {
			continue
		}
		slot := c.coldBase + Slot(i)
		if slot > base.ClosedThrough {
			slots = append(slots, slot)
		}
	}
	for slot := range c.decided {
		if slot > base.ClosedThrough {
			slots = append(slots, slot)
		}
	}
	slices.Sort(slots)
	for _, slot := range slots {
		value, ok, err := c.loadDecidedLocked(slot)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("compaction suffix slot %d is missing", slot)
		}
		decision, err := v.certifiedDecision(value)
		if err != nil {
			return nil, err
		}
		if err := v.validateDecisionForRecovery(decision, true); err != nil {
			return nil, err
		}
		v.putDecidedLocked(slot, value)
		v.durable[slot] = true
		v.logged[slot] = true
		if v.reconfigEnabled {
			if err := v.advanceReconfigurationTipLocked(); err != nil {
				return nil, err
			}
		} else {
			v.advanceTipLocked()
		}
	}
	if c.tip >= base.ClosedThrough {
		tipPrefix, tipOK := c.prefixHashLocked(c.tip)
		if v.tip != c.tip || !tipOK || v.prefixes[v.tip] != tipPrefix || v.reconfiguration != nil {
			return nil, fmt.Errorf("compaction suffix changed checked prefix")
		}
		if c.reconfigEnabled {
			before, err := c.membershipHistoryLocked(c.tip)
			if err != nil {
				return nil, err
			}
			after, err := v.membershipHistoryLocked(v.tip)
			if err != nil {
				return nil, err
			}
			if !sameMembershipRecord(before, after) {
				return nil, fmt.Errorf("compaction suffix changed checked membership")
			}
		}
	}
	return v, nil
}

// The verifier owns these reconstructed maps; no fallible work remains after
// the WAL replacement. Retained sparse decisions remain in the live Core.
func (c *Core) installVerifiedBaseLocked(base consensusBase, v *Core) {
	if len(c.configHistory) != len(v.configHistory) {
		clear(c.epochStart)
		clear(c.timings)
	}
	c.configHistory, c.retiredIDs = v.configHistory, v.retiredIDs
	c.baseMembership, c.lastAbort = v.baseMembership, v.lastAbort
	c.reconfiguration, c.membershipVersion = v.reconfiguration, v.membershipVersion
	c.generationAnchorHash = v.generationAnchorHash
	c.installBaseLocked(base)
	for slot, val := range v.decided {
		if _, exists := c.decided[slot]; exists {
			continue
		}
		// Only previously evicted WAL-backed decisions need rehydration.
		c.putDecidedLocked(slot, val)
		c.values[val.Hash] = append([]byte(nil), val.Value...)
		c.valueDurable[val.Hash] = true
		c.updateHashIndexLocked(val.Hash, slot)
		c.durable[slot] = true
		c.logged[slot] = true
	}
	if c.wal != nil {
		if err := c.wal.ScanWithLocation(func(entry qlog.Entry, loc qlog.EntryLocation) error {
			if entry.Type != qlog.EntryDecide || entry.Slot <= uint64(base.ClosedThrough) {
				return nil
			}
			slot := Slot(entry.Slot)
			value, ok := c.decided[slot]
			if !ok || value.Hash != entry.Hash {
				return nil
			}
			// Compaction synced this decision even if it was pending before
			// the rewrite. A retained proposal alone cannot promote a hint.
			c.markDecisionLoggedLocked(slot)
			c.durable[slot] = true
			if c.decisionLocs == nil {
				c.decisionLocs = make(map[Slot]qlog.EntryLocation)
			}
			c.decisionLocs[slot] = loc
			return nil
		}); err != nil {
			clear(c.decisionLocs)
		}
	}
	c.tip, c.prefixes = v.tip, v.prefixes
	c.advanceDurableThroughLocked()
}

func (c *Core) liveProposalValuesAboveLocked(through Slot) (map[[32]byte][]byte, error) {
	keep := make(map[[32]byte][]byte)
	retain := func(hash ValueHash, value []byte) error {
		if len(value) == 0 || sha256.Sum256(value) != hash {
			return fmt.Errorf("retained proposal %x is unavailable", hash[:8])
		}
		keep[[32]byte(hash)] = value
		return nil
	}
	// A retained decision carries its value inline and recover() restores it
	// before it replays any recorder state. Do not retain a second raw proposal
	// merely because an unresolved recorder references that same value. A local
	// decision that has not reached the WAL still needs its proposal retained.
	decided := make(map[ValueHash]struct{})
	for i, entry := range c.cold {
		if entry.loc.Length <= 0 {
			continue
		}
		if c.coldBase+Slot(i) > through {
			decided[entry.hash] = struct{}{}
		}
	}
	for slot, value := range c.decided {
		if slot <= through {
			continue
		}
		if c.isLoggedLocked(slot) {
			decided[value.Hash] = struct{}{}
			continue
		}
		if err := retain(value.Hash, value.Value); err != nil {
			return nil, err
		}
	}
	for slot, state := range c.recorders {
		if slot <= through {
			continue
		}
		for _, proposal := range []*Proposal{state.FirstCurrent, state.AggregateCurrent, state.AggregatePrior} {
			if proposal != nil {
				if _, retainedByDecision := decided[proposal.Hash]; retainedByDecision {
					continue
				}
				if err := retain(proposal.Hash, c.values[proposal.Hash]); err != nil {
					return nil, err
				}
			}
		}
	}
	return keep, nil
}

func (c *Core) beginCompactionLocked(base qlog.Entry, retained map[[32]byte][]byte) (*qlog.Compaction, error) {
	return c.beginReservedCompactionLocked(base, retained, 0)
}

func (c *Core) beginReservedCompactionLocked(base qlog.Entry, retained map[[32]byte][]byte, reserved uint64) (*qlog.Compaction, error) {
	var compaction *qlog.Compaction
	var err error
	if reserved == 0 {
		compaction, err = c.wal.BeginCompaction(base, retained)
	} else {
		compaction, err = c.wal.BeginCompactionReserved(base, retained, reserved)
	}
	if err != nil {
		return nil, err
	}
	c.compactionValues = make(map[[32]byte]struct{}, len(retained))
	for hash := range retained {
		c.compactionValues[hash] = struct{}{}
	}
	for i, entry := range c.cold {
		if entry.loc.Length > 0 && uint64(c.coldBase+Slot(i)) > base.Slot {
			c.compactionValues[[32]byte(entry.hash)] = struct{}{}
		}
	}
	for slot, value := range c.decided {
		if uint64(slot) > base.Slot && c.isLoggedLocked(slot) {
			c.compactionValues[[32]byte(value.Hash)] = struct{}{}
		}
	}
	return compaction, nil
}

func (c *Core) finishCompaction() {
	c.mu.Lock()
	c.compactionValues = nil
	c.advanceDurableThroughLocked()
	c.evictColdDecisionsLocked()
	c.mu.Unlock()
}

func (c *Core) lockCompactionBarrier() {
	c.pipelineExclusive <- struct{}{}
	for range cap(c.pipeline) {
		c.pipeline <- struct{}{}
	}
	c.slotMu.Lock()
	for i := range c.recordLocks {
		c.recordLocks[i].Lock()
	}
}

func (c *Core) unlockCompactionBarrier() {
	for i := len(c.recordLocks) - 1; i >= 0; i-- {
		c.recordLocks[i].Unlock()
	}
	c.slotMu.Unlock()
	for range cap(c.pipeline) {
		<-c.pipeline
	}
	<-c.pipelineExclusive
}

func (c *Core) LatestCheckpointSeal() (SealedCheckpoint, bool, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var latest SealedCheckpoint
	for root, seal := range c.sealedRoots {
		if seal.Index > latest.Index {
			latest = seal
		} else if seal.Index != 0 && seal.Index == latest.Index && root != latest.RootHash {
			return SealedCheckpoint{}, false, fmt.Errorf("conflicting checkpoint seals at index %d", seal.Index)
		}
	}
	return latest, latest.Index != 0, nil
}

// LatestPreparedCheckpoint returns the newest locally verified immutable root.
func (c *Core) LatestPreparedCheckpoint() (Slot, [32]byte, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.latestPreparedCheckpointLocked()
}

func (c *Core) latestPreparedCheckpointLocked() (Slot, [32]byte, bool) {
	var latest Slot
	var root [32]byte
	for slot, candidate := range c.preparedCheckpoints {
		if slot > latest {
			latest, root = slot, candidate
		}
	}
	return latest, root, latest != 0
}

func (c *Core) CompactionFloor() Slot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.floor
}

func (c *Core) RecoveryRoot() (Slot, [32]byte, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.floor, c.floorRoot, c.floor != 0 && c.floorRoot != ([32]byte{})
}

func (c *Core) recordSealedRootLocked(seal CheckpointSeal, decisionSlot Slot) {
	prev, ok := c.sealedRoots[seal.RootHash]
	if ok && seal.Index < prev.Index {
		return
	}
	if !ok || seal.Index > prev.Index {
		c.sealedRoots[seal.RootHash] = SealedCheckpoint{CheckpointSeal: seal, DecisionSlot: decisionSlot}
		if decisionSlot > seal.Index {
			if c.earliestSealSlot == nil {
				c.earliestSealSlot = make(map[[32]byte]Slot)
			}
			c.earliestSealSlot[seal.RootHash] = decisionSlot
		} else {
			delete(c.earliestSealSlot, seal.RootHash)
		}
		return
	}
	if decisionSlot >= prev.DecisionSlot {
		c.sealedRoots[seal.RootHash] = SealedCheckpoint{CheckpointSeal: seal, DecisionSlot: decisionSlot}
	}
	if decisionSlot > seal.Index {
		if c.earliestSealSlot == nil {
			c.earliestSealSlot = make(map[[32]byte]Slot)
		}
		if cur, has := c.earliestSealSlot[seal.RootHash]; !has || decisionSlot < cur {
			c.earliestSealSlot[seal.RootHash] = decisionSlot
		}
	}
}

func (c *Core) durableSealSlotLocked(floor Slot, root [32]byte) (Slot, bool) {
	seal, ok := c.sealedRoots[root]
	if !ok || floor == 0 || seal.Index != floor {
		return 0, false
	}
	if seal.DecisionSlot > floor && seal.DecisionSlot <= c.durableThrough {
		return seal.DecisionSlot, true
	}
	if slot, ok := c.earliestSealSlot[root]; ok && slot > floor && slot <= c.durableThrough {
		return slot, true
	}
	return 0, false
}

// RecoverySealDecision returns the certificate for the installed floor, not
// a newer candidate which may still be waiting for local compaction.
func (c *Core) RecoverySealDecision() (DecidedValue, bool) {
	c.mu.RLock()
	slot, valid := c.durableSealSlotLocked(c.floor, c.floorRoot)
	c.mu.RUnlock()
	if !valid {
		return DecidedValue{}, false
	}
	return c.CertifiedValue(slot)
}

func (c *Core) installBaseLocked(base consensusBase) {
	before := c.tip
	c.floor = base.ClosedThrough
	if c.wal != nil {
		currentAppendBytes := c.wal.AppendBytes()
		if floorBytes, ok := c.slotAppendBytes[base.ClosedThrough]; ok {
			if floorBytes > c.floorAppendBytes {
				c.floorAppendBytes = floorBytes
			}
		} else {
			var bestSlot Slot
			var bestBytes int64
			for slot, b := range c.slotAppendBytes {
				if slot <= base.ClosedThrough && slot > bestSlot {
					bestSlot = slot
					bestBytes = b
				}
			}
			if bestSlot != 0 && bestBytes > c.floorAppendBytes {
				c.floorAppendBytes = bestBytes
			} else if bestSlot == 0 && base.ClosedThrough >= c.tip {
				c.floorAppendBytes = currentAppendBytes
			}
		}
		if c.floorAppendBytes > currentAppendBytes {
			c.floorAppendBytes = currentAppendBytes
		}
	}
	for slot := range c.slotAppendBytes {
		if slot <= base.ClosedThrough {
			delete(c.slotAppendBytes, slot)
		}
	}
	for slot := range c.pendingDecisionSeq {
		if slot <= base.ClosedThrough {
			delete(c.pendingDecisionSeq, slot)
		}
	}
	for slot := range c.decisionSeq {
		if slot <= base.ClosedThrough {
			delete(c.decisionSeq, slot)
		}
	}
	if c.diskWAL != nil {
		// A peer checkpoint may subsume unfinished local recorder votes.
		// Their slots can no longer consume space on the rewritten WAL.
		for slot := range c.diskWAL.pending {
			if slot <= c.floor {
				delete(c.diskWAL.pending, slot)
			}
		}
	}
	c.durableThrough = base.ClosedThrough
	c.floorRoot = base.RecoveryRoot
	c.baseLeaderEpoch = base.LeaderEpoch
	c.baseLeaderOrder = append([]NodeID(nil), base.NextLeaderOrder...)
	c.baseFollowingEpoch = 0
	c.baseFollowingOrder = nil
	if len(base.FollowingLeaderOrder) != 0 {
		c.baseFollowingEpoch = base.LeaderEpoch + 1
		if c.reconfigEnabled {
			c.baseFollowingEpoch = base.LeaderEpoch + uint64(leaderEpochSize)
		}
		c.baseFollowingOrder = append([]NodeID(nil), base.FollowingLeaderOrder...)
	}
	for epoch := range c.epochStart {
		if epoch < base.LeaderEpoch {
			delete(c.epochStart, epoch)
		}
	}
	c.tip = base.ClosedThrough
	c.cold = nil
	c.coldBase = 0
	clear(c.coldLeaderSchedules)
	c.coldLeaderOrder = nil
	c.evictedThrough = base.ClosedThrough
	clear(c.decisionLocs)
	keptAbort := c.abortTerminalSlots[:0]
	for _, slot := range c.abortTerminalSlots {
		if slot > base.ClosedThrough {
			keptAbort = append(keptAbort, slot)
		}
	}
	c.abortTerminalSlots = keptAbort
	clear(c.prefixes)
	c.prefixes[base.ClosedThrough] = base.PrefixHash
	for slot := range c.decided {
		if slot <= base.ClosedThrough {
			if c.localMode && !c.logged[slot] && c.localUnloggedCount > 0 {
				c.localUnloggedCount--
			}
			c.deleteDecidedLocked(slot)
			delete(c.durable, slot)
			delete(c.logged, slot)
		}
	}
	c.recomputeHotDecisionBytesLocked()
	clear(c.byHash)
	for slot, decision := range c.decided {
		c.updateHashIndexLocked(decision.Hash, slot)
	}
	for slot := range c.recorders {
		if slot <= base.ClosedThrough {
			delete(c.recorders, slot)
		}
	}
	for slot := range c.preparedCheckpoints {
		if slot < base.ClosedThrough {
			delete(c.preparedCheckpoints, slot)
		}
	}
	for root, seal := range c.sealedRoots {
		if seal.Index < base.ClosedThrough {
			delete(c.sealedRoots, root)
			delete(c.earliestSealSlot, root)
		}
	}
	used := make(map[ValueHash]struct{})
	for _, decision := range c.decided {
		used[decision.Hash] = struct{}{}
	}
	for _, state := range c.recorders {
		for _, proposal := range []*Proposal{state.FirstCurrent, state.AggregateCurrent, state.AggregatePrior} {
			if proposal != nil {
				used[proposal.Hash] = struct{}{}
			}
		}
	}
	for hash := range c.values {
		if _, ok := used[hash]; !ok {
			delete(c.values, hash)
			delete(c.valueDurable, hash)
			delete(c.pendingValueSeq, hash)
		}
	}
	if c.tip != before {
		close(c.tipChanged)
		c.tipChanged = make(chan struct{})
	}
}

func cloneMembershipPointer(record *MembershipRecord) *MembershipRecord {
	if record == nil {
		return nil
	}
	copy := cloneMembershipRecord(*record)
	return &copy
}

func sameCheckpointMembership(left, right *MembershipRecord) bool {
	if left == nil || right == nil {
		return left == right
	}
	return sameMembershipRecord(*left, *right)
}

// installMembershipBaseLocked restores certificate-routing authority before
// suffix replay. The bootstrap cluster remains immutable in c.config.
func (c *Core) installMembershipBaseLocked(base consensusBase) error {
	if !c.reconfigEnabled {
		if base.Membership != nil {
			return fmt.Errorf("fixed-membership base includes membership history")
		}
		return nil
	}
	if base.Membership == nil {
		if base.GenerationAnchorHash != ([32]byte{}) && len(c.configHistory) == 1 && c.config.ConfigID == base.ConfigID {
			return nil
		}
		return fmt.Errorf("reconfiguration base lacks membership history")
	}
	verifier, err := validateMembershipHistory(*c.config, *base.Membership)
	if err != nil {
		return fmt.Errorf("recover base membership: %w", err)
	}
	c.configHistory = append([]configEpoch(nil), verifier.configHistory...)
	c.retiredIDs = make(map[NodeID]struct{}, len(verifier.retiredIDs))
	for id := range verifier.retiredIDs {
		c.retiredIDs[id] = struct{}{}
	}
	c.baseMembership = cloneMembershipPointer(base.Membership)
	c.lastAbort = nil
	if base.Membership.Abort != nil {
		abort := ConfigTransition{Freeze: cloneDecidedValue(base.Membership.Abort.Freeze), Terminal: cloneDecidedValue(base.Membership.Abort.Terminal)}
		c.lastAbort = &abort
	}
	c.membershipVersion = uint64(len(base.Membership.Transitions))
	return nil
}

// installGenerationAnchorBaseLocked keeps an externally fenced lineage stable
// across every subsequent local recovery base.
func (c *Core) installGenerationAnchorBaseLocked(anchor [32]byte) error {
	if c.generationAnchorHash != ([32]byte{}) && c.generationAnchorHash != anchor {
		return fmt.Errorf("consensus base generation anchor does not match local lineage")
	}
	if c.generationAnchorHash == ([32]byte{}) && anchor != ([32]byte{}) {
		c.generationAnchorHash = anchor
	}
	return nil
}

// pruneSlotAllocatorLocked requires slotMu and mu.
func (c *Core) pruneSlotAllocatorLocked() {
	kept := c.vacant[:0]
	for _, slot := range c.vacant {
		if slot > c.floor {
			kept = append(kept, slot)
		}
	}
	c.vacant = kept
	next := c.tip + 1
	if floorNext := c.floor + 1; next < floorNext {
		next = floorNext
	}
	if c.nextSlot < next {
		c.nextSlot = next
	}
}

func decodeConsensusBase(data []byte) (consensusBase, error) {
	var base consensusBase
	if err := decodeStrictJSON(data, &base); err != nil {
		return consensusBase{}, err
	}
	if base.ClosedThrough == 0 || base.PrefixHash == ([32]byte{}) || base.RecoveryRoot == ([32]byte{}) || len(base.NextLeaderOrder) == 0 {
		return consensusBase{}, fmt.Errorf("invalid consensus base")
	}
	return base, nil
}
