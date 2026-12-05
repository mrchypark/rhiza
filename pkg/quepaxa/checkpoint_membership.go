package quepaxa

import (
	"context"
	"fmt"
	"maps"
	"slices"
)

func cloneMembershipRecord(record MembershipRecord) MembershipRecord {
	copy := MembershipRecord{Genesis: cloneCluster(record.Genesis), Transitions: make([]ConfigTransition, len(record.Transitions))}
	if record.Anchor != nil {
		anchor := *record.Anchor
		anchor.Cluster = cloneCluster(record.Anchor.Cluster)
		anchor.RetiredIDs = append([]NodeID(nil), record.Anchor.RetiredIDs...)
		copy.Anchor = &anchor
	}
	for i, transition := range record.Transitions {
		copy.Transitions[i] = ConfigTransition{Freeze: cloneDecidedValue(transition.Freeze), Terminal: cloneDecidedValue(transition.Terminal)}
	}
	if record.Abort != nil {
		abort := ConfigTransition{Freeze: cloneDecidedValue(record.Abort.Freeze), Terminal: cloneDecidedValue(record.Abort.Terminal)}
		copy.Abort = &abort
	}
	return copy
}

func cloneDecidedValue(value DecidedValue) DecidedValue {
	value.Value = append([]byte(nil), value.Value...)
	value.Certificate = append([]byte(nil), value.Certificate...)
	return value
}

func sameMembershipRecord(left, right MembershipRecord) bool {
	if !sameCluster(left.Genesis, right.Genesis) || len(left.Transitions) != len(right.Transitions) || (left.Abort == nil) != (right.Abort == nil) || (left.Anchor == nil) != (right.Anchor == nil) {
		return false
	}
	if left.Anchor != nil && (left.Anchor.Through != right.Anchor.Through || left.Anchor.Digest != right.Anchor.Digest || !sameCluster(left.Anchor.Cluster, right.Anchor.Cluster) || !slices.Equal(left.Anchor.RetiredIDs, right.Anchor.RetiredIDs)) {
		return false
	}
	for i := range left.Transitions {
		if !sameMembershipTransition(left.Transitions[i], right.Transitions[i]) {
			return false
		}
	}
	if left.Abort != nil && !sameMembershipTransition(*left.Abort, *right.Abort) {
		return false
	}
	return true
}

func sameMembershipTransition(left, right ConfigTransition) bool {
	for _, pair := range [][2]DecidedValue{{left.Freeze, right.Freeze}, {left.Terminal, right.Terminal}} {
		if pair[0].Slot != pair[1].Slot || pair[0].Hash != pair[1].Hash || !slices.Equal(pair[0].Value, pair[1].Value) || !slices.Equal(pair[0].Certificate, pair[1].Certificate) {
			return false
		}
	}
	return true
}

// ValidateManagedCheckpointMembership compares independently authenticated cut
// histories, not the interchangeable quorum encodings inside those histories.
func (c *Core) ValidateManagedCheckpointMembership(ctx context.Context, seal CheckpointSeal) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	seal = cloneManagedCheckpointSeal(seal)
	snapshot := func() (MembershipRecord, error) {
		c.mu.RLock()
		defer c.mu.RUnlock()
		record, err := c.checkpointMembershipAtLocked(seal.Index)
		// The retained suffix needs the already-installed trusted base anchor.
		if err == nil && c.baseMembership != nil && c.baseMembership.Anchor != nil {
			record.Anchor = cloneMembershipRecord(*c.baseMembership).Anchor
		}
		return record, err
	}
	local, historyErr := snapshot()
	if historyErr != nil {
		return historyErr
	}
	if seal.Membership == nil {
		return fmt.Errorf("managed checkpoint lacks historical membership proof")
	}
	if err := c.verifyMembershipAnchorContext(ctx, seal); err != nil {
		return err
	}
	localSeal := cloneManagedCheckpointSeal(seal)
	localSeal.Membership = &local
	if err := c.verifyMembershipAnchorContext(ctx, localSeal); err != nil {
		return err
	}
	var verified [2]*Core
	for i, candidate := range []CheckpointSeal{localSeal, seal} {
		record := candidate.Membership
		if record.Anchor != nil && record.Anchor.Through > seal.Index || record.Abort != nil && record.Abort.Terminal.Slot > seal.Index {
			return fmt.Errorf("managed checkpoint membership exceeds cut")
		}
		verifier, err := c.checkpointMembershipForSeal(candidate)
		if err != nil {
			return err
		}
		verified[i] = verifier
	}
	if verified[0] == nil || verified[1] == nil || !sameCluster(verified[0].clusterForSlot(seal.Index+1), verified[1].clusterForSlot(seal.Index+1)) || !maps.Equal(verified[0].retiredIDs, verified[1].retiredIDs) {
		return fmt.Errorf("managed checkpoint membership state differs")
	}
	// Only validated proofs may lose certificate-byte identity. Anchors and
	// pre-anchor aborts retain their existing exact identity requirements.
	left, right := cloneMembershipRecord(local), cloneMembershipRecord(*seal.Membership)
	if left.Anchor != nil && right.Anchor != nil && !sameMembershipRecord(MembershipRecord{Anchor: left.Anchor}, MembershipRecord{Anchor: right.Anchor}) {
		return fmt.Errorf("managed checkpoint membership anchors differ")
	}
	preAnchorAbort := left.Abort != nil && left.Anchor != nil && left.Abort.Terminal.Slot <= left.Anchor.Through || right.Abort != nil && right.Anchor != nil && right.Abort.Terminal.Slot <= right.Anchor.Through
	for _, record := range []*MembershipRecord{&left, &right} {
		for i := range record.Transitions {
			record.Transitions[i].Freeze.Certificate = nil
			record.Transitions[i].Terminal.Certificate = nil
		}
		if record.Abort != nil && !preAnchorAbort {
			record.Abort.Freeze.Certificate = nil
			record.Abort.Terminal.Certificate = nil
		}
	}
	if !sameMembershipRecord(MembershipRecord{Abort: left.Abort}, MembershipRecord{Abort: right.Abort}) || !sameMembershipRecord(left, right) && !membershipRecordMatches(local, *seal.Membership) {
		return fmt.Errorf("managed checkpoint membership differs from available local history")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	current, err := snapshot()
	if err != nil {
		return err
	}
	if !sameMembershipRecord(local, current) {
		return fmt.Errorf("managed checkpoint membership changed during verification")
	}
	return nil
}

// checkpointMembershipForSeal verifies supplied history against immutable
// bootstrap membership before it can select a certificate epoch.
func (c *Core) checkpointMembershipForSeal(seal CheckpointSeal) (*Core, error) {
	if !c.reconfigEnabled {
		if seal.Membership != nil {
			return nil, fmt.Errorf("fixed-membership checkpoint includes membership history")
		}
		return nil, nil
	}
	if seal.Membership == nil {
		return nil, fmt.Errorf("reconfiguration checkpoint lacks membership history")
	}
	verifier, err := validateMembershipHistory(*c.config, cloneMembershipRecord(*seal.Membership))
	if err != nil {
		return nil, fmt.Errorf("checkpoint membership: %w", err)
	}
	if verifier.reconfiguration != nil || verifier.clusterForSlot(seal.Index+1).ConfigID != seal.ConfigID || !verifier.validateCheckpointLeaderOrders(seal.Index, seal.NextLeaderOrder, seal.FollowingLeaderOrder) {
		return nil, fmt.Errorf("checkpoint membership does not certify checkpoint epoch")
	}
	for _, transition := range seal.Membership.Transitions {
		if transition.Terminal.Slot >= seal.Index {
			return nil, fmt.Errorf("checkpoint membership crosses configuration boundary")
		}
	}
	return verifier, nil
}

func (c *Core) verifyMembershipAnchorContext(ctx context.Context, seal CheckpointSeal) error {
	if !c.reconfigEnabled || seal.Membership == nil || seal.Membership.Anchor == nil {
		return nil
	}
	c.mu.RLock()
	local, err := c.membershipHistoryLocked(seal.Index)
	c.mu.RUnlock()
	if err == nil && membershipRecordMatches(local, *seal.Membership) {
		if c.storeMembershipAnchor != nil {
			return c.storeMembershipAnchor(ctx, seal.Membership.Anchor.Digest, local)
		}
		return nil
	}
	if c.verifyMembershipAnchor == nil {
		return fmt.Errorf("checkpoint membership anchor verifier is unavailable")
	}
	return c.verifyMembershipAnchor(ctx, cloneCluster(*c.config), *seal.Membership.Anchor)
}
