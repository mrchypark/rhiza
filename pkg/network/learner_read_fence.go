package network

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"slices"
	"strings"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/pkg/network/peerfb"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// A numeric configuration ID alone cannot distinguish two fixed rosters.
// Bind the pinned voter identities, not dial addresses or member ordering.
func fenceRoster(members []quepaxa.Member) ([32]byte, error) {
	members = slices.Clone(members)
	slices.SortFunc(members, func(a, b quepaxa.Member) int { return strings.Compare(string(a.ID), string(b.ID)) })
	h := sha256.New()
	for i, m := range members {
		if m.ID == "" || m.PublicKey == (quepaxa.PublicKey{}) || i > 0 && members[i-1].ID == m.ID {
			return [32]byte{}, errors.New("invalid learner fence roster")
		}
		var length [8]byte
		binary.BigEndian.PutUint64(length[:], uint64(len(m.ID)))
		h.Write(length[:])
		h.Write([]byte(m.ID))
		h.Write(m.PublicKey[:])
	}
	return [32]byte(h.Sum(nil)), nil
}

// LearnerReadFence obtains a fresh quorum cut from a pinned fixed voter.
// The caller must catch up and verify its own prefix at this exact slot.
func (t *Transport) LearnerReadFence(ctx context.Context, voter quepaxa.NodeID) (quepaxa.Slot, quepaxa.ValueHash, error) {
	var zero quepaxa.ValueHash
	if err := ctx.Err(); err != nil {
		return 0, zero, err
	}
	if t == nil || t.expectedPolicy != sqlpolicy.LegacyMaterializationPolicy || t.managedProfile != nil ||
		t.peerToken != "" || t.adminToken == "" || t.localID == "" ||
		t.clusterID == "" || t.configID == 0 || t.memberCount != len(t.members) {
		return 0, zero, errors.New("fixed non-voting learner required")
	}
	_, member := t.members[t.localID]
	if _, known := t.members[voter]; !known || member {
		return 0, zero, errors.New("invalid learner fence identities")
	}
	roster, err := fenceRoster(membersSlice(t.members))
	if err != nil {
		return 0, zero, err
	}
	req := t.request(peerfb.OperationLearnerReadFence)
	req.Hash = roster[:]
	reply, err := t.call(ctx, voter, req)
	if err != nil {
		return 0, zero, err
	}
	if err := ctx.Err(); err != nil {
		return 0, zero, err
	}
	if reply.ClusterId != req.ClusterId || reply.ConfigId != req.ConfigId || reply.ProposerId != string(voter) ||
		reply.ErrorCode != 0 || len(reply.Value) != len(zero) ||
		reply.Summary != nil || reply.Decided != nil || len(reply.Decisions) != 0 {
		return 0, zero, errors.New("invalid learner fence response")
	}
	prefix := quepaxa.ValueHash(reply.Value)
	if (reply.Tip == 0) != (prefix == zero) {
		return 0, zero, errors.New("invalid learner fence prefix")
	}
	return quepaxa.Slot(reply.Tip), prefix, nil
}

func (s *PeerServer) learnerReadFence(ctx context.Context, req *peerfb.RequestT, current quepaxa.Cluster) (*peerfb.ResponseT, error) {
	server := s.server
	core := server.core
	if server.expectedPolicy != sqlpolicy.LegacyMaterializationPolicy || server.managedProfile != nil ||
		server.localMode || server.generationCheck != nil || core.ReconfigurationEnabled() ||
		req.ClusterId == "" || req.ConfigId != uint64(current.ConfigID) || req.ConfigId == 0 ||
		req.From != 0 || req.Limit != 0 || len(req.Value) != 0 || req.Record != nil || req.Decision != nil {
		return nil, errors.New("unsupported learner fence request")
	}
	roster, err := fenceRoster(current.Members)
	if err != nil || !bytes.Equal(req.Hash, roster[:]) {
		return nil, errors.New("learner fence membership mismatch")
	}
	ctx, cancel := context.WithTimeout(ctx, peerRPCTimeout())
	defer cancel()
	ready := func() bool {
		return server.Ready() && core.CanParticipateReadIndex() && core.ConfigID() == current.ConfigID && core.Health() == nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !ready() {
		return nil, ErrNotReady
	}
	slot, source, err := core.ReadIndex(ctx)
	if err != nil {
		return nil, err
	}
	if core.Tip() < slot {
		if server.transport == nil || source == "" || source == core.NodeID() {
			return nil, ErrNotReady
		}
		if err := server.catchUpFrom(ctx, source, slot, true); err != nil {
			return nil, err
		}
	}
	var prefix [32]byte
	if slot != 0 {
		var ok bool
		prefix, ok = core.PrefixHash(slot)
		if !ok {
			return nil, quepaxa.ErrCompacted
		}
	}
	if !ready() {
		return nil, ErrNotReady
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &peerfb.ResponseT{ClusterId: string(server.cluster), ConfigId: req.ConfigId, ProposerId: string(core.NodeID()), Tip: uint64(slot), Value: prefix[:]}, nil
}
