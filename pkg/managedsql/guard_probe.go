package managedsql

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// ErrGuardProbeForbidden rejects malformed or unauthorized operator challenges.
var ErrGuardProbeForbidden = errors.New("guard probe forbidden")

type guardProbeFlushKey struct{}

// WithGuardProbeFlush requests that GuardProbe synchronously flush the node's
// object-store archive through the verified linearizable ConsensusTip before
// signing the probe response.
func WithGuardProbeFlush(ctx context.Context) context.Context {
	return context.WithValue(ctx, guardProbeFlushKey{}, true)
}

func guardProbeFlushRequested(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(guardProbeFlushKey{}).(bool)
	return v
}

// AuthorizeGuardAdmin verifies that authorization matches the node's
// guarded AdminToken in constant time without exposing the token value.
func (h *Host) AuthorizeGuardAdmin(authorization string) error {
	if h == nil {
		return ErrGuardProbeForbidden
	}
	token := h.cfg.Runtime.AdminToken
	if !h.cfg.ExperimentalGenerationGuard || token == "" ||
		subtle.ConstantTimeCompare([]byte(authorization), []byte("Bearer "+token)) != 1 {
		return ErrGuardProbeForbidden
	}
	return nil
}

// GuardProbe answers a fresh operator challenge using the guarded linearizable
// path, never local readiness. Authorization is the entire Bearer header.
func (h *Host) GuardProbe(ctx context.Context, authorization, nonce string) (network.RecoveryProbe, error) {
	var flush func(context.Context, uint64) error
	queryFn := h.Query
	quorumVerified := true
	if guardProbeFlushRequested(ctx) {
		flush = func(flushCtx context.Context, tip uint64) error {
			n, release, ok := h.openNodeForWrite()
			if !ok {
				return network.ErrDurabilityUnavailable
			}
			defer release()
			return n.SyncManagedArchiveThrough(flushCtx, quepaxa.Slot(tip))
		}
		queryFn = func(qCtx context.Context, req QueryRequest) (QueryResponse, error) {
			res, err := h.Query(qCtx, req)
			if err == nil {
				return res, nil
			}
			// If the operator crashed after reserving a transition on our exact
			// authority binding and before sealing the Async archive, linearizable
			// admission rejects new queries. Fall back to flushing the node's
			// local certified tip (marking Quorum=false so the operator requires
			// a voter quorum of flush responses and takes the max CertifiedTip).
			if !h.isTransitionReservedForAuthority(qCtx) {
				return QueryResponse{}, err
			}
			n, release, ok := h.openNodeForWrite()
			if !ok {
				return QueryResponse{}, err
			}
			defer release()
			tip, tipErr := n.ManagedCertifiedTip(qCtx)
			if tipErr != nil || tip == 0 {
				return QueryResponse{}, err
			}
			quorumVerified = false
			return QueryResponse{ConsensusTip: uint64(tip), AppliedSlot: uint64(tip)}, nil
		}
	}
	return guardProbeWithMembership(ctx, h.cfg, queryFn, h.guardMembership, flush, &quorumVerified, authorization, nonce)
}

func (h *Host) isTransitionReservedForAuthority(ctx context.Context) bool {
	if h.cfg.Store == nil {
		return false
	}
	initial, err := operator.LoadV1Alpha2ApplicationInit(ctx, h.cfg.Store, h.cfg.Ref)
	if err != nil || initial.Assignment().Plan != h.cfg.Plan || initial.Assignment().State != "Consumed" {
		return false
	}
	a, err := initial.Admission()
	if err != nil || a.Authority() != h.authority {
		return false
	}
	tr := bytes.TrimSpace(a.Transition())
	return len(tr) > 0 && !bytes.Equal(tr, []byte("null"))
}

func guardProbe(ctx context.Context, cfg Config, query func(context.Context, QueryRequest) (QueryResponse, error), authorization, nonce string) (network.RecoveryProbe, error) {
	return guardProbeWithMembership(ctx, cfg, query, nil, nil, nil, authorization, nonce)
}

func (h *Host) guardMembership(ctx context.Context) (uint64, []network.VoterRecoveryMember, error) {
	n, release, ok := h.openNodeForWrite()
	if !ok {
		return 0, nil, network.ErrDurabilityUnavailable
	}
	defer release()
	current, err := n.ManagedCurrentCluster(ctx)
	if err != nil {
		return 0, nil, err
	}
	members := make([]network.VoterRecoveryMember, 0, len(current.Members))
	for _, member := range current.Members {
		members = append(members, network.VoterRecoveryMember{NodeID: string(member.ID), PeerURL: member.PeerURL})
	}
	slices.SortFunc(members, func(a, b network.VoterRecoveryMember) int {
		if a.NodeID < b.NodeID {
			return -1
		}
		if a.NodeID > b.NodeID {
			return 1
		}
		return 0
	})
	return uint64(current.ConfigID), members, nil
}

func guardProbeWithMembership(ctx context.Context, cfg Config, query func(context.Context, QueryRequest) (QueryResponse, error), membership func(context.Context) (uint64, []network.VoterRecoveryMember, error), flush func(context.Context, uint64) error, quorumVerified *bool, authorization, nonce string) (network.RecoveryProbe, error) {
	token := cfg.Runtime.AdminToken
	if !cfg.ExperimentalGenerationGuard || token == "" || len(nonce) != 64 ||
		subtle.ConstantTimeCompare([]byte(authorization), []byte("Bearer "+token)) != 1 {
		return network.RecoveryProbe{}, ErrGuardProbeForbidden
	}
	if _, err := hex.DecodeString(nonce); err != nil {
		return network.RecoveryProbe{}, ErrGuardProbeForbidden
	}
	timeout := 5 * time.Second
	if flush != nil {
		timeout = 15 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := query(ctx, QueryRequest{SQL: "SELECT 1", Consistency: "linearizable"})
	if err != nil {
		return network.RecoveryProbe{}, err
	}
	if flush != nil {
		if err := flush(ctx, res.ConsensusTip); err != nil {
			return network.RecoveryProbe{}, err
		}
	}
	quorum := true
	if quorumVerified != nil {
		quorum = *quorumVerified
	}
	probe := network.RecoveryProbe{Nonce: nonce, Status: network.VoterRecoveryStatus{
		ClusterID: string(cfg.Runtime.ClusterID), NodeID: string(cfg.Runtime.NodeID),
		Durability: string(cfg.Runtime.ObjStoreDurability), Ready: true, Quorum: quorum,
		CertifiedTip: res.ConsensusTip, AppliedTip: res.AppliedSlot,
	}}
	if membership != nil {
		configID, members, err := membership(ctx)
		if err != nil || configID == 0 || len(members) < 3 {
			return network.RecoveryProbe{}, fmt.Errorf("guard membership unavailable")
		}
		probe.Status.ConfigID, probe.Status.Members = configID, members
	}
	payload, err := json.Marshal(probe)
	if err != nil {
		return network.RecoveryProbe{}, err
	}
	mac := hmac.New(sha256.New, []byte(token))
	mac.Write(payload)
	probe.MAC = hex.EncodeToString(mac.Sum(nil))
	return probe, nil
}
