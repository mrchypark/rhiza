package managedsql

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/mrchypark/rhiza/pkg/network"
)

// ErrGuardProbeForbidden rejects malformed or unauthorized operator challenges.
var ErrGuardProbeForbidden = errors.New("guard probe forbidden")

// GuardProbe answers a fresh operator challenge using the guarded linearizable
// path, never local readiness. Authorization is the entire Bearer header.
func (h *Host) GuardProbe(ctx context.Context, authorization, nonce string) (network.RecoveryProbe, error) {
	return guardProbe(ctx, h.cfg, h.Query, authorization, nonce)
}

func guardProbe(ctx context.Context, cfg Config, query func(context.Context, QueryRequest) (QueryResponse, error), authorization, nonce string) (network.RecoveryProbe, error) {
	token := cfg.Runtime.AdminToken
	if !cfg.ExperimentalGenerationGuard || token == "" || len(nonce) != 64 ||
		subtle.ConstantTimeCompare([]byte(authorization), []byte("Bearer "+token)) != 1 {
		return network.RecoveryProbe{}, ErrGuardProbeForbidden
	}
	if _, err := hex.DecodeString(nonce); err != nil {
		return network.RecoveryProbe{}, ErrGuardProbeForbidden
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	res, err := query(ctx, QueryRequest{SQL: "SELECT 1", Consistency: "linearizable"})
	if err != nil {
		return network.RecoveryProbe{}, err
	}
	probe := network.RecoveryProbe{Nonce: nonce, Status: network.VoterRecoveryStatus{
		ClusterID: string(cfg.Runtime.ClusterID), NodeID: string(cfg.Runtime.NodeID),
		Durability: string(cfg.Runtime.ObjStoreDurability), Ready: true, Quorum: true,
		CertifiedTip: res.ConsensusTip, AppliedTip: res.AppliedSlot,
	}}
	payload, err := json.Marshal(probe)
	if err != nil {
		return network.RecoveryProbe{}, err
	}
	mac := hmac.New(sha256.New, []byte(token))
	mac.Write(payload)
	probe.MAC = hex.EncodeToString(mac.Sum(nil))
	return probe, nil
}
