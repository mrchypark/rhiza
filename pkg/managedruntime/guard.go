package managedruntime

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"time"

	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

type guardProbe struct {
	token, cluster, node, durability string
	query                            func(context.Context, managedsql.QueryRequest) (managedsql.QueryResponse, error)
}

// WithGuardHandler installs the control endpoints for OpenAppFromEnvironment.
// Direct and unguarded managed applications keep their own HTTP contract.
func WithGuardHandler(app App, next http.Handler) http.Handler {
	if a, ok := app.(managedApp); ok {
		return a.runtime.GuardHandler(next)
	}
	return next
}

// GuardHandler reserves only the authenticated /recovery/probe
// on a trusted embedded SQL host. Mount it outside the application's router.
// It never grants a lease, authenticates app requests or authorizes external effects.
// Unguarded runtimes return next unchanged.
func (r *Runtime) GuardHandler(next http.Handler) http.Handler {
	if r.guard == nil {
		return next
	}
	return r.guard.wrap(next)
}

// GuardProbeHandler is the reference host adapter. Embedded callers should use
// Runtime.GuardHandler so identity and Query come from the same verified host.
func GuardProbeHandler(next http.Handler, cfg managedsql.Config, query func(context.Context, managedsql.QueryRequest) (managedsql.QueryResponse, error)) http.Handler {
	return newGuardProbe(cfg, query).wrap(next)
}

func newGuardProbe(cfg managedsql.Config, query func(context.Context, managedsql.QueryRequest) (managedsql.QueryResponse, error)) *guardProbe {
	return &guardProbe{token: cfg.Runtime.AdminToken, cluster: string(cfg.Runtime.ClusterID),
		node: string(cfg.Runtime.NodeID), durability: string(cfg.Runtime.ObjStoreDurability), query: query}
}

func (g *guardProbe) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/recovery/probe" {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		q := r.URL.Query()
		nonce := q.Get("nonce")
		_, err := hex.DecodeString(nonce)
		if r.Method != http.MethodGet || g.token == "" || len(r.Header.Values("Authorization")) != 1 ||
			subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+g.token)) != 1 ||
			len(q) != 1 || len(q["nonce"]) != 1 || err != nil || len(nonce) != 64 {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		result, err := g.query(ctx, managedsql.QueryRequest{SQL: "SELECT 1", Consistency: "linearizable"})
		if err != nil || ctx.Err() != nil {
			http.Error(w, "quorum unverified", http.StatusServiceUnavailable)
			return
		}
		probe := network.RecoveryProbe{Nonce: nonce, Status: network.VoterRecoveryStatus{
			ClusterID: g.cluster, NodeID: g.node, Durability: g.durability,
			Ready: true, Quorum: true, CertifiedTip: result.ConsensusTip, AppliedTip: result.AppliedSlot,
		}}
		payload, err := json.Marshal(probe)
		if err != nil {
			http.Error(w, "probe unavailable", http.StatusServiceUnavailable)
			return
		}
		mac := hmac.New(sha256.New, []byte(g.token))
		mac.Write(payload)
		probe.MAC = hex.EncodeToString(mac.Sum(nil))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(probe)
	})
}
