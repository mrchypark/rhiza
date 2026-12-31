package managedruntime

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

// WithGuardProbe reserves /recovery/probe on the application's own HTTP
// listener for operator challenges. It exposes no application or admin API.
func WithGuardProbe(next http.Handler, app App) http.Handler {
	a, ok := app.(interface {
		GuardProbe(context.Context, string, string) (network.RecoveryProbe, error)
	})
	if !ok {
		return next
	}
	return GuardProbeHandler(next, a.GuardProbe)
}

// GuardProbeHandler serves a managed Host's GuardProbe method on the same
// path and with the same authentication for embedded and reference servers.
func GuardProbeHandler(next http.Handler, probe func(context.Context, string, string) (network.RecoveryProbe, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/recovery/probe" {
			next.ServeHTTP(w, r)
			return
		}
		// URL.Query silently drops malformed pairs and decodes aliases. Accept
		// only the operator's literal challenge (with optional literal &flush=1
		// for planned LiveBlueGreen Async archive flush).
		rawQuery := r.URL.RawQuery
		flush := false
		if trimmed, hasFlush := strings.CutSuffix(rawQuery, "&flush=1"); hasFlush {
			rawQuery = trimmed
			flush = true
		}
		nonce, ok := strings.CutPrefix(rawQuery, "nonce=")
		auth := r.Header.Values("Authorization")
		if r.Method != http.MethodGet || r.URL.EscapedPath() != "/recovery/probe" ||
			len(auth) != 1 || auth[0] == "" || !ok || len(nonce) != 64 {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		if _, err := hex.DecodeString(nonce); err != nil {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		probeCtx := r.Context()
		if flush {
			probeCtx = managedsql.WithGuardProbeFlush(probeCtx)
		}
		result, err := probe(probeCtx, auth[0], nonce)
		if errors.Is(err, managedsql.ErrGuardProbeForbidden) {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		if err != nil {
			http.Error(w, "quorum unverified", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(result)
	})
}
