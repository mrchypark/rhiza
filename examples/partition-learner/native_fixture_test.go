package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestNativeFixtureProbePause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		newHandler := func() http.Handler {
			mux := http.NewServeMux()
			ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
			mux.HandleFunc("GET /readyz", ok)
			mux.HandleFunc("GET /partition", ok)
			return nativeFixtureHandler(mux, "fixture", ok, func(_ context.Context, auth, nonce string) (network.RecoveryProbe, error) {
				if auth != "Bearer admin" {
					return network.RecoveryProbe{}, managedsql.ErrGuardProbeForbidden
				}
				return network.RecoveryProbe{Nonce: nonce}, nil
			})
		}
		first, second := newHandler(), newHandler()
		check := func(h http.Handler, method, path string, status int, tokens ...string) string {
			t.Helper()
			r := httptest.NewRequest(method, path, nil)
			for _, token := range tokens {
				r.Header.Add("Authorization", "Bearer "+token)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != status {
				t.Fatalf("%s %s: got %d, want %d", method, path, w.Code, status)
			}
			return w.Body.String()
		}
		const pause = "/fixture?step=pause-probe"
		probe := "/recovery/probe?nonce=" + strings.Repeat("a", 64)
		check(first, "POST", pause, 403)
		check(first, "POST", pause, 403, "partition")
		check(first, "POST", pause, 403, "fixture", "fixture")
		check(first, "GET", probe, 200, "admin")
		if check(first, "POST", pause, 200, "fixture") != "ok" {
			t.Fatal("pause was not acknowledged")
		}
		check(first, "GET", probe, 503, "admin")
		check(first, "GET", probe, 403, "fixture")
		check(second, "GET", probe, 200, "admin")
		check(first, "GET", "/readyz", 204)
		check(first, "GET", "/partition", 204)
		check(first, "POST", "/fixture?step=update", 204, "fixture")
		time.Sleep(45*time.Second - time.Nanosecond)
		check(first, "GET", probe, 503, "admin")
		time.Sleep(time.Nanosecond)
		check(first, "GET", probe, 200, "admin")
	})
}
