package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestGuardProbeRejectsAmbiguousHTTP(t *testing.T) {
	nonce := strings.Repeat("a", 64)
	path := "/recovery/probe?nonce=" + nonce
	handler := managedruntime.GuardProbeHandler(http.NotFoundHandler(), func(context.Context, string, string) (network.RecoveryProbe, error) {
		t.Error("invalid request reached guarded read")
		return network.RecoveryProbe{}, nil
	})
	for _, tc := range []struct{ name, target string }{
		{"duplicate authorization", path},
		{"duplicate nonce", path + "&nonce=" + nonce},
		{"other key", path + "&extra=1"},
		{"empty exclusion", path + "&exclude="},
		{"invalid escape", path + "&bad=%zz"},
		{"empty pair", path + "&"},
		{"encoded key", "/recovery/probe?%6eonce=" + nonce},
		{"encoded nonce", "/recovery/probe?nonce=%61" + nonce[1:]},
		{"encoded path", "/recovery/%70robe?nonce=" + nonce},
		{"nonhex", path[:len(path)-1] + "x"},
		{"short", path[:len(path)-1]},
		{"wrong method", path},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.target, nil)
			req.Header.Set("Authorization", "Bearer private-test")
			switch tc.name {
			case "duplicate authorization":
				req.Header.Add("authorization", "Bearer private-test")
			case "wrong method":
				req.Method = http.MethodPost
			}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			if w.Code != http.StatusForbidden {
				t.Fatalf("status %d, want 403", w.Code)
			}
		})
	}
}

func TestGuardProbeHTTP(t *testing.T) {
	nonce := strings.Repeat("a", 64)
	healthy := true
	calls := 0
	handler := managedruntime.GuardProbeHandler(http.NotFoundHandler(), func(ctx context.Context, authorization, challenge string) (network.RecoveryProbe, error) {
		if authorization != "Bearer private-test" || nonce != challenge {
			return network.RecoveryProbe{}, managedsql.ErrGuardProbeForbidden
		}
		calls++
		if !healthy {
			return network.RecoveryProbe{}, errors.New("lost quorum")
		}
		return network.RecoveryProbe{Nonce: challenge}, nil
	})
	req := httptest.NewRequest(http.MethodGet, "/recovery/probe?nonce="+nonce, nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden || calls != 0 {
		t.Fatal("unauthenticated probe reached runtime")
	}
	req.Header.Set("Authorization", "Bearer private-test")
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	var probe network.RecoveryProbe
	if json.Unmarshal(w.Body.Bytes(), &probe) != nil || probe.Nonce != nonce || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("probe not bound to read result")
	}
	healthy = false
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusServiceUnavailable || calls != 2 {
		t.Fatal("failed read reported quorum")
	}
}
