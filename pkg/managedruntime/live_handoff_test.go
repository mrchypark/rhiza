package managedruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestLiveHandoffMiddlewareDrainSealAndForwardToGreen(t *testing.T) {
	const adminToken = "test-admin-secret"
	op := strings.Repeat("a", 64)
	otherOp := strings.Repeat("b", 64)

	// Real Green HTTP backend server to verify actual TCP proxying (headers, query, body, SSE).
	greenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/episodes":
			body, _ := io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Backend", "green")
			w.Header().Set("X-Echo-Host", r.Host)
			w.Header().Set("X-Echo-ReqID", r.Header.Get("X-Request-Id"))
			w.Header().Set("X-Echo-Hop", r.Header.Get("X-Drop-Me"))
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write(body)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/episodes":
			w.Header().Set("X-Backend", "green")
			w.Header().Set("X-Echo-Query", r.URL.RawQuery)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"from":"green"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/events":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("event: update\ndata: {\"backend\":\"green\"}\n\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer greenSrv.Close()
	greenAddr := strings.TrimPrefix(greenSrv.URL, "http://")

	inFlightEntered := make(chan struct{})
	inFlightRelease := make(chan struct{})
	var blueSealed atomic.Bool

	blueMux := http.NewServeMux()
	blueMux.HandleFunc("/v1/episodes", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			close(inFlightEntered)
			<-inFlightRelease
			w.Header().Set("X-Backend", "blue")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"from":"blue-inflight"}`))
			return
		}
		if blueSealed.Load() {
			http.Error(w, "archive sealed", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("X-Backend", "blue")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"from":"blue"}`))
	})

	handler := LiveHandoffHandler(
		blueMux,
		func(context.Context, string, string) (network.RecoveryProbe, error) {
			return network.RecoveryProbe{Nonce: op}, nil
		},
		func(auth string) error {
			if auth != "Bearer "+adminToken {
				return managedsql.ErrGuardProbeForbidden
			}
			return nil
		},
		LiveHandoffOptions{Wait: 5 * time.Second, MaxPending: 16},
	)
	blueSrv := httptest.NewServer(handler)
	defer blueSrv.Close()

	// 1. Unauthorized drain / handoff must return 403.
	resp, err := http.Post(blueSrv.URL+"/recovery/drain", "application/json", strings.NewReader(`{"operation":"`+op+`","targetUID":"green-uid"}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for unauthorized drain, got %d", resp.StatusCode)
	}

	// 2. Start an in-flight write on Blue, then trigger POST /recovery/drain.
	inFlightDone := make(chan int, 1)
	go func() {
		r, err := http.Post(blueSrv.URL+"/v1/episodes", "application/json", strings.NewReader(`{"id":1}`))
		if err != nil {
			inFlightDone <- 0
			return
		}
		_ = r.Body.Close()
		inFlightDone <- r.StatusCode
	}()
	<-inFlightEntered

	drainDone := make(chan int, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, blueSrv.URL+"/recovery/drain", strings.NewReader(`{"operation":"`+op+`","targetUID":"green-uid"}`))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			drainDone <- 0
			return
		}
		_ = r.Body.Close()
		drainDone <- r.StatusCode
	}()

	// Wait briefly until Blue enters draining phase.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case code := <-drainDone:
			t.Fatalf("drain completed prematurely before in-flight write finished: %d", code)
		default:
		}
		// Check reads still serve 0ms on Blue while draining.
		r, err := http.Get(blueSrv.URL + "/v1/episodes")
		if err == nil && r.StatusCode == http.StatusOK && r.Header.Get("X-Backend") == "blue" {
			_ = r.Body.Close()
			break
		}
		if r != nil {
			_ = r.Body.Close()
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Release in-flight write: both the in-flight write and drain must now complete 201 / 200.
	close(inFlightRelease)
	if code := <-inFlightDone; code != http.StatusCreated {
		t.Fatalf("expected in-flight write=201, got %d", code)
	}
	if code := <-drainDone; code != http.StatusOK {
		t.Fatalf("expected drain=200, got %d", code)
	}

	// 3. Conflicting operation must be rejected with 409 Conflict.
	conflictReq, _ := http.NewRequest(http.MethodPost, blueSrv.URL+"/recovery/drain", strings.NewReader(`{"operation":"`+otherOp+`","targetUID":"other-uid"}`))
	conflictReq.Header.Set("Authorization", "Bearer "+adminToken)
	conflictResp, err := http.DefaultClient.Do(conflictReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = conflictResp.Body.Close()
	if conflictResp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 for conflicting drain op, got %d", conflictResp.StatusCode)
	}

	// 4. Queue a new REST write AND a sealed linearizable read on Blue while drained.
	queuedWriteRes := make(chan *http.Response, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, blueSrv.URL+"/v1/episodes", strings.NewReader(`{"title":"queued"}`))
		req.Host = "yeoul.example.com"
		req.Header.Set("X-Request-Id", "req-99")
		req.Header.Set("Connection", "X-Drop-Me")
		req.Header.Set("X-Drop-Me", "secret")
		r, _ := http.DefaultClient.Do(req)
		queuedWriteRes <- r
	}()

	blueSealed.Store(true)
	sealedReadRes := make(chan *http.Response, 1)
	go func() {
		r, _ := http.Get(blueSrv.URL + "/v1/episodes?limit=7")
		sealedReadRes <- r
	}()

	time.Sleep(50 * time.Millisecond)

	// 5. Push POST /recovery/handoff with verified Green target.
	handoffBody, _ := json.Marshal(liveHandoffRequest{
		Operation: op,
		TargetUID: "green-uid",
		Targets:   []string{greenAddr},
	})
	hReq, _ := http.NewRequest(http.MethodPost, blueSrv.URL+"/recovery/handoff", bytes.NewReader(handoffBody))
	hReq.Header.Set("Authorization", "Bearer "+adminToken)
	hResp, err := http.DefaultClient.Do(hReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = hResp.Body.Close()
	if hResp.StatusCode != http.StatusOK {
		t.Fatalf("expected handoff=200, got %d", hResp.StatusCode)
	}

	// Verify queued write forwarded to Green with exact body, headers, Host, and hop-by-hop stripped.
	wResp := <-queuedWriteRes
	if wResp == nil {
		t.Fatal("queued write failed")
	}
	wBody, _ := io.ReadAll(wResp.Body)
	_ = wResp.Body.Close()
	if wResp.StatusCode != http.StatusCreated || wResp.Header.Get("X-Backend") != "green" ||
		wResp.Header.Get("X-Echo-Host") != "yeoul.example.com" ||
		wResp.Header.Get("X-Echo-ReqID") != "req-99" ||
		wResp.Header.Get("X-Echo-Hop") != "" ||
		string(wBody) != `{"title":"queued"}` {
		t.Fatalf("unexpected forwarded write: status=%d headers=%v body=%q", wResp.StatusCode, wResp.Header, string(wBody))
	}

	// Verify sealed read transparently retried on Green with preserved query string.
	rResp := <-sealedReadRes
	if rResp == nil {
		t.Fatal("sealed read failed")
	}
	rBody, _ := io.ReadAll(rResp.Body)
	_ = rResp.Body.Close()
	if rResp.StatusCode != http.StatusOK || rResp.Header.Get("X-Backend") != "green" ||
		rResp.Header.Get("X-Echo-Query") != "limit=7" || string(rBody) != `{"from":"green"}` {
		t.Fatalf("unexpected retried read: status=%d headers=%v body=%q", rResp.StatusCode, rResp.Header, string(rBody))
	}

	// 6. Late-arriving SSE stream after handoff forwards directly to Green.
	sseResp, err := http.Get(blueSrv.URL + "/events")
	if err != nil {
		t.Fatal(err)
	}
	sseBody, _ := io.ReadAll(sseResp.Body)
	_ = sseResp.Body.Close()
	if sseResp.StatusCode != http.StatusOK || !strings.Contains(string(sseBody), `"backend":"green"`) {
		t.Fatalf("unexpected SSE forward: status=%d body=%q", sseResp.StatusCode, string(sseBody))
	}
}
