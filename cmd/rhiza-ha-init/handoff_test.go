package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type gateAPI struct {
	control                                        map[string]string
	recordUID, selected, serviceUID, digest, ready string
	conflict                                       bool
	acks                                           int
}

func (a *gateAPI) Get(_ context.Context, path string, out any) error {
	var value any
	meta := map[string]any{"namespace": "ns", "resourceVersion": "79"}
	labels := map[string]string{clusterLabel: a.selected, generationLabel: "0"}
	switch {
	case path == "/api/v1/namespaces/ns/configmaps/sql-handoff":
		meta["name"], meta["uid"] = "sql-handoff", a.recordUID
		value = map[string]any{"metadata": meta, "data": a.control}
	case path == "/api/v1/namespaces/ns/services/sql":
		meta["name"], meta["uid"] = "sql", a.serviceUID
		meta["annotations"] = map[string]string{cutoverMarker: a.digest, sourceMarker: "blue"}
		value = map[string]any{"metadata": meta, "spec": map[string]any{"selector": labels, "ports": []any{map[string]any{"port": 8080, "targetPort": 8080, "protocol": "TCP"}}}}
	case strings.HasPrefix(path, "/api/v1/namespaces/ns/pods?labelSelector="):
		meta["uid"], meta["labels"] = "pod", labels
		ip := "10.1.1.1"
		if a.selected == "green" {
			ip = "10.1.1.2"
		}
		port := map[string]any{"name": "http", "protocol": "TCP", "containerPort": 8080}
		pod := map[string]any{"metadata": meta,
			"spec":   map[string]any{"containers": []any{map[string]any{"ports": []any{port}}}},
			"status": map[string]any{"podIP": ip, "phase": "Running", "conditions": []any{map[string]any{"type": "Ready", "status": a.ready}}}}
		value = map[string]any{"items": []any{pod}}
	default:
		return errors.New("unexpected Kubernetes read")
	}
	b, _ := json.Marshal(value)
	return json.Unmarshal(b, out)
}

func (a *gateAPI) Put(_ context.Context, path string, value, out any) error {
	m := value.(map[string]json.RawMessage)
	var meta handoffMeta
	if path != "/api/v1/namespaces/ns/configmaps/sql-handoff" || json.Unmarshal(m["metadata"], &meta) != nil || meta.UID != a.recordUID || meta.ResourceVersion != "79" || a.conflict {
		return errors.New("CAS failed")
	}
	a.acks++
	return json.Unmarshal(m["data"], &a.control)
}

func newGateFixture() (*gateAPI, *handoffController) {
	api := &gateAPI{control: map[string]string{"serviceUID": "svc", "sourceUID": "blue"}, recordUID: "control", selected: "blue", serviceUID: "svc", ready: "True"}
	c := &handoffController{api: api, ns: "ns", service: "sql", serviceUID: "svc", source: "blue", gateway: newHandoffGateway(time.Second, 1)}
	c.gateway.readPaths = map[string]bool{"POST:/query": true, "GET:/events": true, "GET:/v1/episodes": true, "GET:/readyz": true}
	return api, c
}

func (a *gateAPI) drain() {
	a.control["phase"] = "drain"
	a.control["targetUID"] = "green"
	a.control["operation"] = strings.Repeat("a", 64)
}

type gateTransport func(*http.Request) (*http.Response, error)

func (fn gateTransport) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func gateCall(ctx context.Context, g *handoffGateway, path string) int {
	method := "POST"
	if path == "/readyz" || path == "/handoff/status" {
		method = "GET"
	}
	r := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader("payload"))
	r.Header.Set("Authorization", "Bearer test-client")
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	return w.Code
}

func TestHandoffDrainBeforeCutover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		api, c := newGateFixture()
		g := c.gateway
		entered, release := make(chan struct{}), make(chan struct{})
		blueSealed := false
		g.transport = gateTransport(func(r *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(r.Body)
			if string(body) != "payload" || r.Header.Get("Authorization") != "Bearer test-client" {
				t.Error("request changed")
			}
			switch r.URL.Host + r.URL.Path {
			case "10.1.1.1:8080/execute":
				close(entered)
				<-release
			case "10.1.1.1:8080/query":
				if blueSealed {
					return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader("sealed"))}, nil
				}
			case "10.1.1.2:8080/execute", "10.1.1.2:8080/query":
			default:
				t.Errorf("wrong upstream: %s%s", r.URL.Host, r.URL.Path)
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("ok"))}, nil
		})
		if err := c.sync(ctx); err != nil {
			t.Fatal(err)
		}
		written, queuedWrite, sealedRead := make(chan int, 1), make(chan int, 1), make(chan int, 1)
		go func() { written <- gateCall(ctx, g, "/execute") }()
		<-entered
		api.drain()
		if err := c.sync(ctx); err != nil || api.acks != 0 {
			t.Fatalf("premature drain: %v", err)
		}
		// Reads keep serving immediately on Blue with 0ms stall while writes drain!
		if gateCall(ctx, g, "/query") != 200 {
			t.Fatal("read stalled or failed during Blue write drain")
		}
		// New writes queue behind the drain gate (limit=1), while a second write rejects 503.
		go func() { queuedWrite <- gateCall(ctx, g, "/execute") }()
		synctest.Wait()
		if gateCall(ctx, g, "/readyz") != 204 || gateCall(ctx, g, "/execute") != 503 || g.status.Pending != 1 {
			t.Fatal("unbounded queue or ready lost")
		}
		close(release)
		if <-written != 200 {
			t.Fatal("lost Blue result")
		}
		api.conflict = true
		if c.sync(ctx) == nil || api.acks != 0 {
			t.Fatal("CAS conflict ignored")
		}
		api.conflict = false
		if err := c.sync(ctx); err != nil || api.acks != 1 || api.control["ack"] != api.control["operation"] || g.status.Phase != "drained" {
			t.Fatalf("invalid drain: %v", err)
		}
		// Once Blue seals its archive (503 on linearizable /query), read waits for Green transparently.
		g.limit = 2
		blueSealed = true
		go func() { sealedRead <- gateCall(ctx, g, "/query") }()
		synctest.Wait()
		if g.status.Pending != 2 {
			t.Fatalf("expected queued write + sealed linearizable read pending=2, got %d", g.status.Pending)
		}
		api.selected = "green"
		if c.sync(ctx) == nil {
			t.Fatal("unproven cutover")
		}
		api.digest = strings.Repeat("c", 64)
		api.ready = "False"
		if c.sync(ctx) == nil {
			t.Fatal("unready target")
		}
		api.ready = "True"
		if err := c.sync(ctx); err != nil {
			t.Fatal(err)
		}
		if <-queuedWrite != 200 || <-sealedRead != 200 || g.status.Phase != "green" || g.status.Pending != 0 || g.status.Queued != 2 {
			t.Fatalf("unexpected delivery: %+v", g.status)
		}
		api.selected = "blue"
		if c.sync(ctx) == nil || len(g.hosts) > 0 || len(g.readHosts) > 0 {
			t.Fatal("reopened Blue")
		}
	})
}

func TestHandoffRejectsAmbiguousDrainAndRebinding(t *testing.T) {
	ctx := t.Context()
	api, c := newGateFixture()
	if err := c.sync(ctx); err != nil {
		t.Fatal(err)
	}
	calls := 0
	c.gateway.transport = gateTransport(func(*http.Request) (*http.Response, error) {
		calls++
		return nil, io.ErrUnexpectedEOF
	})
	if gateCall(ctx, c.gateway, "/execute") != 502 || calls != 1 {
		t.Fatal("ambiguous write retried or hidden")
	}
	api.drain()
	if err := c.sync(ctx); err != nil || api.acks != 0 {
		t.Fatalf("uncertain writer acknowledged: %v", err)
	}
	_, restarted := newGateFixture()
	restarted.api = api
	if restarted.sync(ctx) == nil || api.acks != 0 {
		t.Fatal("restart inherited ambiguous drain")
	}
	api.control["ack"] = api.control["operation"]
	api.selected = "green"
	api.digest = strings.Repeat("a", 64)
	if err := restarted.sync(ctx); err != nil || restarted.gateway.status.Phase != "green" {
		t.Fatalf("recorded drain ignored: %v", err)
	}
	api.recordUID = "other"
	if restarted.sync(ctx) == nil || len(restarted.gateway.hosts) != 0 {
		t.Fatal("control replacement accepted")
	}
}

func TestHandoffBoundsAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newHandoffGateway(time.Second, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan int, 1)
		go func() { done <- gateCall(ctx, g, "/execute") }()
		synctest.Wait()
		cancel()
		if <-done != 503 || gateCall(t.Context(), g, "/query") != 503 || g.status.Forwarded != 0 || g.status.Pending != 0 {
			t.Fatal("expired or canceled request forwarded")
		}
	})
}

type ctxCheckReader struct {
	ctx  context.Context
	data string
	done bool
}

func (r *ctxCheckReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if r.done {
		return 0, io.EOF
	}
	r.done = true
	return copy(p, r.data), io.EOF
}

func (r *ctxCheckReader) Close() error { return nil }

type failingWriter struct {
	hdr  http.Header
	code int
}

func (w *failingWriter) Header() http.Header {
	if w.hdr == nil {
		w.hdr = make(http.Header)
	}
	return w.hdr
}

func (w *failingWriter) WriteHeader(code int) { w.code = code }

func (w *failingWriter) Write(p []byte) (int, error) {
	return 0, errors.New("client disconnected")
}

func TestHandoffQueryContextAndBlueErrorAndDisconnect(t *testing.T) {
	ctx := t.Context()
	api, c := newGateFixture()
	g := c.gateway
	if err := c.sync(ctx); err != nil {
		t.Fatal(err)
	}
	// 1. /query must keep upstream request context alive until resp.Body is read.
	g.transport = gateTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: &ctxCheckReader{ctx: r.Context(), data: "ok"}}, nil
	})
	if code := gateCall(ctx, g, "/query"); code != 200 {
		t.Fatalf("expected 200 with live upstream ctx, got %d", code)
	}
	// 2. Steady-state Blue 503 on /query (even during a transient pre-drain sync error)
	// must return 503 immediately without spinning or blocking for Green.
	api.ready = "False"
	if err := c.sync(ctx); err == nil {
		t.Fatal("expected error when blue backend unready")
	}
	if g.status.Phase != "blue" {
		t.Fatalf("pre-drain sync error falsely changed phase to %q", g.status.Phase)
	}
	g.transport = gateTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader("busy"))}, nil
	})
	if code := gateCall(ctx, g, "/query"); code != 503 {
		t.Fatalf("expected immediate 503 on steady-state blue, got %d", code)
	}
	api.ready = "True"
	if err := c.sync(ctx); err != nil {
		t.Fatal(err)
	}
	// 3. Transient sync error after cutover must not regress phase from "green" to "draining".
	api.drain()
	if err := c.sync(ctx); err != nil || api.acks != 1 {
		t.Fatalf("drain failed: %v", err)
	}
	api.selected = "green"
	api.digest = strings.Repeat("d", 64)
	if err := c.sync(ctx); err != nil || g.status.Phase != "green" {
		t.Fatalf("cutover failed: %v phase=%s", err, g.status.Phase)
	}
	api.ready = "False"
	if err := c.sync(ctx); err == nil {
		t.Fatal("expected error when green backend unready")
	}
	if g.status.Phase != "green" {
		t.Fatalf("transient error after cutover regressed phase to %q", g.status.Phase)
	}
}

func TestHandoffUnifiedRESTHeadersQuerySSEAndAdminSplit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		api, c := newGateFixture()
		g := c.gateway
		g.limit = 4
		blueSealed := false
		var seenMu sync.Mutex
		var seenURL, seenCustom, seenHost, seenConn, seenKeepAlive string
		g.transport = gateTransport(func(r *http.Request) (*http.Response, error) {
			seenMu.Lock()
			seenURL = r.Method + " " + r.URL.RequestURI()
			seenCustom = r.Header.Get("X-Request-Id")
			seenHost = r.Host
			seenConn = r.Header.Get("Connection")
			seenKeepAlive = r.Header.Get("X-Hop-Secret")
			seenMu.Unlock()
			switch {
			case r.URL.Host == "10.1.1.1:8080" && r.URL.Path == "/v1/episodes" && r.Method == http.MethodGet:
				if blueSealed {
					return &http.Response{StatusCode: 503, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("sealed"))}, nil
				}
				return &http.Response{
					StatusCode: 200,
					Header:     http.Header{"Content-Type": {"application/json"}, "X-Backend": {"blue"}},
					Body:       io.NopCloser(strings.NewReader(`{"items":[]}`)),
				}, nil
			case r.URL.Host == "10.1.1.1:8080" && r.URL.Path == "/v1/fail-500" && r.Method == http.MethodPost:
				return &http.Response{StatusCode: 500, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("app error"))}, nil
			case r.URL.Host == "10.1.1.1:8080" && r.URL.Path == "/events" && r.Method == http.MethodGet:
				return &http.Response{
					StatusCode: 200,
					Header:     http.Header{"Content-Type": {"text/event-stream"}},
					Body:       io.NopCloser(strings.NewReader("event: update\ndata: {\"tip\":1}\n\n")),
				}, nil
			case r.URL.Host == "10.1.1.1:8080" && r.URL.Path == "/readyz" && r.Method == http.MethodGet:
				return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("app-ready"))}, nil
			case r.URL.Host == "10.1.1.2:8080":
				return &http.Response{
					StatusCode: 201,
					Header:     http.Header{"Content-Type": {"application/json"}, "X-Backend": {"green"}},
					Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
				}, nil
			default:
				t.Errorf("unexpected upstream request: %s %s%s", r.Method, r.URL.Host, r.URL.RequestURI())
				return &http.Response{StatusCode: 404, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("not found"))}, nil
			}
		})
		if err := c.sync(ctx); err != nil {
			t.Fatal(err)
		}

		// 1. Unauthenticated REST GET with query string, custom header, Host, and hop-by-hop stripping.
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "http://yeoul.local/v1/episodes?limit=10&cursor=abc", nil)
		req.Header.Set("X-Request-Id", "req-42")
		req.Header.Set("Connection", "keep-alive, X-Hop-Secret")
		req.Header.Set("X-Hop-Secret", "drop-me")
		rec := httptest.NewRecorder()
		g.ServeHTTP(rec, req)
		if rec.Code != 200 || rec.Header().Get("X-Backend") != "blue" {
			t.Fatalf("unexpected REST GET response: code=%d headers=%v", rec.Code, rec.Header())
		}
		if seenURL != "GET /v1/episodes?limit=10&cursor=abc" || seenCustom != "req-42" || seenHost != "yeoul.local" || seenConn != "" || seenKeepAlive != "" {
			t.Fatalf("header/query/host mismatch: url=%q custom=%q host=%q conn=%q hop=%q", seenURL, seenCustom, seenHost, seenConn, seenKeepAlive)
		}

		// 2. SSE streaming read on /events succeeds and preserves text/event-stream.
		sseReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/events?view=hosts", nil)
		sseRec := httptest.NewRecorder()
		g.ServeHTTP(sseRec, sseReq)
		if sseRec.Code != 200 || !strings.Contains(sseRec.Body.String(), "event: update") {
			t.Fatalf("unexpected SSE response: code=%d body=%q", sseRec.Code, sseRec.Body.String())
		}

		// 3. Steady-state app HTTP 500 on POST must NOT permanently poison g.uncertain.
		failReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/fail-500", strings.NewReader(`{}`))
		failRec := httptest.NewRecorder()
		g.ServeHTTP(failRec, failReq)
		if failRec.Code != 500 || g.uncertain {
			t.Fatalf("steady-state 500 poisoned uncertain: code=%d uncertain=%v", failRec.Code, g.uncertain)
		}

		// 4. Separate admin listener mode proxies /readyz to the backend app while adminHandler serves gateway /readyz.
		g.inlineAdmin = false
		appReadyRec := httptest.NewRecorder()
		g.ServeHTTP(appReadyRec, httptest.NewRequestWithContext(ctx, http.MethodGet, "/readyz", nil))
		if appReadyRec.Code != 200 || appReadyRec.Body.String() != "app-ready" {
			t.Fatalf("expected /readyz proxied to app when inlineAdmin=false, got code=%d body=%q", appReadyRec.Code, appReadyRec.Body.String())
		}
		adminReadyRec := httptest.NewRecorder()
		g.adminHandler().ServeHTTP(adminReadyRec, httptest.NewRequestWithContext(ctx, http.MethodGet, "/readyz", nil))
		if adminReadyRec.Code != 204 {
			t.Fatalf("expected adminHandler /readyz=204, got %d", adminReadyRec.Code)
		}
		g.inlineAdmin = true

		// 5. During drain: REST GET keeps serving on Blue (0ms), while REST POST queues for Green;
		// once Blue seals (503), REST GET transparently waits and retries on Green.
		api.drain()
		if err := c.sync(ctx); err != nil || api.acks != 1 || g.status.Phase != "drained" {
			t.Fatalf("drain failed: err=%v acks=%d phase=%s", err, api.acks, g.status.Phase)
		}
		recDrainRead := httptest.NewRecorder()
		g.ServeHTTP(recDrainRead, httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/episodes?limit=5", nil))
		if recDrainRead.Code != 200 || recDrainRead.Header().Get("X-Backend") != "blue" {
			t.Fatalf("REST GET failed during drain: code=%d", recDrainRead.Code)
		}
		queuedPost, sealedGet := make(chan int, 1), make(chan int, 1)
		go func() {
			r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/episodes", strings.NewReader(`{"title":"hello"}`))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			g.ServeHTTP(w, r)
			queuedPost <- w.Code
		}()
		blueSealed = true
		go func() {
			r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/episodes", nil)
			w := httptest.NewRecorder()
			g.ServeHTTP(w, r)
			sealedGet <- w.Code
		}()
		synctest.Wait()
		api.selected = "green"
		api.digest = strings.Repeat("e", 64)
		if err := c.sync(ctx); err != nil {
			t.Fatal(err)
		}
		if code := <-queuedPost; code != 201 {
			t.Fatalf("expected queued REST POST=201 on green, got %d", code)
		}
		if code := <-sealedGet; code != 201 {
			t.Fatalf("expected sealed REST GET retried on green=201, got %d", code)
		}
	})
}

func TestHandoffSafeClassification(t *testing.T) {
	reads, err := parseHandoffReadPaths("GET:/events,POST:/query")
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"GET:/recovery/probe", "GET:/events/", "GET:/events,GET:/events", "get:/events", "GET:/a%2fb", "GET:/a//b", "GET:/a/../b", "GET:/events,"} {
		if _, err := parseHandoffReadPaths(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	g := newHandoffGateway(time.Second, 1)
	g.readPaths = reads
	g.update("blue", []string{"blue:80"})
	calls := 0
	g.transport = gateTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: ok\n\n"))}, nil
	})
	for _, target := range []string{"/recovery/probe", "/Recovery/Probe", "/recovery/probe/x", "/recovery%2fprobe", "/recovery/%70robe", "/recovery//probe", "/foo/../recovery/probe", "/recovery/probe/", "/recovery/probe%3f", "/recovery/probe;foo", "/recovery%252fprobe"} {
		w := httptest.NewRecorder()
		g.ServeHTTP(w, httptest.NewRequest("GET", target, nil))
		if w.Code != 400 {
			t.Errorf("%q: got %d", target, w.Code)
		}
	}
	if calls != 0 {
		t.Fatalf("blocked requests reached upstream: %d", calls)
	}
	r := httptest.NewRequest("GET", "/events", nil)
	r.Header.Set("X-HTTP-Method-Override", "POST")
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	if w.Code != 400 || calls != 0 {
		t.Fatal("method override forwarded")
	}
	w = httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/events?x=1", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), "data: ok") || calls != 1 {
		t.Fatal("allowlisted SSE failed")
	}
	for _, target := range []string{"/agents/authorized-keys", "/auth/callback"} {
		if g.isReadRequest(httptest.NewRequest("GET", target, nil)) {
			t.Errorf("%s classified as read", target)
		}
	}
}

func TestHandoffSideEffectGETNeverReplayed(t *testing.T) {
	for _, target := range []string{"/agents/authorized-keys", "/auth/callback"} {
		for _, failure := range []string{"503", "transport"} {
			t.Run(target+"/"+failure, func(t *testing.T) {
				g := newHandoffGateway(10*time.Millisecond, 2)
				g.update("blue", []string{"blue:80"})
				calls := 0
				g.transport = gateTransport(func(*http.Request) (*http.Response, error) {
					calls++
					g.updateRoutes("draining", nil, []string{"blue:80"})
					if failure == "transport" {
						return nil, errors.New("connection lost")
					}
					return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader("unavailable")), Header: make(http.Header)}, nil
				})
				w := httptest.NewRecorder()
				g.ServeHTTP(w, httptest.NewRequest("GET", target, nil))
				if calls != 1 || !g.uncertain {
					t.Fatalf("calls=%d uncertain=%v", calls, g.uncertain)
				}
				if w.Code != 503 && w.Code != 502 {
					t.Fatalf("status %d", w.Code)
				}
				w = httptest.NewRecorder()
				g.ServeHTTP(w, httptest.NewRequest("GET", target, nil))
				if w.Code != 503 || calls != 1 {
					t.Fatalf("draining status=%d calls=%d", w.Code, calls)
				}
			})
		}
	}
}

func TestHandoffWriteDisconnectAfterFlushedHeadersBlocksDrain(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(finished)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("partial"))
		w.(http.Flusher).Flush()
		close(started)
		<-release
		_, _ = w.Write([]byte("completed"))
	}))
	defer upstream.Close()
	defer close(release)

	g := newHandoffGateway(time.Second, 1)
	g.update("blue", []string{strings.TrimPrefix(upstream.URL, "http://")})
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		g.ServeHTTP(&failingWriter{}, httptest.NewRequest("POST", "/execute", nil))
	}()
	<-started
	if got := <-done; got != http.ErrAbortHandler {
		t.Fatalf("expected abort, got %v", got)
	}
	select {
	case <-finished:
		t.Fatal("upstream handler already finished")
	default:
	}
	if g.updateRoutes("draining", nil, nil) {
		t.Fatal("acknowledged incomplete upstream response")
	}
	g.mu.Lock()
	uncertain, inFlight := g.uncertain, g.inFlight
	g.mu.Unlock()
	if !uncertain || inFlight != 0 {
		t.Fatalf("uncertain=%v inFlight=%d", uncertain, inFlight)
	}
}

func TestHandoffLiveSSEDrainClassification(t *testing.T) {
	for _, allow := range []bool{true, false} {
		t.Run(map[bool]string{true: "allowlisted", false: "default-write"}[allow], func(t *testing.T) {
			g := newHandoffGateway(time.Second, 1)
			if allow {
				g.readPaths["GET:/events"] = true
			}
			g.update("blue", []string{"blue:80"})
			reader, writer := io.Pipe()
			g.transport = gateTransport(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: reader}, nil
			})
			done := make(chan struct{})
			go func() {
				defer close(done)
				g.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/events", nil))
			}()
			// A synchronous pipe write confirms the stream is being consumed and remains open.
			if _, err := writer.Write([]byte("data: live\n\n")); err != nil {
				t.Fatal(err)
			}
			if got := g.updateRoutes("draining", nil, []string{"blue:80"}); got != allow {
				t.Errorf("drain ready=%v, allowlisted=%v", got, allow)
			}
			_ = writer.Close()
			<-done
			if !g.updateRoutes("draining", nil, []string{"blue:80"}) {
				t.Error("completed stream still blocks drain")
			}
		})
	}
}
