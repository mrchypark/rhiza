package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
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
	// 3. Downstream client disconnect during 200 OK /execute response copy must not poison g.uncertain.
	g.transport = gateTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("committed"))}, nil
	})
	func() {
		defer func() {
			if rec := recover(); rec != http.ErrAbortHandler {
				t.Fatalf("expected ErrAbortHandler on client disconnect, got %v", rec)
			}
		}()
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/execute", strings.NewReader("payload"))
		req.Header.Set("Authorization", "Bearer test-client")
		fw := &failingWriter{}
		g.ServeHTTP(fw, req)
	}()
	if g.uncertain {
		t.Fatal("downstream disconnect after 200 OK poisoned g.uncertain")
	}
	// 4. Transient sync error after cutover must not regress phase from "green" to "draining".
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
