package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
)

// A single, non-replicated gateway is the admission point for a planned
// handoff. The archive seal, not this in-memory queue, excludes old writers.
type handoffGateway struct {
	mu              sync.Mutex
	status          handoffStatus
	hosts           []string // active write hosts (nil while draining/drained)
	readHosts       []string // active read hosts (retains Blue during drain for 0ms reads)
	open            chan struct{}
	greenOpen       chan struct{}
	greenOpenClosed bool
	inFlight        int // in-flight writes only; reads never block write drain
	started         bool
	uncertain       bool

	wait      time.Duration
	limit     int
	transport http.RoundTripper
}

type handoffStatus struct {
	Phase     string "json:\"phase\""
	Pending   int    "json:\"pending\""
	Queued    uint64 "json:\"queued\""
	Forwarded uint64 "json:\"forwarded\""
	Uncertain bool   "json:\"uncertain,omitempty\""
}

func newHandoffGateway(wait time.Duration, limit int) *handoffGateway {
	return &handoffGateway{
		open: make(chan struct{}), greenOpen: make(chan struct{}), wait: wait, limit: limit,
		transport: &http.Transport{
			DisableKeepAlives: true, DisableCompression: true,
			DialContext: (&net.Dialer{Timeout: 3 * time.Second}).DialContext,
		},
	}
}

func (g *handoffGateway) update(phase string, hosts []string) bool {
	return g.updateRoutes(phase, hosts, hosts)
}

// updateRoutes sets writeHosts and readHosts independently. During planned
// draining/drained, writeHosts is nil (queuing /execute) while readHosts keeps
// serving /query directly on Blue with zero stall.
func (g *handoffGateway) updateRoutes(phase string, writeHosts, readHosts []string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(writeHosts) == 0 && len(g.hosts) > 0 {
		g.open = make(chan struct{})
	} else if len(writeHosts) > 0 && len(g.hosts) == 0 {
		g.started = true
		close(g.open)
	}
	greenReady := phase == "green" && len(readHosts) > 0
	if greenReady && !g.greenOpenClosed {
		g.greenOpenClosed = true
		close(g.greenOpen)
	} else if !greenReady && g.greenOpenClosed {
		g.greenOpen = make(chan struct{})
		g.greenOpenClosed = false
	}
	g.status.Phase = phase
	g.status.Uncertain = g.uncertain
	g.hosts = writeHosts
	g.readHosts = readHosts
	return g.inFlight == 0 && !g.uncertain
}

func (g *handoffGateway) canAccept(isRead bool) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if isRead {
		return len(g.readHosts) > 0 || g.status.Pending < g.limit
	}
	return len(g.hosts) > 0 || g.status.Pending < g.limit
}

func (g *handoffGateway) isCutoverInProgress() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.status.Phase == "draining" || g.status.Phase == "drained" || g.status.Phase == "green"
}

// Admission and drain share one lock. Only requests not yet admitted may
// wait. A request admitted to Blue never crosses the gate a second time.
func (g *handoffGateway) admitWrite(ctx context.Context) (string, bool) {
	ctx, cancel := context.WithTimeout(ctx, g.wait)
	defer cancel()
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.hosts) == 0 {
		if g.status.Pending >= g.limit {
			return "", false
		}
		g.status.Pending++
		g.status.Queued++
		defer func() { g.status.Pending-- }()
		for len(g.hosts) == 0 && ctx.Err() == nil {
			open := g.open
			g.mu.Unlock()
			select {
			case <-ctx.Done():
			case <-open:
			}
			g.mu.Lock()
		}
	}
	if ctx.Err() != nil {
		return "", false
	}
	host := g.hosts[g.status.Forwarded%uint64(len(g.hosts))]
	g.inFlight++
	g.status.Forwarded++
	return host, true
}

// admitRead routes /query immediately to readHosts (including Blue during
// write drain) without blocking on write-drain or incrementing inFlight.
// If no readHosts exist yet (pre-start or error), it waits on open.
func (g *handoffGateway) admitRead(ctx context.Context) (host, phase string, ok bool) {
	ctx, cancel := context.WithTimeout(ctx, g.wait)
	defer cancel()
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.readHosts) == 0 {
		if g.status.Pending >= g.limit {
			return "", "", false
		}
		g.status.Pending++
		g.status.Queued++
		defer func() { g.status.Pending-- }()
		for len(g.readHosts) == 0 && ctx.Err() == nil {
			open := g.open
			g.mu.Unlock()
			select {
			case <-ctx.Done():
			case <-open:
			}
			g.mu.Lock()
		}
	}
	if ctx.Err() != nil || len(g.readHosts) == 0 {
		return "", "", false
	}
	host = g.readHosts[g.status.Forwarded%uint64(len(g.readHosts))]
	phase = g.status.Phase
	g.status.Forwarded++
	return host, phase, true
}

// waitGreenRead waits for the cutover to reach phase=="green" so a linearizable
// /query that hit a newly sealed Blue archive can be transparently served by Green.
func (g *handoffGateway) waitGreenRead(ctx context.Context) (string, bool) {
	ctx, cancel := context.WithTimeout(ctx, g.wait)
	defer cancel()
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.status.Phase != "green" || len(g.readHosts) == 0 {
		if g.status.Pending >= g.limit {
			return "", false
		}
		g.status.Pending++
		g.status.Queued++
		defer func() { g.status.Pending-- }()
		for (g.status.Phase != "green" || len(g.readHosts) == 0) && ctx.Err() == nil {
			greenOpen := g.greenOpen
			g.mu.Unlock()
			select {
			case <-ctx.Done():
			case <-greenOpen:
			}
			g.mu.Lock()
		}
	}
	if ctx.Err() != nil || g.status.Phase != "green" || len(g.readHosts) == 0 {
		return "", false
	}
	host := g.readHosts[g.status.Forwarded%uint64(len(g.readHosts))]
	g.status.Forwarded++
	return host, true
}

func (g *handoffGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/readyz":
		g.mu.Lock()
		started := g.started
		g.mu.Unlock()
		if !started {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	case r.Method == http.MethodGet && r.URL.Path == "/handoff/status":
		g.mu.Lock()
		status := g.status
		g.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(status)
		return
	case r.Method == http.MethodPost && (r.URL.Path == "/query" || r.URL.Path == "/execute"):
	default:
		http.NotFound(w, r)
		return
	}
	if len(r.Header.Values("Authorization")) != 1 || r.Header.Get("Authorization") == "" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if !g.canAccept(r.URL.Path == "/query") {
		http.Error(w, "not forwarded", http.StatusServiceUnavailable)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, network.MaxRequestBodyBytes))
	if err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	if r.URL.Path == "/query" {
		g.serveQuery(w, r, body)
		return
	}
	host, ok := g.admitWrite(r.Context())
	if !ok {
		http.Error(w, "not forwarded", http.StatusServiceUnavailable)
		return
	}
	unresolved := false
	defer func() {
		g.mu.Lock()
		g.uncertain = g.uncertain || unresolved
		g.status.Uncertain = g.uncertain
		g.inFlight--
		g.mu.Unlock()
	}()
	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+host+r.URL.Path, bytes.NewReader(body))
	if err != nil {
		http.Error(w, "not forwarded", http.StatusServiceUnavailable)
		return
	}
	req.Header.Set("Authorization", r.Header.Get("Authorization"))
	req.Header.Set("Content-Type", "application/json")
	// No proxy, redirect, keep-alive replay, or retry on an ambiguous result.
	// An inconclusive Blue write prevents a drain acknowledgement. Closing
	// the transport alone is not proof that the server stopped processing.
	unresolved = true
	resp, err := g.transport.RoundTrip(req)
	if err != nil {
		http.Error(w, "upstream outcome unknown", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	// Once upstream returns a definitive (<500) HTTP status, the write outcome
	// on Blue is known regardless of whether the downstream client disconnects
	// while reading the response body.
	if resp.StatusCode < 500 {
		unresolved = false
	}
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	if _, err := io.Copy(w, resp.Body); err != nil {
		panic(http.ErrAbortHandler)
	}
}

func (g *handoffGateway) serveQuery(w http.ResponseWriter, r *http.Request, body []byte) {
	host, phase, ok := g.admitRead(r.Context())
	if !ok {
		http.Error(w, "not forwarded", http.StatusServiceUnavailable)
		return
	}
	forward := func(targetHost string) (*http.Response, context.CancelFunc, error) {
		ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+targetHost+"/query", bytes.NewReader(body))
		if err != nil {
			cancel()
			return nil, nil, err
		}
		req.Header.Set("Authorization", r.Header.Get("Authorization"))
		req.Header.Set("Content-Type", "application/json")
		resp, err := g.transport.RoundTrip(req)
		if err != nil {
			cancel()
			return nil, nil, err
		}
		return resp, cancel, nil
	}
	resp, cancel, err := forward(host)
	// Reads are strictly idempotent. If Blue just sealed its archive (503) or
	// exited during cutover (phase is draining/drained/green), transparently
	// wait for Green and serve the read there. Steady-state Blue errors return
	// immediately instead of blocking for a cutover that is not in progress.
	if phase != "green" && (err != nil || resp.StatusCode == http.StatusServiceUnavailable) && g.isCutoverInProgress() {
		if resp != nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		if cancel != nil {
			cancel()
		}
		greenHost, ok := g.waitGreenRead(r.Context())
		if !ok {
			http.Error(w, "not forwarded", http.StatusServiceUnavailable)
			return
		}
		resp, cancel, err = forward(greenHost)
	}
	if err != nil {
		http.Error(w, "upstream outcome unknown", http.StatusBadGateway)
		return
	}
	defer cancel()
	defer resp.Body.Close()
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	if _, err := io.Copy(w, resp.Body); err != nil {
		panic(http.ErrAbortHandler)
	}
}

func runHandoff(args []string) error {
	flags := flag.NewFlagSet("serve-handoff-gateway", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	listen := flags.String("listen", "127.0.0.1:8080", "")
	service := flags.String("service", "", "")
	uid := flags.String("service-uid", "", "")
	source := flags.String("source-uid", "", "")
	wait := flags.Duration("wait", 180*time.Second, "")
	limit := flags.Int("max-pending", 128, "")
	if flags.Parse(args) != nil || flags.NArg() != 0 || !validHandoffName(*service) || !validHandoffName(*uid) || !validHandoffName(*source) || *wait <= 0 || *wait > 10*time.Minute || *limit < 1 || *limit > 1024 {
		return fmt.Errorf("invalid serve-handoff-gateway arguments")
	}
	k, err := operator.NewInCluster(os.Getenv("POD_NAMESPACE"))
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	g := newHandoffGateway(*wait, *limit)
	c := handoffController{gateway: g, api: k, ns: k.Namespace, service: *service, serviceUID: *uid, source: *source}
	if err := c.sync(ctx); err != nil {
		return fmt.Errorf("initial handoff binding: %w", err)
	}
	s := http.Server{Addr: *listen, Handler: g, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: *wait + 90*time.Second, IdleTimeout: 60 * time.Second}
	done := make(chan error, 1)
	go func() { done <- s.ListenAndServe() }()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			end, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			return s.Shutdown(end)
		case err := <-done:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		case <-tick.C:
			if err := c.sync(ctx); err != nil {
				fmt.Fprintf(os.Stderr, "handoff gate waiting: %v\n", err)
			}
		}
	}
}
