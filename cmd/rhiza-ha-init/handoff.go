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
	"net/textproto"
	"net/url"
	"os"
	"os/signal"
	"path"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
)

const maxAllowedHandoffBodyBytes = 32 << 20 // 32 MiB upper bound for --max-body-bytes

// hopByHopHeaders are RFC 7230 Section 6.1 connection-scoped headers that must
// never be forwarded across a proxy boundary.
var hopByHopHeaders = map[string]bool{
	"Connection":          true,
	"Keep-Alive":          true,
	"Proxy-Authenticate":  true,
	"Proxy-Authorization": true,
	"Te":                  true,
	"Trailer":             true,
	"Transfer-Encoding":   true,
	"Upgrade":             true,
}

// A single, non-replicated gateway is the admission point for a planned
// handoff. The archive seal, not this in-memory queue, excludes old writers.
type handoffGateway struct {
	mu              sync.Mutex
	status          handoffStatus
	hosts           []string // active write hosts (nil while draining/drained)
	readHosts       []string // active read hosts (retains Blue during drain for 0ms reads)
	open            chan struct{}
	readOpen        chan struct{}
	readOpenClosed  bool
	greenOpen       chan struct{}
	greenOpenClosed bool
	inFlight        int // in-flight writes only; reads never block write drain
	bodyReaders     int // concurrent body readers when admission gate is closed
	started         bool
	uncertain       bool

	wait         time.Duration
	limit        int
	maxBodyBytes int64
	// With an empty allowlist, SSE is a write and blocks drain while open;
	// an interrupted write response can also leave drain uncertain.
	readPaths   map[string]bool // exact METHOD:path allowlist; all other requests are writes
	inlineAdmin bool            // serve /readyz and /handoff/status on the main listener when --admin-listen is unset
	transport   http.RoundTripper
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
		open:         make(chan struct{}),
		readOpen:     make(chan struct{}),
		greenOpen:    make(chan struct{}),
		wait:         wait,
		limit:        limit,
		maxBodyBytes: network.MaxRequestBodyBytes,
		readPaths:    map[string]bool{},
		inlineAdmin:  true,
		transport: &http.Transport{
			DisableKeepAlives:     true,
			DisableCompression:    true,
			ResponseHeaderTimeout: 60 * time.Second,
			DialContext:           (&net.Dialer{Timeout: 3 * time.Second}).DialContext,
		},
	}
}

// Only unambiguous ASCII paths are forwarded. Encoded characters, dot
// segments, duplicate/trailing slashes, semicolons and backslashes can be
// interpreted differently by upstream routers and therefore fail closed.
func canonicalHandoffPath(p string) bool {
	if p == "" || p[0] != '/' || path.Clean(p) != p {
		return false
	}
	for _, c := range p {
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || strings.ContainsRune("/-._~", c)) {
			return false
		}
	}
	return true
}

func parseHandoffReadPaths(raw string) (map[string]bool, error) {
	paths := map[string]bool{}
	if raw == "" {
		return paths, nil
	}
	for _, entry := range strings.Split(raw, ",") {
		method, p, ok := strings.Cut(entry, ":")
		if !ok || (method != http.MethodGet && method != http.MethodHead && method != http.MethodOptions && method != http.MethodPost) || !canonicalHandoffPath(p) || blockedHandoffPath(p) || paths[entry] {
			return nil, errors.New("invalid handoff read path")
		}
		paths[entry] = true
	}
	return paths, nil
}

func blockedHandoffPath(p string) bool {
	p = strings.ToLower(p)
	return p == "/recovery" || strings.HasPrefix(p, "/recovery/")
}

func (g *handoffGateway) isReadRequest(r *http.Request) bool {
	return g.readPaths[r.Method+":"+r.URL.Path]
}

func (g *handoffGateway) update(phase string, hosts []string) bool {
	return g.updateRoutes(phase, hosts, hosts)
}

// updateRoutes sets writeHosts and readHosts independently. During planned
// draining/drained, writeHosts is nil (queuing writes) while readHosts keeps
// serving reads directly on Blue with zero stall.
func (g *handoffGateway) updateRoutes(phase string, writeHosts, readHosts []string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(writeHosts) == 0 && len(g.hosts) > 0 {
		g.open = make(chan struct{})
	} else if len(writeHosts) > 0 && len(g.hosts) == 0 {
		g.started = true
		close(g.open)
	}
	readReady := len(readHosts) > 0
	if readReady && !g.readOpenClosed {
		g.readOpenClosed = true
		close(g.readOpen)
	} else if !readReady && g.readOpenClosed {
		g.readOpen = make(chan struct{})
		g.readOpenClosed = false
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

func (g *handoffGateway) reserveBodyRead(isRead bool) (release func(), ok bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	hasHosts := len(g.hosts) > 0
	if isRead {
		hasHosts = len(g.readHosts) > 0
	}
	if !hasHosts {
		if g.status.Pending+g.bodyReaders >= g.limit {
			return nil, false
		}
		g.bodyReaders++
		return func() {
			g.mu.Lock()
			g.bodyReaders--
			g.mu.Unlock()
		}, true
	}
	return func() {}, true
}

func (g *handoffGateway) isDraining() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.status.Phase == "draining" || g.status.Phase == "drained"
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

// admitRead routes safe/read requests immediately to readHosts (including Blue
// during write drain) without blocking on write-drain or incrementing inFlight.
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
			readOpen := g.readOpen
			g.mu.Unlock()
			select {
			case <-ctx.Done():
			case <-readOpen:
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

// waitGreenRead waits for the cutover to reach phase=="green" so a read that
// hit a newly sealed Blue archive can be transparently served by Green.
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

func (g *handoffGateway) adminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/readyz", g.serveReadyz)
	mux.HandleFunc("/handoff/status", g.serveStatus)
	return mux
}

func (g *handoffGateway) serveReadyz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	g.mu.Lock()
	started := g.started
	g.mu.Unlock()
	if !started {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (g *handoffGateway) serveStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	g.mu.Lock()
	status := g.status
	g.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(status)
}

func (g *handoffGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Do not let a backend reinterpret the method or path after classification.
	for name := range r.Header {
		switch strings.ToLower(name) {
		case "x-http-method-override", "x-method-override", "x-http-method", "x-original-url", "x-rewrite-url":
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
	}
	if r.URL.Opaque != "" || r.URL.RawPath != "" || !canonicalHandoffPath(r.URL.Path) || blockedHandoffPath(r.URL.Path) {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	// Reset any write deadline left on a reused HTTP/1.1 keep-alive connection
	// by a previous non-SSE response before dispatching this request.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
	if g.inlineAdmin && r.Method == http.MethodGet {
		switch r.URL.Path {
		case "/readyz":
			g.serveReadyz(w, r)
			return
		case "/handoff/status":
			g.serveStatus(w, r)
			return
		}
	}
	isRead := g.isReadRequest(r)
	releaseBody, ok := g.reserveBodyRead(isRead)
	if !ok {
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, "not forwarded", http.StatusServiceUnavailable)
		return
	}
	var body []byte
	if r.Body != nil && r.Method != http.MethodHead && r.ContentLength != 0 {
		limit := g.maxBodyBytes
		if limit <= 0 {
			limit = network.MaxRequestBodyBytes
		}
		var err error
		body, err = io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
		if err != nil {
			releaseBody()
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
	}
	releaseBody()
	if isRead {
		g.serveRead(w, r, body)
		return
	}
	g.serveWrite(w, r, body)
}

func buildUpstreamURL(targetHost string, src *url.URL) string {
	u := &url.URL{
		Scheme:   "http",
		Host:     targetHost,
		Path:     src.Path,
		RawPath:  src.RawPath,
		RawQuery: src.RawQuery,
	}
	return u.String()
}

func copyHeaders(dst, src http.Header) {
	connTokens := map[string]bool{}
	for _, v := range src.Values("Connection") {
		for _, tok := range strings.Split(v, ",") {
			if name := textproto.CanonicalMIMEHeaderKey(strings.TrimSpace(tok)); name != "" {
				connTokens[name] = true
			}
		}
	}
	for k, vals := range src {
		ck := textproto.CanonicalMIMEHeaderKey(k)
		if hopByHopHeaders[ck] || connTokens[ck] {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func isEventStream(resp *http.Response) bool {
	return strings.HasPrefix(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream")
}

func copyResponseBody(w http.ResponseWriter, resp *http.Response) error {
	if isEventStream(resp) {
		rc := http.NewResponseController(w)
		_ = rc.Flush()
		buf := make([]byte, 32<<10)
		for {
			n, readErr := resp.Body.Read(buf)
			if n > 0 {
				if _, writeErr := w.Write(buf[:n]); writeErr != nil {
					return writeErr
				}
				_ = rc.Flush()
			}
			if readErr != nil {
				if errors.Is(readErr, io.EOF) {
					return nil
				}
				return readErr
			}
		}
	}
	_, err := io.Copy(w, resp.Body)
	return err
}

func (g *handoffGateway) serveWrite(w http.ResponseWriter, r *http.Request, body []byte) {
	host, ok := g.admitWrite(r.Context())
	if !ok {
		w.Header().Set("Cache-Control", "no-store")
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
	// Once admitted to upstream, detach from downstream client cancellation so
	// a routine client disconnect cannot abort an in-flight write and poison
	// g.uncertain; the 60s timeout still bounds the upstream round trip.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 60*time.Second)
	defer cancel()
	var bodyReader io.Reader
	if len(body) > 0 {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, buildUpstreamURL(host, r.URL), bodyReader)
	if err != nil {
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, "not forwarded", http.StatusServiceUnavailable)
		return
	}
	copyHeaders(req.Header, r.Header)
	if r.Host != "" {
		req.Host = r.Host
	}
	// No proxy, redirect, keep-alive replay, or retry on an ambiguous result.
	// An inconclusive transport error prevents a drain acknowledgement because
	// closing the transport alone is not proof that Blue stopped processing.
	unresolved = true
	resp, err := g.transport.RoundTrip(req)
	if err != nil {
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, "upstream outcome unknown", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	// A response header is not evidence that the handler has finished. An
	// interrupted response body leaves the write uncertain even if downstream
	// disconnected. This also assumes that the upstream completes all write
	// side effects before completing its response; post-response side effects
	// cannot be fenced by this protocol.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(60 * time.Second))
	copyHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	if err := copyResponseBody(w, resp); err != nil {
		panic(http.ErrAbortHandler)
	}
	// A complete response is definitive, except a 5xx during drain remains
	// ambiguous. inFlight still prevents an ACK until the deferred update.
	if resp.StatusCode < 500 || !g.isDraining() {
		unresolved = false
	}
}

func (g *handoffGateway) serveRead(w http.ResponseWriter, r *http.Request, body []byte) {
	host, phase, ok := g.admitRead(r.Context())
	if !ok {
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, "not forwarded", http.StatusServiceUnavailable)
		return
	}
	forward := func(targetHost string) (*http.Response, context.CancelFunc, error) {
		var bodyReader io.Reader
		if len(body) > 0 {
			bodyReader = bytes.NewReader(body)
		}
		// Start with a cancellable child of r.Context(). SSE streams stay
		// unbounded until client disconnect, while non-SSE responses get a
		// 60s upstream body-read timer once headers arrive.
		reqCtx, cancel := context.WithCancel(r.Context())
		req, err := http.NewRequestWithContext(reqCtx, r.Method, buildUpstreamURL(targetHost, r.URL), bodyReader)
		if err != nil {
			cancel()
			return nil, nil, err
		}
		copyHeaders(req.Header, r.Header)
		if r.Host != "" {
			req.Host = r.Host
		}
		resp, err := g.transport.RoundTrip(req)
		if err != nil {
			cancel()
			return nil, nil, err
		}
		return resp, cancel, nil
	}
	resp, cancel, err := forward(host)
	// Safe reads are strictly idempotent. If Blue just sealed its archive (503)
	// or exited during cutover (phase is draining/drained/green), transparently
	// wait for Green and serve the read there. Steady-state Blue errors return
	// immediately instead of blocking for a cutover that is not in progress.
	if phase != "green" && (err != nil || resp.StatusCode == http.StatusServiceUnavailable) && g.isCutoverInProgress() {
		// Cancel and close immediately without an unbounded body drain
		// (DisableKeepAlives is true, so a stalled 503 body must never block retry).
		if cancel != nil {
			cancel()
		}
		if resp != nil {
			_ = resp.Body.Close()
		}
		greenHost, ok := g.waitGreenRead(r.Context())
		if !ok {
			w.Header().Set("Cache-Control", "no-store")
			http.Error(w, "not forwarded", http.StatusServiceUnavailable)
			return
		}
		resp, cancel, err = forward(greenHost)
	}
	if err != nil {
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, "upstream outcome unknown", http.StatusBadGateway)
		return
	}
	defer cancel()
	defer resp.Body.Close()
	if !isEventStream(resp) {
		bodyTimer := time.AfterFunc(60*time.Second, cancel)
		defer bodyTimer.Stop()
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(60 * time.Second))
	}
	copyHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	if err := copyResponseBody(w, resp); err != nil {
		panic(http.ErrAbortHandler)
	}
}

func runHandoff(args []string) error {
	flags := flag.NewFlagSet("serve-handoff-gateway", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	listen := flags.String("listen", "127.0.0.1:8080", "")
	adminListen := flags.String("admin-listen", "", "")
	service := flags.String("service", "", "")
	uid := flags.String("service-uid", "", "")
	source := flags.String("source-uid", "", "")
	wait := flags.Duration("wait", 180*time.Second, "")
	limit := flags.Int("max-pending", 128, "")
	maxBody := flags.Int64("max-body-bytes", network.MaxRequestBodyBytes, "")
	readPaths := flags.String("read-paths", "", "comma-separated METHOD:/path entries for replay-safe reads; all other requests are writes")
	if flags.Parse(args) != nil || flags.NArg() != 0 || !validHandoffName(*service) || !validHandoffName(*uid) || !validHandoffName(*source) || *wait <= 0 || *wait > 10*time.Minute || *limit < 1 || *limit > 1024 || *maxBody < 1 || *maxBody > maxAllowedHandoffBodyBytes {
		return fmt.Errorf("invalid serve-handoff-gateway arguments")
	}
	reads, err := parseHandoffReadPaths(*readPaths)
	if err != nil {
		return err
	}
	k, err := operator.NewInCluster(os.Getenv("POD_NAMESPACE"))
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	g := newHandoffGateway(*wait, *limit)
	g.maxBodyBytes = *maxBody
	g.readPaths = reads
	if *adminListen != "" {
		g.inlineAdmin = false
	}
	c := handoffController{gateway: g, api: k, ns: k.Namespace, service: *service, serviceUID: *uid, source: *source}
	if err := c.sync(ctx); err != nil {
		return fmt.Errorf("initial handoff binding: %w", err)
	}
	s := http.Server{
		Addr:              *listen,
		Handler:           g,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      0, // allow streaming/SSE reads; non-streaming writes are bounded by per-request ctx
		IdleTimeout:       60 * time.Second,
	}
	done := make(chan error, 2)
	go func() { done <- s.ListenAndServe() }()
	var adminSrv *http.Server
	if *adminListen != "" {
		adminSrv = &http.Server{
			Addr:              *adminListen,
			Handler:           g.adminHandler(),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       15 * time.Second,
			WriteTimeout:      15 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
		go func() { done <- adminSrv.ListenAndServe() }()
	}
	shutdownBoth := func() error {
		end, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		var wg sync.WaitGroup
		var mainErr, adminErr error
		wg.Add(1)
		go func() {
			defer wg.Done()
			mainErr = s.Shutdown(end)
		}()
		if adminSrv != nil {
			wg.Add(1)
			go func() {
				defer wg.Done()
				adminErr = adminSrv.Shutdown(end)
			}()
		}
		wg.Wait()
		return errors.Join(mainErr, adminErr)
	}
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return shutdownBoth()
		case err := <-done:
			shutErr := shutdownBoth()
			if errors.Is(err, http.ErrServerClosed) {
				return shutErr
			}
			return errors.Join(err, shutErr)
		case <-tick.C:
			if err := c.sync(ctx); err != nil {
				fmt.Fprintf(os.Stderr, "handoff gate waiting: %v\n", err)
			}
		}
	}
}
