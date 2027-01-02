package managedruntime

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

const (
	defaultLiveHandoffWait         = 90 * time.Second
	defaultLiveHandoffMaxPending   = 256
	maxLiveHandoffBodyBytes        = 32 << 20 // 32 MiB
	maxLiveHandoffControlBodyBytes = 64 << 10 // 64 KiB
)

// LiveHandoffOptions configures embedded zero-downtime LiveBlueGreen drain and
// handoff forwarding on an application's own HTTP listener.
type LiveHandoffOptions struct {
	// Wait bounds how long queued requests wait for Green targets after drain.
	// Defaults to 90s.
	Wait time.Duration
	// MaxPending bounds concurrent queued requests during drain/cutover.
	// Defaults to 256.
	MaxPending int
	// MaxBodyBytes bounds buffered request bodies during drain/cutover.
	// Defaults to network.MaxRequestBodyBytes (1 MiB), capped at 32 MiB.
	MaxBodyBytes int64
	// ReadPostPaths lists POST paths that are strictly read-only (e.g. "/query").
	// GET, HEAD, and OPTIONS are always treated as read-only.
	ReadPostPaths []string
	// ReadinessPaths lists local probe paths (default: "/readyz", "/healthz",
	// "/livez") that stay local in livePhaseGreen and return 204 during active
	// drain so kubelet does not evict Blue endpoints mid-cutover.
	ReadinessPaths []string
}

type liveHandoffPhase string

const (
	livePhaseLocal    liveHandoffPhase = "local"
	livePhaseDraining liveHandoffPhase = "draining"
	livePhaseDrained  liveHandoffPhase = "drained"
	livePhaseGreen    liveHandoffPhase = "green"
)

var liveHopByHopHeaders = map[string]bool{
	"Connection":          true,
	"Keep-Alive":          true,
	"Proxy-Authenticate":  true,
	"Proxy-Authorization": true,
	"Te":                  true,
	"Trailer":             true,
	"Transfer-Encoding":   true,
	"Upgrade":             true,
}

// WithLiveHandoff reserves /recovery/probe, /recovery/drain, and
// /recovery/handoff on the application's HTTP listener so planned LiveBlueGreen
// cutovers can drain writes and forward queued/late traffic directly from Blue
// pods to verified Green pods without an external gateway Pod or SPOF.
// In direct/local mode (non-managed App), next is returned unchanged.
func WithLiveHandoff(next http.Handler, app App, opts ...LiveHandoffOptions) http.Handler {
	prober, ok := app.(interface {
		GuardProbe(context.Context, string, string) (network.RecoveryProbe, error)
	})
	if !ok {
		return next
	}
	admin, ok := app.(interface {
		AuthorizeGuardAdmin(string) error
	})
	if !ok {
		return GuardProbeHandler(next, prober.GuardProbe)
	}
	var opt LiveHandoffOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	return LiveHandoffHandler(next, prober.GuardProbe, admin.AuthorizeGuardAdmin, opt)
}

// LiveHandoffHandler wraps next with /recovery/probe plus embedded
// LiveBlueGreen drain (/recovery/drain) and Green forwarding (/recovery/handoff).
func LiveHandoffHandler(
	next http.Handler,
	probe func(context.Context, string, string) (network.RecoveryProbe, error),
	authorizeAdmin func(string) error,
	opt LiveHandoffOptions,
) http.Handler {
	if opt.Wait <= 0 {
		opt.Wait = defaultLiveHandoffWait
	}
	if opt.MaxPending <= 0 {
		opt.MaxPending = defaultLiveHandoffMaxPending
	}
	if opt.MaxBodyBytes <= 0 {
		opt.MaxBodyBytes = network.MaxRequestBodyBytes
	}
	if opt.MaxBodyBytes > maxLiveHandoffBodyBytes {
		opt.MaxBodyBytes = maxLiveHandoffBodyBytes
	}
	readPosts := make(map[string]bool, len(opt.ReadPostPaths))
	for _, raw := range opt.ReadPostPaths {
		p := strings.TrimSpace(raw)
		if p == "" {
			continue
		}
		if !strings.HasPrefix(p, "/") {
			p = "/" + p
		}
		readPosts[p] = true
	}
	readinessPaths := map[string]bool{"/readyz": true, "/healthz": true, "/livez": true}
	if len(opt.ReadinessPaths) > 0 {
		readinessPaths = make(map[string]bool, len(opt.ReadinessPaths))
		for _, raw := range opt.ReadinessPaths {
			p := strings.TrimSpace(raw)
			if p == "" {
				continue
			}
			if !strings.HasPrefix(p, "/") {
				p = "/" + p
			}
			readinessPaths[p] = true
		}
	}
	h := &liveHandoffMiddleware{
		next:           GuardProbeHandler(next, probe),
		authorizeAdmin: authorizeAdmin,
		phase:          livePhaseLocal,
		greenOpen:      make(chan struct{}),
		wait:           opt.Wait,
		limit:          opt.MaxPending,
		maxBodyBytes:   opt.MaxBodyBytes,
		readPostPaths:  readPosts,
		readinessPaths: readinessPaths,
		transport: &http.Transport{
			DisableKeepAlives:     true,
			DisableCompression:    true,
			ResponseHeaderTimeout: 60 * time.Second,
			DialContext:           (&net.Dialer{Timeout: 3 * time.Second}).DialContext,
		},
	}
	return h
}

type liveHandoffMiddleware struct {
	next           http.Handler
	authorizeAdmin func(string) error

	mu            sync.Mutex
	phase         liveHandoffPhase
	operation     string
	targetUID     string
	drainDeadline time.Time
	inFlightWrite int
	pending       int
	bodyReaders   int
	forwarded     uint64
	drainedCh     chan struct{}
	drainAbortCh  chan struct{}
	greenTargets  []string
	greenOpen     chan struct{}
	greenClosed   bool

	wait           time.Duration
	limit          int
	maxBodyBytes   int64
	readPostPaths  map[string]bool
	readinessPaths map[string]bool
	transport      http.RoundTripper
}

type liveDrainRequest struct {
	Operation string `json:"operation"`
	TargetUID string `json:"targetUID"`
}

type liveDrainResponse struct {
	Drained   bool   `json:"drained"`
	Operation string `json:"operation"`
	Phase     string `json:"phase"`
}

type liveHandoffRequest struct {
	Operation string   `json:"operation"`
	TargetUID string   `json:"targetUID"`
	Targets   []string `json:"targets"`
}

type liveHandoffResponse struct {
	HandedOff bool   `json:"handedOff"`
	Operation string `json:"operation"`
	Phase     string `json:"phase"`
	Targets   int    `json:"targets"`
}

func validLiveDigest(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func validLiveTarget(addr string) bool {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return false
	}
	if net.ParseIP(host) == nil {
		return false
	}
	port, err := strconv.Atoi(portStr)
	return err == nil && port >= 1 && port <= 65535
}

func (h *liveHandoffMiddleware) isReadRequest(r *http.Request) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	case http.MethodPost:
		return h.readPostPaths[r.URL.Path]
	default:
		return false
	}
}

func (h *liveHandoffMiddleware) resetDrainLocked() {
	h.phase = livePhaseLocal
	h.operation = ""
	h.targetUID = ""
	h.drainDeadline = time.Time{}
	if h.drainedCh != nil {
		close(h.drainedCh)
		h.drainedCh = nil
	}
	if h.drainAbortCh != nil {
		close(h.drainAbortCh)
		h.drainAbortCh = nil
	}
}

func (h *liveHandoffMiddleware) expireDrainLocked(now time.Time) {
	if (h.phase == livePhaseDraining || h.phase == livePhaseDrained) && !h.drainDeadline.IsZero() && now.After(h.drainDeadline) {
		h.resetDrainLocked()
	}
}

func (h *liveHandoffMiddleware) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/recovery/probe":
		h.next.ServeHTTP(w, r)
		return
	case "/recovery/drain":
		h.serveDrain(w, r)
		return
	case "/recovery/drain-abort":
		h.serveDrainAbort(w, r)
		return
	case "/recovery/handoff":
		h.serveHandoff(w, r)
		return
	}

	isRead := h.isReadRequest(r)
	isReadiness := isRead && h.readinessPaths[r.URL.Path]

	h.mu.Lock()
	h.expireDrainLocked(time.Now())
	phase := h.phase
	if phase == livePhaseLocal {
		if !isRead {
			h.inFlightWrite++
		}
		h.mu.Unlock()
		if !isRead {
			defer h.finishLocalWrite()
		}
		h.next.ServeHTTP(w, r)
		return
	}
	if isReadiness {
		h.mu.Unlock()
		if phase == livePhaseDraining || phase == livePhaseDrained {
			// Keep Blue endpoints Ready in Kubernetes while actively draining
			// and queuing writes for the Service so kubelet does not evict Blue
			// mid-cutover before Green takes over.
			w.Header().Set("Cache-Control", "no-store")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		// In livePhaseGreen, report Blue's own local readiness rather than
		// proxying Green's readiness back as Blue's.
		h.next.ServeHTTP(w, r)
		return
	}
	if phase == livePhaseGreen {
		target := h.nextGreenTargetLocked()
		h.mu.Unlock()
		h.proxyToGreen(w, r, target, nil, false)
		return
	}
	h.mu.Unlock()

	// phase is livePhaseDraining or livePhaseDrained.
	if isRead {
		h.serveDrainingRead(w, r)
		return
	}
	h.serveDrainingWrite(w, r)
}

func (h *liveHandoffMiddleware) finishLocalWrite() {
	h.mu.Lock()
	h.inFlightWrite--
	if h.inFlightWrite == 0 && h.phase == livePhaseDraining {
		h.phase = livePhaseDrained
		if h.drainedCh != nil {
			close(h.drainedCh)
			h.drainedCh = nil
		}
	}
	h.mu.Unlock()
}

func (h *liveHandoffMiddleware) nextGreenTargetLocked() string {
	target := h.greenTargets[h.forwarded%uint64(len(h.greenTargets))]
	h.forwarded++
	return target
}

func (h *liveHandoffMiddleware) authorizeControl(w http.ResponseWriter, r *http.Request, expectedPath string) bool {
	auth := r.Header.Values("Authorization")
	if r.Method != http.MethodPost || r.URL.EscapedPath() != expectedPath ||
		len(auth) != 1 || auth[0] == "" || h.authorizeAdmin == nil ||
		errors.Is(h.authorizeAdmin(auth[0]), managedsql.ErrGuardProbeForbidden) ||
		h.authorizeAdmin(auth[0]) != nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return false
	}
	return true
}

func (h *liveHandoffMiddleware) serveDrain(w http.ResponseWriter, r *http.Request) {
	if !h.authorizeControl(w, r, "/recovery/drain") {
		return
	}
	var req liveDrainRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxLiveHandoffControlBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil || !validLiveDigest(req.Operation) || strings.TrimSpace(req.TargetUID) == "" {
		http.Error(w, "invalid drain request", http.StatusBadRequest)
		return
	}
	h.mu.Lock()
	h.expireDrainLocked(time.Now())
	if h.operation != "" && (h.operation != req.Operation || h.targetUID != req.TargetUID) {
		h.mu.Unlock()
		http.Error(w, "handoff already active for another operation", http.StatusConflict)
		return
	}
	h.operation = req.Operation
	h.targetUID = req.TargetUID
	h.drainDeadline = time.Now().Add(h.wait)
	if h.drainAbortCh == nil {
		h.drainAbortCh = make(chan struct{})
	}
	var waitCh chan struct{}
	switch h.phase {
	case livePhaseLocal:
		if h.inFlightWrite == 0 {
			h.phase = livePhaseDrained
		} else {
			h.phase = livePhaseDraining
			h.drainedCh = make(chan struct{})
			waitCh = h.drainedCh
		}
	case livePhaseDraining:
		if h.inFlightWrite == 0 {
			h.phase = livePhaseDrained
			if h.drainedCh != nil {
				close(h.drainedCh)
				h.drainedCh = nil
			}
		} else {
			waitCh = h.drainedCh
		}
	}
	phase := h.phase
	h.mu.Unlock()

	if waitCh != nil {
		select {
		case <-r.Context().Done():
			http.Error(w, "drain timed out", http.StatusServiceUnavailable)
			return
		case <-waitCh:
			h.mu.Lock()
			if h.operation != req.Operation || h.targetUID != req.TargetUID || (h.phase != livePhaseDrained && h.phase != livePhaseGreen) {
				h.mu.Unlock()
				http.Error(w, "drain aborted or expired", http.StatusServiceUnavailable)
				return
			}
			phase = h.phase
			h.mu.Unlock()
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(liveDrainResponse{
		Drained:   true,
		Operation: req.Operation,
		Phase:     string(phase),
	})
}

func (h *liveHandoffMiddleware) serveDrainAbort(w http.ResponseWriter, r *http.Request) {
	if !h.authorizeControl(w, r, "/recovery/drain-abort") {
		return
	}
	var req liveDrainRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxLiveHandoffControlBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil || !validLiveDigest(req.Operation) || strings.TrimSpace(req.TargetUID) == "" {
		http.Error(w, "invalid drain-abort request", http.StatusBadRequest)
		return
	}
	h.mu.Lock()
	if (h.phase == livePhaseDraining || h.phase == livePhaseDrained) && h.operation == req.Operation && h.targetUID == req.TargetUID {
		h.resetDrainLocked()
	}
	h.mu.Unlock()
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}

func (h *liveHandoffMiddleware) serveHandoff(w http.ResponseWriter, r *http.Request) {
	if !h.authorizeControl(w, r, "/recovery/handoff") {
		return
	}
	var req liveHandoffRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxLiveHandoffControlBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil || !validLiveDigest(req.Operation) || strings.TrimSpace(req.TargetUID) == "" || len(req.Targets) == 0 {
		http.Error(w, "invalid handoff request", http.StatusBadRequest)
		return
	}
	targets := make([]string, 0, len(req.Targets))
	for _, t := range req.Targets {
		if !validLiveTarget(t) {
			http.Error(w, "invalid handoff target", http.StatusBadRequest)
			return
		}
		targets = append(targets, t)
	}
	h.mu.Lock()
	h.expireDrainLocked(time.Now())
	if h.operation != "" && (h.operation != req.Operation || h.targetUID != req.TargetUID) {
		h.mu.Unlock()
		http.Error(w, "handoff already active for another operation", http.StatusConflict)
		return
	}
	h.operation = req.Operation
	h.targetUID = req.TargetUID
	h.drainDeadline = time.Time{}
	h.greenTargets = targets
	h.phase = livePhaseGreen
	if h.drainedCh != nil {
		close(h.drainedCh)
		h.drainedCh = nil
	}
	if !h.greenClosed {
		h.greenClosed = true
		close(h.greenOpen)
	}
	h.mu.Unlock()

	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(liveHandoffResponse{
		HandedOff: true,
		Operation: req.Operation,
		Phase:     string(livePhaseGreen),
		Targets:   len(targets),
	})
}

func (h *liveHandoffMiddleware) reserveBodyRead() (func(), bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.pending+h.bodyReaders >= h.limit {
		return nil, false
	}
	h.bodyReaders++
	return func() {
		h.mu.Lock()
		h.bodyReaders--
		h.mu.Unlock()
	}, true
}

func (h *liveHandoffMiddleware) readBoundedBody(w http.ResponseWriter, r *http.Request) ([]byte, int, bool) {
	if r.Body == nil || r.Method == http.MethodHead || r.ContentLength == 0 {
		return nil, 0, true
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.maxBodyBytes))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return nil, http.StatusRequestEntityTooLarge, false
		}
		return nil, http.StatusBadRequest, false
	}
	return body, 0, true
}

func (h *liveHandoffMiddleware) waitForGreen(ctx context.Context) (string, bool) {
	ctx, cancel := context.WithTimeout(ctx, h.wait)
	defer cancel()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.phase != livePhaseGreen || len(h.greenTargets) == 0 {
		if h.pending >= h.limit {
			return "", false
		}
		h.pending++
		defer func() { h.pending-- }()
		for (h.phase != livePhaseGreen || len(h.greenTargets) == 0) && ctx.Err() == nil {
			h.expireDrainLocked(time.Now())
			if h.phase == livePhaseLocal {
				return "", false
			}
			ch := h.greenOpen
			abortCh := h.drainAbortCh
			h.mu.Unlock()
			select {
			case <-ctx.Done():
			case <-ch:
			case <-abortCh:
			}
			h.mu.Lock()
		}
	}
	if ctx.Err() != nil || h.phase != livePhaseGreen || len(h.greenTargets) == 0 {
		return "", false
	}
	return h.nextGreenTargetLocked(), true
}

func (h *liveHandoffMiddleware) serveDrainingWrite(w http.ResponseWriter, r *http.Request) {
	release, ok := h.reserveBodyRead()
	if !ok {
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, "handoff queue full", http.StatusServiceUnavailable)
		return
	}
	body, errStatus, ok := h.readBoundedBody(w, r)
	release()
	if !ok {
		http.Error(w, http.StatusText(errStatus), errStatus)
		return
	}
	target, ok := h.waitForGreen(r.Context())
	if !ok {
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, "handoff target unavailable", http.StatusServiceUnavailable)
		return
	}
	h.proxyToGreen(w, r, target, body, true)
}

// intercept503Writer passes non-503 responses directly through to w (including
// streaming/SSE flushes), but suppresses a 503 response body during cutover so
// the read can transparently wait for Green and retry.
type intercept503Writer struct {
	w          http.ResponseWriter
	hdr        http.Header
	wrote      bool
	suppressed bool
}

func (iw *intercept503Writer) Header() http.Header {
	if iw.wrote && !iw.suppressed {
		return iw.w.Header()
	}
	if iw.hdr == nil {
		iw.hdr = make(http.Header)
	}
	return iw.hdr
}

func (iw *intercept503Writer) WriteHeader(code int) {
	if iw.wrote {
		return
	}
	// Forward 1xx informational headers (except 101 Switching Protocols) without
	// committing the final status so a subsequent 503 can still be intercepted.
	if code >= 100 && code <= 199 && code != http.StatusSwitchingProtocols {
		for k, vals := range iw.hdr {
			for _, v := range vals {
				iw.w.Header().Add(k, v)
			}
		}
		iw.w.WriteHeader(code)
		clear(iw.w.Header())
		return
	}
	iw.wrote = true
	if code == http.StatusServiceUnavailable {
		iw.suppressed = true
		return
	}
	for k, vals := range iw.hdr {
		for _, v := range vals {
			iw.w.Header().Add(k, v)
		}
	}
	iw.w.WriteHeader(code)
}

func (iw *intercept503Writer) Write(p []byte) (int, error) {
	if !iw.wrote {
		iw.WriteHeader(http.StatusOK)
	}
	if iw.suppressed {
		return len(p), nil
	}
	return iw.w.Write(p)
}

func (iw *intercept503Writer) Flush() {
	if iw.suppressed {
		return
	}
	if !iw.wrote {
		iw.WriteHeader(http.StatusOK)
	}
	if f, ok := iw.w.(http.Flusher); ok {
		f.Flush()
	}
}

func (iw *intercept503Writer) Unwrap() http.ResponseWriter {
	if iw.suppressed {
		return nil
	}
	return iw.w
}

func (h *liveHandoffMiddleware) serveDrainingRead(w http.ResponseWriter, r *http.Request) {
	var body []byte
	if r.Body != nil && r.Method != http.MethodHead && r.ContentLength != 0 {
		release, ok := h.reserveBodyRead()
		if !ok {
			w.Header().Set("Cache-Control", "no-store")
			http.Error(w, "handoff queue full", http.StatusServiceUnavailable)
			return
		}
		var errStatus int
		body, errStatus, ok = h.readBoundedBody(w, r)
		release()
		if !ok {
			http.Error(w, http.StatusText(errStatus), errStatus)
			return
		}
		r = r.Clone(r.Context())
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.ContentLength = int64(len(body))
	}
	iw := &intercept503Writer{w: w}
	h.next.ServeHTTP(iw, r)
	if !iw.wrote && len(iw.hdr) > 0 {
		for k, vals := range iw.hdr {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
	}
	if !iw.suppressed {
		return
	}
	// Blue returned 503 (e.g. sealed archive on a linearizable read) during
	// cutover. Wait for Green targets and transparently serve the read there.
	target, ok := h.waitForGreen(r.Context())
	if !ok {
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, "handoff target unavailable", http.StatusServiceUnavailable)
		return
	}
	h.proxyToGreen(w, r, target, body, true)
}

func (h *liveHandoffMiddleware) proxyToGreen(w http.ResponseWriter, r *http.Request, target string, body []byte, bodyAlreadyRead bool) {
	var bodyReader io.Reader
	var contentLen int64
	if bodyAlreadyRead {
		if len(body) > 0 {
			bodyReader = bytes.NewReader(body)
			contentLen = int64(len(body))
		}
	} else if r.Body != nil && r.Method != http.MethodHead && r.ContentLength != 0 {
		if r.ContentLength > h.maxBodyBytes {
			http.Error(w, http.StatusText(http.StatusRequestEntityTooLarge), http.StatusRequestEntityTooLarge)
			return
		}
		bodyReader = http.MaxBytesReader(w, r.Body, h.maxBodyBytes)
		if r.ContentLength > 0 {
			contentLen = r.ContentLength
		}
	}
	reqCtx, cancel := context.WithCancel(r.Context())
	defer cancel()
	u := &url.URL{
		Scheme:   "http",
		Host:     target,
		Path:     r.URL.Path,
		RawPath:  r.URL.RawPath,
		RawQuery: r.URL.RawQuery,
	}
	req, err := http.NewRequestWithContext(reqCtx, r.Method, u.String(), bodyReader)
	if err != nil {
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, "handoff forward error", http.StatusBadGateway)
		return
	}
	if contentLen > 0 {
		req.ContentLength = contentLen
	}
	copyLiveHeaders(req.Header, r.Header)
	if r.Host != "" {
		req.Host = r.Host
	}
	resp, err := h.transport.RoundTrip(req)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			http.Error(w, http.StatusText(http.StatusRequestEntityTooLarge), http.StatusRequestEntityTooLarge)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, "handoff target error", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	sse := strings.HasPrefix(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream")
	if sse {
		_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
	} else {
		timer := time.AfterFunc(60*time.Second, cancel)
		defer timer.Stop()
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(60 * time.Second))
		defer func() { _ = http.NewResponseController(w).SetWriteDeadline(time.Time{}) }()
	}
	copyLiveHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	if sse {
		rc := http.NewResponseController(w)
		_ = rc.Flush()
		buf := make([]byte, 32<<10)
		for {
			n, readErr := resp.Body.Read(buf)
			if n > 0 {
				if _, writeErr := w.Write(buf[:n]); writeErr != nil {
					panic(http.ErrAbortHandler)
				}
				_ = rc.Flush()
			}
			if readErr != nil {
				if errors.Is(readErr, io.EOF) {
					return
				}
				panic(http.ErrAbortHandler)
			}
		}
	}
	if _, err := io.Copy(w, resp.Body); err != nil {
		panic(http.ErrAbortHandler)
	}
}

func copyLiveHeaders(dst, src http.Header) {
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
		if liveHopByHopHeaders[ck] || connTokens[ck] {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}
