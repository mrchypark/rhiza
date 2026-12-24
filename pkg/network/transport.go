package network

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network/peerfb"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/quic-go/quic-go"
)

const peerALPN = sqlpolicy.PeerALPN
const managedKVPeerALPN = "rhiza-peer-managed-sql-kv-v1"
const managedRequestPeerALPN = "rhiza-peer-managed-request-v1"
const managedAppendOnlyPeerALPNPrefix = "rhiza-peer-managed-append-only-v1"

func managedKVExecutionPolicy(policy sqlpolicy.MaterializationPolicy) bool {
	return policy == sqlpolicy.ManagedSQLKVMaterializationPolicy || policy == sqlpolicy.ManagedRequestMaterializationPolicy || policy == sqlpolicy.ManagedGraphRequestMaterializationPolicy
}

var (
	peerRPCTimeout           = 5 * time.Second
	checkpointPrepareTimeout = 5 * time.Minute
	peerIdleTimeout          = 30 * time.Second
)

// Keep-alive protects active streams during long peer computations. Superseded
// configuration transports are retired explicitly instead of accumulating.
func newPeerQUICConfig(maxIdleTimeout time.Duration) *quic.Config {
	return &quic.Config{
		HandshakeIdleTimeout:  5 * time.Second,
		MaxIdleTimeout:        maxIdleTimeout,
		KeepAlivePeriod:       10 * time.Second,
		MaxIncomingStreams:    256,
		MaxIncomingUniStreams: -1,
	}
}

var errPeerRejected = errors.New("peer rejected request")
var errTransportClosed = errors.New("peer transport is closed")

// ErrPeerRetryable reports an authenticated peer's temporary not-ready or
// overload response. Callers may try another peer or a verified fallback;
// authentication, identity, policy, and malformed-response errors do not
// carry this classification.
var ErrPeerRetryable = errors.New("peer reported a retryable condition")

var peerDiagnosticPoolSequence atomic.Uint64

type peerConfigurationLagError struct{}

func (peerConfigurationLagError) Error() string          { return "peer configuration lags certified request" }
func (peerConfigurationLagError) ConfigurationLag() bool { return true }

type peerConnection struct {
	mu     sync.Mutex
	gate   chan struct{}
	conn   *quic.Conn
	active map[*quic.Conn]int
}

type clusterResolver interface {
	CurrentCluster() quepaxa.Cluster
	ClusterForSlot(quepaxa.Slot) quepaxa.Cluster
	ConfigID() uint
	ConfigIDForSlot(quepaxa.Slot) uint
}

// Transport sends private peer RPCs over persistent raw QUIC connections.
type Transport struct {
	expectedPolicy sqlpolicy.MaterializationPolicy
	managedProfile *ManagedPeerProfile
	members        map[quepaxa.NodeID]quepaxa.Member
	memberCount    int // Before MemberSet collapses duplicate IDs.
	peerKeys       map[quepaxa.NodeID]ed25519.PublicKey
	clusterID      types.ClusterID
	configID       uint
	localID        quepaxa.NodeID
	// peerToken is the local process's private identity secret. It never
	// travels on the wire and is not part of any replicated configuration.
	peerToken string
	// adminToken authenticates the read-only sync path of a non-voting client
	// that has no peer identity of its own.
	adminToken string
	tls        *tls.Config
	quic       *quic.Config
	peers      map[quepaxa.NodeID]*peerConnection

	resolverMu                sync.RWMutex
	resolver                  clusterResolver
	bound                     atomic.Bool
	dynamicMu                 sync.Mutex
	dynamic                   map[uint]*Transport
	dynamicCount              atomic.Int32
	closed                    bool
	retired                   atomic.Bool
	connectionOwner           *Transport
	connectionsCreated        atomic.Uint64
	connectionsReused         atomic.Uint64
	connectionsClosed         atomic.Uint64
	connectionsLive           atomic.Int64
	connectionRequests        atomic.Int64
	connectionFailureLoggedAt atomic.Int64
	connectionPoolID          atomic.Uint64
}

const peerPoolFailureLogInterval = 30 * time.Second

func (t *Transport) shouldLogConnectionFailure(now time.Time) bool {
	nowNS := now.UnixNano()
	for {
		last := t.connectionFailureLoggedAt.Load()
		if last != 0 && nowNS-last < int64(peerPoolFailureLogInterval) {
			return false
		}
		if t.connectionFailureLoggedAt.CompareAndSwap(last, nowNS) {
			return true
		}
	}
}

// Counts describe one configuration pool. Lifecycle/failure logs are fixed-field
// and never include peer IDs, endpoints, credentials, or remote error text.
func (t *Transport) logConnectionCounts(event string) {
	t.logConnectionCountsWithDetail(event, "")
}

func (t *Transport) logConnectionCountsWithDetail(event, detail string) {
	id := t.connectionPoolID.Load()
	if id == 0 {
		t.connectionPoolID.CompareAndSwap(0, peerDiagnosticPoolSequence.Add(1))
		id = t.connectionPoolID.Load()
	}
	owner := t.connectionOwner
	if owner == nil {
		owner = t
	}
	current := owner.configID
	if core := owner.resolverSnapshot(); core != nil {
		current = core.ConfigID()
	}
	role := "historical"
	switch {
	case t.retired.Load():
		role = "retired"
	case t.configID == current:
		role = "current"
	case current > 0 && t.configID == current-1:
		role = "previous"
	}
	if detail != "" {
		log.Printf("PEER_POOL_CONNECTIONS event=%s pool=%d bound=%t config=%d current_config=%d role=%s live=%d active_requests=%d created=%d reused=%d closed=%d %s", event, id, owner.bound.Load(), t.configID, current, role, t.connectionsLive.Load(), t.connectionRequests.Load(), t.connectionsCreated.Load(), t.connectionsReused.Load(), t.connectionsClosed.Load(), detail)
		return
	}
	log.Printf("PEER_POOL_CONNECTIONS event=%s pool=%d bound=%t config=%d current_config=%d role=%s live=%d active_requests=%d created=%d reused=%d closed=%d", event, id, owner.bound.Load(), t.configID, current, role, t.connectionsLive.Load(), t.connectionRequests.Load(), t.connectionsCreated.Load(), t.connectionsReused.Load(), t.connectionsClosed.Load())
}

func (t *Transport) observeCreatedConnection(conn *quic.Conn) {
	t.connectionsCreated.Add(1)
	t.connectionsLive.Add(1)
	context.AfterFunc(conn.Context(), func() {
		t.connectionsClosed.Add(1)
		remaining := t.connectionsLive.Add(-1)
		if remaining == 0 && t.retired.Load() {
			t.logConnectionCounts("retired_drained")
		}
	})
}

// ManagedPeerProfile binds a new append-only peer protocol to the common
// trusted bootstrap plan. It deliberately excludes member-local WAL nonces.
type ManagedPeerProfile struct {
	ApplicationProtocol string
	BootstrapPlanDigest string
	Generation          int64
}

func (p ManagedPeerProfile) validate(expected sqlpolicy.MaterializationPolicy) error {
	policy, _, err := types.ManagedApplicationPolicy(p.ApplicationProtocol)
	if err != nil || !sqlpolicy.IsManagedAppendOnlyApplicationProtocol(p.ApplicationProtocol) || policy != expected || p.Generation < 0 {
		return fmt.Errorf("invalid managed append-only peer profile")
	}
	digest, err := hex.DecodeString(p.BootstrapPlanDigest)
	if err != nil || len(digest) != sha256.Size || hex.EncodeToString(digest) != p.BootstrapPlanDigest {
		return fmt.Errorf("invalid managed append-only bootstrap plan digest")
	}
	return nil
}

func managedProfileALPN(profile ManagedPeerProfile, expected sqlpolicy.MaterializationPolicy) (string, error) {
	if err := profile.validate(expected); err != nil {
		return "", err
	}
	alpn := managedAppendOnlyPeerALPNPrefix + "/" + profile.ApplicationProtocol + "/g" + strconv.FormatInt(profile.Generation, 10) + "/" + profile.BootstrapPlanDigest
	if len(alpn) == 0 || len(alpn) > 255 {
		return "", fmt.Errorf("managed append-only ALPN exceeds protocol limit")
	}
	return alpn, nil
}

func sameManagedPeerProfile(a, b *ManagedPeerProfile) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func NewTransport(clusterID types.ClusterID, localID quepaxa.NodeID, config *quepaxa.Cluster, peerToken string) *Transport {
	t, _ := NewTransportForPolicy(clusterID, localID, config, peerToken, sqlpolicy.LegacyMaterializationPolicy)
	return t
}

// NewTransportForPolicy fixes the peer protocol before any connections exist.
func NewTransportForPolicy(clusterID types.ClusterID, localID quepaxa.NodeID, config *quepaxa.Cluster, peerToken string, expected sqlpolicy.MaterializationPolicy) (*Transport, error) {
	t, err := newTransport(clusterID, localID, config, peerToken, nil, expected)
	if err == nil && expected == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		err = t.ValidateManagedGraphWireBudget()
	}
	if err != nil {
		return nil, err
	}
	return t, nil
}

// NewTransportForManagedProfile fixes append-only peer semantics and binds
// every TLS connection to the same trusted plan digest and generation.
func NewTransportForManagedProfile(clusterID types.ClusterID, localID quepaxa.NodeID, config *quepaxa.Cluster, peerToken string, profile ManagedPeerProfile) (*Transport, error) {
	expected, _, err := types.ManagedApplicationPolicy(profile.ApplicationProtocol)
	if err != nil {
		return nil, err
	}
	t, err := newTransportWithProfile(clusterID, localID, config, peerToken, nil, expected, &profile)
	if err != nil {
		return nil, err
	}
	if expected == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		if err := t.ValidateManagedGraphWireBudget(); err != nil {
			return nil, err
		}
	}
	return t, nil
}

// SetAdminToken lets a process without voter identity (a learner before its
// promotion) authenticate the read-only sync path with the cluster admin
// token. Voters keep authenticating with their peer certificate.
func (t *Transport) SetAdminToken(token string) { t.adminToken = token }

// PeerIdentity is the token-free endpoint and pinned TLS identity of a voter.
type PeerIdentity struct {
	ID        quepaxa.NodeID
	PeerURL   string
	PublicKey [ed25519.PublicKeySize]byte
}

// NewPeerIdentity derives the public identity a learner may retain.
func NewPeerIdentity(clusterID types.ClusterID, member quepaxa.Member) (PeerIdentity, error) {
	peerURL := member.PeerURL
	if peerURL == "" {
		peerURL = member.URL
	}
	if clusterID == "" || member.ID == "" || peerURL == "" || member.PublicKey == (quepaxa.PublicKey{}) {
		return PeerIdentity{}, fmt.Errorf("cluster ID, voter ID, peer URL, and voter public key are required")
	}
	return PeerIdentity{ID: member.ID, PeerURL: peerURL, PublicKey: [ed25519.PublicKeySize]byte(member.PublicKey)}, nil
}

// NewLearnerTransport creates a read-only transport without retaining voter tokens.
func NewLearnerTransport(clusterID types.ClusterID, localID quepaxa.NodeID, configID uint, peers []PeerIdentity, adminToken string) *Transport {
	t, _ := NewLearnerTransportForPolicy(clusterID, localID, configID, peers, adminToken, sqlpolicy.LegacyMaterializationPolicy)
	return t
}

func NewLearnerTransportForPolicy(clusterID types.ClusterID, localID quepaxa.NodeID, configID uint, peers []PeerIdentity, adminToken string, expected sqlpolicy.MaterializationPolicy) (*Transport, error) {
	return newLearnerTransportForProfile(clusterID, localID, configID, peers, adminToken, expected, nil)
}

// NewLearnerTransportForManagedProfile fixes append-only ALPN for a learner
// joining the same bootstrap profile as its existing voters.
func NewLearnerTransportForManagedProfile(clusterID types.ClusterID, localID quepaxa.NodeID, configID uint, peers []PeerIdentity, adminToken string, profile ManagedPeerProfile) (*Transport, error) {
	expected, _, err := types.ManagedApplicationPolicy(profile.ApplicationProtocol)
	if err != nil {
		return nil, err
	}
	return newLearnerTransportForProfile(clusterID, localID, configID, peers, adminToken, expected, &profile)
}

func newLearnerTransportForProfile(clusterID types.ClusterID, localID quepaxa.NodeID, configID uint, peers []PeerIdentity, adminToken string, expected sqlpolicy.MaterializationPolicy, profile *ManagedPeerProfile) (*Transport, error) {
	if err := expected.Validate(); err != nil {
		return nil, err
	}
	members := make([]quepaxa.Member, 0, len(peers))
	keys := make(map[quepaxa.NodeID]ed25519.PublicKey, len(peers))
	for _, peer := range peers {
		members = append(members, quepaxa.Member{ID: peer.ID, PeerURL: peer.PeerURL, PublicKey: quepaxa.PublicKey(peer.PublicKey)})
		keys[peer.ID] = append(ed25519.PublicKey(nil), peer.PublicKey[:]...)
	}
	learner, err := newTransportWithProfile(clusterID, localID, &quepaxa.Cluster{ConfigID: configID, Members: members}, "", keys, expected, profile)
	if err != nil {
		return nil, err
	}
	learner.adminToken = adminToken
	if expected == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		if err := learner.ValidateManagedGraphWireBudget(); err != nil {
			return nil, err
		}
	}
	return learner, nil
}

func peerALPNForPolicy(expected sqlpolicy.MaterializationPolicy) (string, error) {
	if err := expected.Validate(); err != nil {
		return "", err
	}
	if expected == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		return sqlpolicy.ManagedGraphRequestPeerALPN, nil
	}
	if expected == sqlpolicy.ManagedRequestMaterializationPolicy {
		return managedRequestPeerALPN, nil
	}
	if expected == sqlpolicy.ManagedSQLKVMaterializationPolicy {
		return managedKVPeerALPN, nil
	}
	return peerALPN, nil
}

func newTransport(clusterID types.ClusterID, localID quepaxa.NodeID, config *quepaxa.Cluster, peerToken string, keys map[quepaxa.NodeID]ed25519.PublicKey, expected sqlpolicy.MaterializationPolicy) (*Transport, error) {
	return newTransportWithProfile(clusterID, localID, config, peerToken, keys, expected, nil)
}

func newTransportWithProfile(clusterID types.ClusterID, localID quepaxa.NodeID, config *quepaxa.Cluster, peerToken string, keys map[quepaxa.NodeID]ed25519.PublicKey, expected sqlpolicy.MaterializationPolicy, profile *ManagedPeerProfile) (*Transport, error) {
	alpn, err := peerALPNForProfile(expected, profile)
	if err != nil {
		return nil, err
	}
	var profileCopy *ManagedPeerProfile
	if profile != nil {
		if err := profile.validate(expected); err != nil {
			return nil, err
		}
		copy := *profile
		profileCopy = &copy
	}
	peers := make(map[quepaxa.NodeID]*peerConnection, len(config.Members))
	for _, member := range config.Members {
		peers[member.ID] = &peerConnection{gate: make(chan struct{}, 1), active: make(map[*quic.Conn]int)}
	}
	return &Transport{
		expectedPolicy: expected, managedProfile: profileCopy,
		members: config.MemberSet(), memberCount: len(config.Members), clusterID: clusterID, configID: config.ConfigID,
		localID: localID, peerToken: peerToken, peers: peers, peerKeys: keys,
		tls: &tls.Config{
			MinVersion: tls.VersionTLS13, NextProtos: []string{alpn},
			ClientSessionCache: tls.NewLRUClientSessionCache(len(config.Members)),
		},
		quic: newPeerQUICConfig(peerIdleTimeout), dynamic: make(map[uint]*Transport),
	}, nil
}

func peerALPNForProfile(expected sqlpolicy.MaterializationPolicy, profile *ManagedPeerProfile) (string, error) {
	if profile != nil {
		return managedProfileALPN(*profile, expected)
	}
	return peerALPNForPolicy(expected)
}

// BindCore makes requests resolve the immutable configuration for their slot.
// It is called once during startup before peer RPCs begin.
func (t *Transport) BindCore(core clusterResolver) {
	t.resolverMu.Lock()
	t.resolver = core
	t.resolverMu.Unlock()
	t.bound.Store(core != nil)
}

func (t *Transport) resolverSnapshot() clusterResolver {
	if !t.bound.Load() {
		return nil
	}
	t.resolverMu.RLock()
	defer t.resolverMu.RUnlock()
	return t.resolver
}

func (t *Transport) clusterForSlot(slot quepaxa.Slot) quepaxa.Cluster {
	if core := t.resolverSnapshot(); core != nil {
		return core.ClusterForSlot(slot)
	}
	return quepaxa.Cluster{ConfigID: t.configID, Members: membersSlice(t.members)}
}

func (t *Transport) currentCluster() quepaxa.Cluster {
	if core := t.resolverSnapshot(); core != nil {
		return core.CurrentCluster()
	}
	return quepaxa.Cluster{ConfigID: t.configID, Members: membersSlice(t.members)}
}

func membersSlice(members map[quepaxa.NodeID]quepaxa.Member) []quepaxa.Member {
	result := make([]quepaxa.Member, 0, len(members))
	for _, member := range members {
		result = append(result, member)
	}
	return result
}

func (t *Transport) transportFor(config quepaxa.Cluster) (*Transport, error) {
	return t.transportForID(config.ConfigID, func() quepaxa.Cluster { return config })
}

func (t *Transport) transportForID(id uint, snapshot func() quepaxa.Cluster) (*Transport, error) {
	t.dynamicMu.Lock()
	defer t.dynamicMu.Unlock()
	if t.closed || t.retired.Load() {
		return nil, errTransportClosed
	}
	if peer := t.dynamic[id]; peer != nil {
		return peer, nil
	}
	config := snapshot()
	// The current configuration may have advanced since the ID lookup.
	if peer := t.dynamic[config.ConfigID]; peer != nil {
		return peer, nil
	}
	peer, err := t.newConfigurationTransport(config)
	if err != nil {
		return nil, err
	}
	t.dynamic[config.ConfigID] = peer
	t.dynamicCount.Add(1)
	return peer, nil
}

// Each configuration owns its pools and TLS session cache. A changed voter
// token therefore cannot reuse a previous configuration's connection or 0-RTT ticket.
func (t *Transport) newConfigurationTransport(config quepaxa.Cluster) (*Transport, error) {
	peer, err := newTransportWithProfile(t.clusterID, t.localID, &config, t.peerToken, nil, t.expectedPolicy, t.managedProfile)
	if err != nil {
		return nil, err
	}
	peer.adminToken = t.adminToken
	peer.connectionOwner = t
	if peer.expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		if err := peer.ValidateManagedGraphWireBudget(); err != nil {
			return nil, err
		}
	}
	return peer, nil
}

// transportForSlot is the cached-only compatibility form used by tests. Callers
// that may address configurations older than current-1 must use a lease.
func (t *Transport) transportForSlot(slot quepaxa.Slot) (*Transport, error) {
	peer, closePeer, err := t.transportForSlotLease(slot)
	if closePeer != nil {
		_ = peer.Close()
		return nil, fmt.Errorf("historical configuration transport requires an explicit lease")
	}
	return peer, err
}

func (t *Transport) transportForSlotLease(slot quepaxa.Slot) (*Transport, func(), error) {
	if core := t.resolverSnapshot(); core != nil {
		configID := core.ConfigIDForSlot(slot)
		currentID := core.ConfigID()
		if currentID > 1 && configID < currentID-1 {
			if t.closeRequested() {
				return nil, nil, errTransportClosed
			}
			peer, err := t.newConfigurationTransport(core.ClusterForSlot(slot))
			if err != nil {
				return nil, nil, err
			}
			return peer, func() { _ = peer.Close() }, nil
		}
		peer, err := t.transportForID(configID, func() quepaxa.Cluster { return core.ClusterForSlot(slot) })
		if err == nil && currentID > 1 && t.dynamicCount.Load() > 1 {
			t.retireDynamicBefore(currentID - 1)
		}
		return peer, nil, err
	}
	if t.closeRequested() {
		return nil, nil, errTransportClosed
	}
	return t, nil, nil
}

func (t *Transport) transportForCurrent() (*Transport, error) {
	if core := t.resolverSnapshot(); core != nil {
		peer, err := t.transportForID(core.ConfigID(), core.CurrentCluster)
		if err == nil && peer.configID > 1 && t.dynamicCount.Load() > 1 {
			t.retireDynamicBefore(peer.configID - 1)
		}
		return peer, err
	}
	if t.closeRequested() {
		return nil, errTransportClosed
	}
	return t, nil
}

func (t *Transport) closeRequested() bool {
	t.dynamicMu.Lock()
	defer t.dynamicMu.Unlock()
	return t.closed || t.retired.Load()
}

func (t *Transport) retireDynamicBefore(configID uint) {
	t.dynamicMu.Lock()
	for id, peer := range t.dynamic {
		if id < configID {
			delete(t.dynamic, id)
			t.dynamicCount.Add(-1)
			peer.retire()
		}
	}
	t.dynamicMu.Unlock()
}

func (t *Transport) request(operation peerfb.Operation) *peerfb.RequestT {
	return &peerfb.RequestT{Operation: operation, ClusterId: string(t.clusterID), SenderId: string(t.localID), ConfigId: uint64(t.configID), AdminToken: t.adminToken}
}

func memberQUICAddr(member quepaxa.Member) (string, error) {
	raw := member.PeerURL
	if raw == "" {
		raw = member.URL
	}
	endpoint, err := url.Parse(raw)
	if err != nil || endpoint.Host == "" {
		return "", fmt.Errorf("invalid peer URL %q", raw)
	}
	return endpoint.Host, nil
}

// PeerRPCDiagnostic contains bounded transport observations, never payloads.
type PeerRPCDiagnostic struct {
	Phase, Operation                                         string
	Elapsed, GateWait, MutexWait, DialElapsed, DialRemaining time.Duration
	DialDeadlineKnown                                        bool
	ConnectionElapsed, RequestElapsed, TotalElapsed          time.Duration
	ConnectionKnown, RequestKnown, TotalKnown                bool
	GateWaitKnown, MutexWaitKnown, DialMeasured              bool
}

type peerRPCError struct {
	diagnostic  PeerRPCDiagnostic
	cause       error
	closedReuse bool
}

func (e *peerRPCError) Error() string {
	if e.diagnostic.Operation != "" {
		return fmt.Sprintf("peer RPC op=%s phase=%s elapsed=%s cause_type=%T: %v", e.diagnostic.Operation, e.diagnostic.Phase, e.diagnostic.Elapsed, e.cause, e.cause)
	}
	return fmt.Sprintf("peer RPC phase=%s elapsed=%s cause_type=%T: %v", e.diagnostic.Phase, e.diagnostic.Elapsed, e.cause, e.cause)
}
func (e *peerRPCError) Unwrap() error                    { return e.cause }
func (e *peerRPCError) RPCPhase() string                 { return e.diagnostic.Phase }
func (e *peerRPCError) RPCDiagnostic() PeerRPCDiagnostic { return e.diagnostic }

func peerRPCPhaseError(phase string, started time.Time, err error) error {
	if err == nil {
		return nil
	}
	return &peerRPCError{diagnostic: PeerRPCDiagnostic{Phase: phase, Elapsed: time.Since(started)}, cause: err}
}

func (t *Transport) connection(ctx context.Context, to quepaxa.NodeID) (conn *quic.Conn, err error) {
	conn, _, err = t.connectionDiagnostic(ctx, to)
	return conn, err
}

func (t *Transport) connectionDiagnostic(ctx context.Context, to quepaxa.NodeID) (conn *quic.Conn, diagnostic PeerRPCDiagnostic, err error) {
	started, phase := time.Now(), "connection-gate"
	diagnostic.ConnectionKnown = true
	defer func() {
		diagnostic.ConnectionElapsed = time.Since(started)
		if err != nil {
			diagnostic.Phase, diagnostic.Elapsed = phase, time.Since(started)
			err = &peerRPCError{diagnostic: diagnostic, cause: err}
		}
	}()
	member, ok := t.members[to]
	if !ok {
		return nil, diagnostic, fmt.Errorf("unknown node: %s", to)
	}
	peer := t.peers[to]
	diagnostic.GateWaitKnown = true
	select {
	case peer.gate <- struct{}{}:
		defer func() { <-peer.gate }()
	case <-ctx.Done():
		diagnostic.GateWait = time.Since(started)
		return nil, diagnostic, ctx.Err()
	}
	diagnostic.GateWait = time.Since(started)
	mutexStarted := time.Now()
	peer.mu.Lock()
	diagnostic.MutexWait = time.Since(mutexStarted)
	diagnostic.MutexWaitKnown = true
	if t.retired.Load() {
		peer.mu.Unlock()
		return nil, diagnostic, errTransportClosed
	}
	defer peer.mu.Unlock()
	if peer.conn == nil || peer.conn.Context().Err() != nil {
		phase = "peer-identity"
		addr, err := memberQUICAddr(member)
		if err != nil {
			return nil, diagnostic, err
		}
		tlsConfig := t.tls.Clone()
		tlsConfig.ServerName = string(to)
		expectedKey := t.peerKeys[to]
		if len(expectedKey) == 0 {
			if member.PublicKey == (quepaxa.PublicKey{}) {
				return nil, diagnostic, fmt.Errorf("peer public key is required for %s", to)
			}
			expectedKey = ed25519.PublicKey(member.PublicKey[:])
		}
		// A voter presents its own peer-token-derived certificate so the
		// listener can authorize voting RPCs from the handshake identity.
		if t.peerToken != "" {
			certificate, err := peerCertificate(t.clusterID, t.localID, t.peerToken)
			if err != nil {
				return nil, diagnostic, err
			}
			tlsConfig.Certificates = []tls.Certificate{certificate}
		}
		tlsConfig.InsecureSkipVerify = true // Exact public-key pin is verified below.
		tlsConfig.VerifyConnection = func(state tls.ConnectionState) error {
			if len(state.PeerCertificates) != 1 {
				return fmt.Errorf("peer %s presented %d certificates", to, len(state.PeerCertificates))
			}
			key, ok := state.PeerCertificates[0].PublicKey.(ed25519.PublicKey)
			if !ok || subtle.ConstantTimeCompare(key, expectedKey) != 1 {
				return fmt.Errorf("peer %s certificate identity mismatch", to)
			}
			return nil
		}
		phase = "dial"
		if deadline, ok := ctx.Deadline(); ok {
			diagnostic.DialRemaining, diagnostic.DialDeadlineKnown = time.Until(deadline), true
		}
		dialStarted := time.Now()
		diagnostic.DialMeasured = true
		peer.conn, err = quic.DialAddrEarly(ctx, addr, tlsConfig, t.quic)
		diagnostic.DialElapsed = time.Since(dialStarted)
		if err != nil {
			peer.conn = nil
			return nil, diagnostic, err
		}
		t.observeCreatedConnection(peer.conn)
	} else {
		t.connectionsReused.Add(1)
	}
	phase = "handshake"
	select {
	case <-ctx.Done():
		return nil, diagnostic, ctx.Err()
	case <-peer.conn.HandshakeComplete():
	}
	conn = peer.conn
	peer.active[conn]++
	t.connectionRequests.Add(1)
	return conn, diagnostic, nil
}

func (t *Transport) call(ctx context.Context, to quepaxa.NodeID, request *peerfb.RequestT) (*peerfb.ResponseT, error) {
	return t.callWithTimeout(ctx, to, request, peerRPCTimeout)
}

func (t *Transport) callWithTimeout(ctx context.Context, to quepaxa.NodeID, request *peerfb.RequestT, timeout time.Duration) (*peerfb.ResponseT, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return t.callContext(ctx, to, request)
}

// callQuorum sends one asynchronous quorum attempt. A failed recorder does not
// need an in-phase retry: the enclosing quorum completes from other replies.
func (t *Transport) callQuorum(ctx context.Context, to quepaxa.NodeID, request *peerfb.RequestT) (*peerfb.ResponseT, error) {
	return t.callContext(ctx, to, request)
}

// callContext always waits for the TLS handshake. Voting authorization is
// bound to the certificate the peer presents during the handshake, so a
// request must never be accepted (or sent) as replayable early data.
func (t *Transport) callContext(ctx context.Context, to quepaxa.NodeID, request *peerfb.RequestT) (*peerfb.ResponseT, error) {
	return t.callRPC(ctx, to, request.Operation, func() []byte {
		return encodePeerRequestFrame(request)
	})
}

func (t *Transport) callRPC(ctx context.Context, to quepaxa.NodeID, operation peerfb.Operation, frame func() []byte) (response *peerfb.ResponseT, err error) {
	started := time.Now()
	conn, observation, err := t.connectionDiagnostic(ctx, to)
	var closedReuse bool
	var transportFailure bool
	defer func() {
		if err == nil {
			return
		}
		diagnostic := observation
		diagnostic.Operation = operation.String()
		diagnostic.Phase = "response-code"
		diagnostic.Elapsed = observation.RequestElapsed
		var inner interface{ RPCDiagnostic() PeerRPCDiagnostic }
		if errors.As(err, &inner) {
			diagnostic.Phase = inner.RPCDiagnostic().Phase
			diagnostic.Elapsed = inner.RPCDiagnostic().Elapsed
			if inner.RPCDiagnostic().Operation != "" {
				diagnostic.Operation = inner.RPCDiagnostic().Operation
			}
		}
		diagnostic.TotalElapsed, diagnostic.TotalKnown = time.Since(started), true
		// Log only genuine transport/connection failures (captured before any
		// return nil overwrites the named response result), never caller
		// cancellations or valid peer error response codes, and rate-limit
		// per pool without resetting on success.
		if transportFailure && ctx.Err() == nil && t.shouldLogConnectionFailure(time.Now()) {
			t.logConnectionCountsWithDetail("rpc_failure", fmt.Sprintf("op=%s phase=%s", operation.String(), diagnostic.Phase))
		}
		err = &peerRPCError{diagnostic: diagnostic, cause: err, closedReuse: closedReuse}
	}()
	if err != nil {
		transportFailure = true
		return nil, err
	}
	requestStarted := time.Now()
	if localtesthooks.Enabled && operation == peerfb.OperationReadIndex {
		localtesthooks.Hit(fmt.Sprintf("network:read-tip:peer=%s:before-open", to))
	}
	response, err = t.callConnection(ctx, conn, operation, frame)
	observation.RequestElapsed, observation.RequestKnown = time.Since(requestStarted), true
	if err != nil && response == nil && ctx.Err() == nil {
		transportFailure = true
		// Check before invalidation/release: our own close must not qualify.
		closedReuse = operation == peerfb.OperationReadIndex && !observation.DialMeasured && conn.Context().Err() != nil
		t.invalidate(to, conn)
	}
	if localtesthooks.Enabled {
		localtesthooks.Hit(fmt.Sprintf("network:peer-call:peer=%s:phase=before-release", to))
	}
	t.release(to, conn)
	if localtesthooks.Enabled {
		localtesthooks.Hit(fmt.Sprintf("network:peer-call:peer=%s:phase=after-release", to))
	}
	if response != nil {
		switch response.ErrorCode {
		case peerErrorQuorum:
			return nil, quepaxa.ErrQuorumUnavailable
		case peerErrorCompacted:
			return nil, quepaxa.ErrCompacted
		case peerErrorRetryable:
			if err == nil {
				err = errors.New("peer retryable response omitted error")
			}
			retryable := &peerRetryableResponseError{cause: err}
			if operation == peerfb.OperationReadIndex {
				return nil, &readTipRetryableError{cause: retryable}
			}
			return nil, retryable
		case peerErrorConfigurationLag:
			if operation == peerfb.OperationReadIndex {
				return nil, peerConfigurationLagError{}
			}
			return nil, fmt.Errorf("%w: %v", errPeerRejected, err)
		}
	}
	if err != nil {
		if response != nil {
			return nil, fmt.Errorf("%w: %v", errPeerRejected, err)
		}
		return nil, err
	}
	return response, nil
}

func (t *Transport) callConnection(ctx context.Context, conn *quic.Conn, operation peerfb.Operation, frame func() []byte) (response *peerfb.ResponseT, err error) {
	started, phase := time.Now(), "stream-open"
	defer func() {
		err = peerRPCPhaseError(phase, started, err)
		var rpcErr *peerRPCError
		if errors.As(err, &rpcErr) && rpcErr.diagnostic.Operation == "" {
			rpcErr.diagnostic.Operation = operation.String()
		}
	}()
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	defer stream.CancelRead(0)
	stop := context.AfterFunc(ctx, func() {
		stream.CancelRead(1)
		stream.CancelWrite(1)
	})
	defer func() {
		stop()
		if ctx.Err() != nil {
			response, err = nil, ctx.Err()
		}
	}()
	if deadline, ok := ctx.Deadline(); ok {
		_ = stream.SetDeadline(deadline)
	}
	phase = "request-write"
	if err := writeFramedPeerMessage(stream, frame()); err != nil {
		stream.CancelWrite(1)
		return nil, err
	}
	phase = "request-close"
	if err := stream.Close(); err != nil {
		var streamErr *quic.StreamError
		if !errors.As(context.Cause(stream.Context()), &streamErr) || !streamErr.Remote || streamErr.ErrorCode != 0 {
			return nil, err
		}
	}
	phase = "response-read"
	data, err := readPeerFrame(stream)
	if err != nil {
		return nil, err
	}
	phase = "response-decode"
	return decodePeerResponse(data)
}

// PrepareCheckpoint waits for a durable verified quorum before the small seal
// value enters normal consensus.
func (t *Transport) PrepareCheckpoint(ctx context.Context, seal quepaxa.CheckpointSeal) error {
	return t.prepareCheckpoint(ctx, seal, checkpointOrdinary)
}

// PrepareCheckpointQuorum requires a digest-bound acknowledgement from a
// majority of distinct fixed voters, including the caller's prepared disk.
func (t *Transport) PrepareCheckpointQuorum(ctx context.Context, seal quepaxa.CheckpointSeal) error {
	return t.prepareCheckpoint(ctx, seal, checkpointFixedQuorum)
}

// PrepareCheckpointAll requires a matching durable preparation response from
// every other fixed voter. The caller must prepare its local disk separately.
func (t *Transport) PrepareCheckpointAll(ctx context.Context, seal quepaxa.CheckpointSeal) error {
	return t.prepareCheckpoint(ctx, seal, checkpointFixedAll)
}

type checkpointPolicy uint8

const (
	checkpointOrdinary checkpointPolicy = iota
	checkpointFixedQuorum
	checkpointFixedAll
)

func (t *Transport) validateCheckpointVoters(seal quepaxa.CheckpointSeal) error {
	if t.localID == "" || t.configID == 0 || seal.ConfigID != t.configID || seal.Membership != nil ||
		t.memberCount < 3 || len(t.members) != t.memberCount || len(seal.NextLeaderOrder) != t.memberCount {
		return fmt.Errorf("checkpoint requires the complete fixed voter configuration")
	}
	if _, ok := t.members[t.localID]; !ok {
		return fmt.Errorf("checkpoint initiator is not a voter")
	}
	seen := make(map[quepaxa.PublicKey]bool, t.memberCount)
	for _, id := range seal.NextLeaderOrder {
		member, ok := t.members[id]
		if !ok || id == "" || member.ID != id || member.PublicKey == (quepaxa.PublicKey{}) || seen[member.PublicKey] {
			return fmt.Errorf("checkpoint requires distinct, known voter identities")
		}
		seen[member.PublicKey] = true
	}
	return nil
}

func (t *Transport) prepareCheckpoint(ctx context.Context, seal quepaxa.CheckpointSeal, policy checkpointPolicy) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	peer, closePeer, err := t.transportForSlotLease(seal.Index + 1)
	if err != nil {
		return err
	}
	if closePeer != nil {
		defer closePeer()
	}
	if peer != t {
		return peer.prepareCheckpoint(ctx, seal, policy)
	}
	required := len(t.members)/2 + 1
	fixed := policy != checkpointOrdinary
	if fixed {
		if err := t.validateCheckpointVoters(seal); err != nil {
			return err
		}
	}
	if policy == checkpointFixedAll {
		required = t.memberCount
	}
	value, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		return err
	}
	var digest [sha256.Size]byte
	if fixed {
		digest = sha256.Sum256(value)
	}
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, len(t.members)-1)
	pending := 0
	for _, member := range t.members {
		if member.ID == t.localID {
			continue
		}
		pending++
		go func(member quepaxa.Member) {
			request := t.request(peerfb.OperationPrepareCheckpoint)
			request.Value = value
			if fixed {
				request.Hash = digest[:]
			}
			response, err := t.callWithTimeout(callCtx, member.ID, request, checkpointPrepareTimeout)
			if fixed && err == nil {
				if response == nil || response.ErrorCode != 0 || response.ClusterId != string(t.clusterID) ||
					response.ConfigId != uint64(t.configID) || response.ProposerId != string(member.ID) ||
					subtle.ConstantTimeCompare(response.Value, digest[:]) != 1 {
					err = fmt.Errorf("voter checkpoint acknowledgement mismatch")
				}
			}
			results <- err
		}(member)
	}
	successes := 1
	if successes >= required {
		return nil
	}
	var firstErr error
	for range pending {
		var err error
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err = <-results:
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if policy == checkpointFixedAll {
				return fmt.Errorf("%w: prepare checkpoint: %w", quepaxa.ErrQuorumUnavailable, err)
			}
			if firstErr == nil {
				firstErr = err
			}
		} else {
			successes++
			if successes >= required {
				return nil
			}
		}
	}
	if firstErr != nil {
		return fmt.Errorf("%w: prepare checkpoint: %v", quepaxa.ErrQuorumUnavailable, firstErr)
	}
	return quepaxa.ErrQuorumUnavailable
}

const checkpointPreVerifyPeerTimeout = 30 * time.Second

// PreVerifyCheckpoint performs a best-effort parallel fan-out asking active
// voter peers to download and verify an immutable managed append-only
// checkpoint candidate before the publisher proposes its QCKP consensus slot.
// Keeping this slow object-store and SQLite work off the consensus Record path
// prevents head-of-line stalls on linearizable reads and writes. It returns as
// soon as a remote quorum succeeds (giving a majority together with the
// publisher) so a single degraded follower cannot stall publication.
func (t *Transport) PreVerifyCheckpoint(ctx context.Context, value []byte) {
	if t == nil || len(value) == 0 {
		return
	}
	active, err := t.transportForCurrent()
	if err != nil {
		return
	}
	targets := make([]quepaxa.NodeID, 0, len(active.members))
	for id := range active.members {
		if id != active.localID {
			targets = append(targets, id)
		}
	}
	if len(targets) == 0 {
		return
	}
	timeout := checkpointPreVerifyPeerTimeout
	if checkpointPrepareTimeout > 0 && checkpointPrepareTimeout < timeout {
		timeout = checkpointPrepareTimeout
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	payload := append([]byte(nil), value...)
	results := make(chan error, len(targets))
	for _, peerID := range targets {
		go func(to quepaxa.NodeID) {
			req := active.request(peerfb.OperationPreVerifyCheckpoint)
			req.Value = payload
			_, callErr := active.callWithTimeout(callCtx, to, req, timeout)
			results <- callErr
		}(peerID)
	}
	required := len(active.members) / 2
	if required < 1 {
		required = 1
	}
	successes := 0
	for range targets {
		select {
		case <-callCtx.Done():
			return
		case callErr := <-results:
			if callErr == nil {
				successes++
				if successes >= required {
					return
				}
			}
		}
	}
}

func (t *Transport) invalidate(to quepaxa.NodeID, conn *quic.Conn) {
	peer := t.peers[to]
	peer.mu.Lock()
	if peer.conn == conn {
		peer.conn = nil
	}
	idle := peer.active[conn] == 0
	peer.mu.Unlock()
	if idle {
		_ = conn.CloseWithError(0, "reconnect")
	}
}

func (t *Transport) release(to quepaxa.NodeID, conn *quic.Conn) {
	t.connectionRequests.Add(-1)
	peer := t.peers[to]
	peer.mu.Lock()
	peer.active[conn]--
	remaining := peer.active[conn]
	if remaining == 0 {
		delete(peer.active, conn)
	}
	stale := peer.conn != conn
	retired := t.retired.Load()
	if remaining == 0 && retired && peer.conn == conn {
		peer.conn = nil
	}
	peer.mu.Unlock()
	if remaining == 0 && (stale || retired) {
		_ = conn.CloseWithError(0, "reconnect")
	}
}

func (t *Transport) retire() {
	if !t.retired.CompareAndSwap(false, true) {
		return
	}
	if t.connectionsLive.Load() != 0 {
		t.logConnectionCounts("retire")
	}
	t.dynamicMu.Lock()
	children := make([]*Transport, 0, len(t.dynamic))
	for _, peer := range t.dynamic {
		children = append(children, peer)
	}
	clear(t.dynamic)
	t.dynamicCount.Store(0)
	t.dynamicMu.Unlock()
	for _, peer := range children {
		peer.retire()
	}

	var idle []*quic.Conn
	for _, peer := range t.peers {
		peer.mu.Lock()
		if len(peer.active) == 0 && peer.conn != nil {
			idle = append(idle, peer.conn)
			peer.conn = nil
		}
		peer.mu.Unlock()
	}
	for _, conn := range idle {
		_ = conn.CloseWithError(0, "configuration retired")
	}
}

type readTipRetryableError struct{ cause error }

func (e *readTipRetryableError) Error() string { return e.cause.Error() }
func (e *readTipRetryableError) Unwrap() error { return e.cause }

// peerRetryableResponseError keeps the peer's existing diagnostic text while
// making the retryable response code discoverable through errors.Is.
type peerRetryableResponseError struct{ cause error }

func (e *peerRetryableResponseError) Error() string { return e.cause.Error() }
func (e *peerRetryableResponseError) Unwrap() error { return e.cause }
func (e *peerRetryableResponseError) Is(target error) bool {
	return target == ErrPeerRetryable
}

func (t *Transport) ReadTip(ctx context.Context, to quepaxa.NodeID) (quepaxa.Slot, error) {
	peer, err := t.transportForCurrent()
	if err != nil {
		return 0, err
	}
	if peer != t {
		return peer.ReadTip(ctx, to)
	}
	var response *peerfb.ResponseT
	var lastRetryErr error
	var retryCtx context.Context
	var reacquired bool
	delay := 10 * time.Millisecond
	for {
		callCtx := ctx
		if retryCtx != nil {
			callCtx = retryCtx
		}
		response, err = t.callQuorum(callCtx, to, t.request(peerfb.OperationReadIndex))
		if retryCtx != nil && retryCtx.Err() != nil && ctx.Err() == nil {
			return 0, lastRetryErr
		}
		var retryable *readTipRetryableError
		rpc, _ := err.(*peerRPCError)
		reconnect := !reacquired && rpc != nil && rpc.closedReuse && rpc.diagnostic.Phase == "stream-open" && callCtx.Err() == nil
		if !reconnect && !errors.As(err, &retryable) {
			break
		}
		lastRetryErr = err
		if retryCtx == nil {
			// Limit a transient refusal independently of the caller's deadline so
			// an impossible quorum can still return promptly.
			var cancel context.CancelFunc
			retryCtx, cancel = context.WithTimeout(ctx, time.Second)
			defer cancel()
		}
		if reconnect {
			// No frame was built. Share the refusal budget without another loop.
			t.logReadTipFailure(ctx, to, err)
			reacquired = true
			continue
		}
		timer := time.NewTimer(delay)
		select {
		case <-retryCtx.Done():
			timer.Stop()
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			return 0, err
		case <-timer.C:
		}
		if delay < 160*time.Millisecond {
			delay *= 2
		}
	}
	if err != nil {
		t.logReadTipFailure(ctx, to, err)
		return 0, err
	}
	if response.ClusterId != string(t.clusterID) || response.ProposerId != string(to) || response.ConfigId != uint64(t.configID) {
		return 0, fmt.Errorf("read-index source identity mismatch")
	}
	return quepaxa.Slot(response.Tip), nil
}

func (t *Transport) logReadTipFailure(ctx context.Context, to quepaxa.NodeID, err error) {
	var diagnostic interface{ RPCDiagnostic() PeerRPCDiagnostic }
	if ctx.Err() == nil && errors.As(err, &diagnostic) {
		d := diagnostic.RPCDiagnostic()
		log.Printf("read-index RPC failed node_hash=%x peer_hash=%x requested_config=%d error_type=%T quorum_unavailable=%t canceled=%t deadline=%t rpc_phase=%s elapsed_us=%d total_known=%t total_us=%d connection_known=%t connection_us=%d request_known=%t request_us=%d gate_wait_known=%t gate_wait_us=%d mutex_wait_known=%t mutex_wait_us=%d dial_measured=%t dial_us=%d dial_deadline_known=%t dial_remaining_us=%d", sha256.Sum256([]byte(t.localID)), sha256.Sum256([]byte(to)), t.configID, err, errors.Is(err, quepaxa.ErrQuorumUnavailable), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), d.Phase, d.Elapsed.Microseconds(), d.TotalKnown, d.TotalElapsed.Microseconds(), d.ConnectionKnown, d.ConnectionElapsed.Microseconds(), d.RequestKnown, d.RequestElapsed.Microseconds(), d.GateWaitKnown, d.GateWait.Microseconds(), d.MutexWaitKnown, d.MutexWait.Microseconds(), d.DialMeasured, d.DialElapsed.Microseconds(), d.DialDeadlineKnown, d.DialRemaining.Microseconds())
	}
}

func (t *Transport) StageValue(ctx context.Context, to quepaxa.NodeID, hash quepaxa.ValueHash, value []byte) error {
	peer, err := t.transportForCurrent()
	if err != nil {
		return err
	}
	if peer != t {
		return peer.StageValue(ctx, to, hash, value)
	}
	request := t.request(peerfb.OperationStageValue)
	request.Hash = append([]byte(nil), hash[:]...)
	request.Value = append([]byte(nil), value...)
	_, err = t.call(ctx, to, request)
	return err
}

func (t *Transport) FetchValue(ctx context.Context, from quepaxa.NodeID, hash quepaxa.ValueHash) ([]byte, error) {
	peer, err := t.transportForCurrent()
	if err != nil {
		return nil, err
	}
	if peer != t {
		return peer.FetchValue(ctx, from, hash)
	}
	request := t.request(peerfb.OperationFetchValue)
	request.Hash = append([]byte(nil), hash[:]...)
	response, err := t.call(ctx, from, request)
	if err != nil {
		return nil, err
	}
	if sha256.Sum256(response.Value) != hash {
		return nil, fmt.Errorf("fetched value hash mismatch")
	}
	return append([]byte(nil), response.Value...), nil
}

// VerifyLearner asks the candidate's own QUIC endpoint to prove that its WAL
// durably contains the exact certified prefix. It is an admission check only;
// it neither copies data nor changes membership.
func (t *Transport) VerifyLearner(ctx context.Context, learner quepaxa.Member, through quepaxa.Slot, prefix quepaxa.ValueHash) error {
	if learner.ID == "" || learner.PublicKey == (quepaxa.PublicKey{}) || through == 0 {
		return fmt.Errorf("learner identity and prefix are required")
	}
	identity, err := decodeWALIdentity(learner.WALIdentity)
	if err != nil {
		return fmt.Errorf("invalid learner WAL identity: %w", err)
	}
	config := t.currentCluster()
	if _, ok := config.MemberSet()[t.localID]; !ok {
		return fmt.Errorf("local node is not an active voter")
	}
	if _, ok := config.MemberSet()[learner.ID]; ok {
		return fmt.Errorf("learner is already an active voter")
	}
	probeConfig := config
	probeConfig.Members = append(append([]quepaxa.Member(nil), config.Members...), learner)
	probe, err := newTransportWithProfile(t.clusterID, t.localID, &probeConfig, t.peerToken, nil, t.expectedPolicy, t.managedProfile)
	if err != nil {
		return err
	}
	defer probe.Close()
	probe.adminToken = t.adminToken
	if probe.expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		if err := probe.ValidateManagedGraphWireBudget(); err != nil {
			return err
		}
	}
	request := probe.request(peerfb.OperationVerifyPrefix)
	request.ConfigId = uint64(config.ConfigID)
	request.From, request.Hash = uint64(through), append([]byte(nil), prefix[:]...)
	request.Value = append([]byte(nil), identity[:]...)
	response, err := probe.call(ctx, learner.ID, request)
	if err != nil {
		return err
	}
	if response.ClusterId != string(t.clusterID) || response.ProposerId != string(learner.ID) || response.ConfigId != uint64(config.ConfigID) || response.Tip != uint64(through) {
		return fmt.Errorf("learner durable-prefix identity mismatch")
	}
	return nil
}

func decodeWALIdentity(value string) ([sha256.Size]byte, error) {
	var identity [sha256.Size]byte
	if len(value) != 2*len(identity) {
		return identity, fmt.Errorf("must be %d hex characters", 2*len(identity))
	}
	decoded, err := hex.DecodeString(value)
	if err != nil {
		return identity, err
	}
	if hex.EncodeToString(decoded) != value {
		return identity, fmt.Errorf("must be canonical lowercase hex")
	}
	copy(identity[:], decoded)
	return identity, nil
}

func matchesWALIdentity(actual string, expected []byte) bool {
	identity, err := decodeWALIdentity(actual)
	return err == nil && len(expected) == len(identity) && subtle.ConstantTimeCompare(expected, identity[:]) == 1
}

func (t *Transport) Close() error {
	t.dynamicMu.Lock()
	t.closed = true
	peers := make([]*Transport, 0, len(t.dynamic))
	for _, peer := range t.dynamic {
		peers = append(peers, peer)
	}
	clear(t.dynamic)
	t.dynamicCount.Store(0)
	t.dynamicMu.Unlock()
	for _, peer := range peers {
		_ = peer.Close()
	}
	for _, peer := range t.peers {
		peer.mu.Lock()
		if peer.conn != nil {
			_ = peer.conn.CloseWithError(0, "shutdown")
			peer.conn = nil
		}
		for conn := range peer.active {
			_ = conn.CloseWithError(0, "shutdown")
		}
		clear(peer.active)
		peer.mu.Unlock()
	}
	return nil
}

func writeFramedPeerMessage(w io.Writer, frame []byte) error {
	if size := len(frame) - 4; size <= 0 || size > maxPeerFrame {
		return fmt.Errorf("peer frame too large: %d", size)
	}
	for len(frame) > 0 {
		n, err := w.Write(frame)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		frame = frame[n:]
	}
	return nil
}

func readPeerFrame(r io.Reader) ([]byte, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(header[:])
	if size == 0 || size > maxPeerFrame {
		return nil, fmt.Errorf("invalid peer frame size %d", size)
	}
	data := make([]byte, size)
	_, err := io.ReadFull(r, data)
	return data, err
}

var _ quepaxa.Transport = (*Transport)(nil)
