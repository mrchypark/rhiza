package network

import (
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"log"
	"math/big"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/peertest"
	"github.com/mrchypark/rhiza/internal/safeapply"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network/peerfb"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/quic-go/quic-go"
)

const (
	maxPeerConnections        = 64
	maxPeerStreams            = 1024
	peerErrorQuorum           = 1
	peerErrorCompacted        = 2
	peerErrorRetryable        = 3
	peerErrorConfigurationLag = 4
	peerErrorValueMissing     = 5
)

var (
	errPeerConfigurationLag = errors.New("peer configuration lags certified request")
	errPeerValueMissing     = errors.New("peer proposal value missing")
)

// PeerServer owns the private QUIC listener. Public HTTP remains a separate adapter.
type PeerServer struct {
	listener       *quic.EarlyListener
	server         *Server
	members        map[quepaxa.NodeID]quepaxa.Member
	adminToken     string
	connections    chan struct{}
	streams        chan struct{}
	cancel         context.CancelFunc
	wg             sync.WaitGroup
	closeOnce      sync.Once
	closeErr       error
	closeTransport func() error
	promotionReady <-chan struct{}
	trustStream    bool // No application-supplied QUIC connection context.
	// Installed only by package tests; nil leaves ordinary serving unchanged.
	diagnostic          atomic.Pointer[func(string, error)]
	capLogged           atomic.Bool
	accepted            atomic.Uint64
	closedConnections   atomic.Uint64
	rejectedConnections atomic.Uint64
	activeConnections   atomic.Int64
	peakConnections     atomic.Int64
}

func (s *PeerServer) reserveConnection() bool {
	select {
	case s.connections <- struct{}{}:
		s.accepted.Add(1)
		active := s.activeConnections.Add(1)
		for peak := s.peakConnections.Load(); active > peak; peak = s.peakConnections.Load() {
			if s.peakConnections.CompareAndSwap(peak, active) {
				break
			}
		}
		return true
	default:
		s.rejectedConnections.Add(1)
		return false
	}
}

func (s *PeerServer) releaseConnection() {
	s.activeConnections.Add(-1)
	s.closedConnections.Add(1)
	<-s.connections
}

func (s *PeerServer) logConnectionCounts(event string) {
	log.Printf("PEER_CONNECTION_COUNTS event=%s active=%d peak=%d accepted=%d closed=%d rejected=%d limit=%d", event, s.activeConnections.Load(), s.peakConnections.Load(), s.accepted.Load(), s.closedConnections.Load(), s.rejectedConnections.Load(), maxPeerConnections)
}

func StartPeerServer(ctx context.Context, addr string, server *Server, members []quepaxa.Member, peerToken, adminToken string) (*PeerServer, error) {
	return startPeerServerOnAddr(ctx, addr, server, members, peerToken, adminToken, nil)
}

func startPeerServerOnAddr(ctx context.Context, addr string, server *Server, members []quepaxa.Member, peerToken, adminToken string, promotionReady <-chan struct{}) (*PeerServer, error) {
	borrowed, present, err := peertest.Transport(ctx, string(server.cluster), string(server.core.NodeID()), addr)
	if err != nil {
		return nil, err
	}
	if present {
		return startPeerServer(ctx, server, members, peerToken, adminToken, promotionReady, borrowed.ConnContext == nil, borrowed.ListenEarly)
	}
	var conn net.PacketConn
	var transport *quic.Transport
	peer, err := startPeerServer(ctx, server, members, peerToken, adminToken, promotionReady, true, func(tlsConfig *tls.Config, config *quic.Config) (*quic.EarlyListener, error) {
		var err error
		conn, err = net.ListenPacket("udp", addr)
		if err != nil {
			return nil, err
		}
		transport = &quic.Transport{Conn: conn}
		return transport.ListenEarly(tlsConfig, config)
	})
	if err != nil {
		if transport != nil {
			_ = transport.Close()
		}
		if conn != nil {
			_ = conn.Close()
		}
		return nil, err
	}
	peer.closeTransport = func() error { return errors.Join(transport.Close(), conn.Close()) }
	return peer, nil
}

// StartPeerServerOnTransport serves on an already-bound QUIC transport. The
// caller owns the transport and its UDP socket; closing this PeerServer leaves
// them available for a subsequent listener without releasing the port.
func StartPeerServerOnTransport(ctx context.Context, transport *quic.Transport, server *Server, members []quepaxa.Member, peerToken, adminToken string) (*PeerServer, error) {
	if transport == nil {
		return nil, fmt.Errorf("peer QUIC transport is required")
	}
	return startPeerServer(ctx, server, members, peerToken, adminToken, nil, transport.ConnContext == nil, transport.ListenEarly)
}

func startPeerServer(ctx context.Context, server *Server, members []quepaxa.Member, peerToken, adminToken string, promotionReady <-chan struct{}, trustStream bool, listen func(*tls.Config, *quic.Config) (*quic.EarlyListener, error)) (*PeerServer, error) {
	alpn, err := peerALPNForProfile(server.expectedPolicy, server.managedProfile)
	if err != nil {
		return nil, err
	}
	local, hasLocal := peerMember(quepaxa.Cluster{Members: members}, server.core.NodeID())
	for _, member := range members {
		if len(members) > 1 && member.PublicKey == (quepaxa.PublicKey{}) {
			return nil, fmt.Errorf("voter public key is required for %q", member.ID)
		}
	}
	if peerToken == "" && len(members) > 1 {
		return nil, fmt.Errorf("peer identity token is required")
	}
	if adminToken != "" && peerToken == adminToken {
		return nil, fmt.Errorf("admin token must differ from the peer identity token")
	}
	if adminToken != "" {
		// A member's pinned key is derived from its private token. An admin token
		// that derives a member key would let a read-only admin client present
		// that member's certificate and pass the voter gate.
		for _, member := range members {
			if member.PublicKey != (quepaxa.PublicKey{}) && subtle.ConstantTimeCompare(member.PublicKey[:], PeerPublicKey(server.cluster, member.ID, adminToken)) == 1 {
				return nil, fmt.Errorf("admin token must differ from the voter token for %q", member.ID)
			}
		}
	}
	certificate, err := peerCertificate(server.cluster, server.core.NodeID(), peerToken)
	if err != nil {
		return nil, err
	}
	// A published local key must match this process's private token. Single-node
	// members may omit both; multi-node members always publish a key.
	if hasLocal && local.PublicKey != (quepaxa.PublicKey{}) {
		if local.PublicKey != quepaxa.PublicKey(PeerPublicKey(server.cluster, server.core.NodeID(), peerToken)) {
			return nil, fmt.Errorf("local peer identity does not match the configured public key for %q", local.ID)
		}
	}
	listener, err := listen(&tls.Config{
		MinVersion: tls.VersionTLS13, NextProtos: []string{alpn}, Certificates: []tls.Certificate{certificate},
		// Voters authenticate with a certificate derived from their private
		// peer token. Requesting (not requiring) it keeps the admin-token
		// read-only sync path working for clients without a peer identity.
		ClientAuth: tls.RequestClientCert,
	}, newPeerQUICConfig(peerIdleTimeout()))
	if err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithCancel(ctx)
	peer := &PeerServer{
		trustStream: trustStream,
		listener:    listener, server: server, members: make(map[quepaxa.NodeID]quepaxa.Member, len(members)), adminToken: adminToken,
		connections: make(chan struct{}, maxPeerConnections), streams: make(chan struct{}, maxPeerStreams), cancel: cancel, promotionReady: promotionReady,
	}
	for _, member := range members {
		peer.members[member.ID] = member
	}
	peer.wg.Add(1)
	go func() { defer peer.wg.Done(); peer.serve(runCtx) }()
	return peer, nil
}

// StartLearnerPeerServer gives an unpromoted learner its own peer-token-bound
// TLS identity. The learner is not admitted as a voter until its core applies
// the reconfiguration, so its certificate cannot authenticate voting RPCs.
func StartLearnerPeerServer(ctx context.Context, addr string, server *Server, voters []quepaxa.Member, peerToken, adminToken string, learner quepaxa.Member) (*PeerServer, error) {
	return StartLearnerPeerServerWithPromotionGate(ctx, addr, server, voters, peerToken, adminToken, learner, nil)
}

// StartLearnerPeerServerWithPromotionGate gates only VerifyPrefix, which is
// the admission proof used to promote this learner. Other peer recovery RPCs
// remain available while managed startup is completing its durable adoption.
func StartLearnerPeerServerWithPromotionGate(ctx context.Context, addr string, server *Server, voters []quepaxa.Member, peerToken, adminToken string, learner quepaxa.Member, promotionReady <-chan struct{}) (*PeerServer, error) {
	if learner.ID == "" {
		return nil, fmt.Errorf("learner ID is required")
	}
	if learner.ID != server.core.NodeID() {
		return nil, fmt.Errorf("learner ID must match the local node")
	}
	for _, voter := range voters {
		if voter.ID == learner.ID {
			return nil, fmt.Errorf("learner is already a voter")
		}
	}
	if peerToken == "" {
		return nil, fmt.Errorf("learner peer identity token is required")
	}
	members := append(append([]quepaxa.Member(nil), voters...), learner)
	// startPeerServer validates that the local public key matches the token.
	return startPeerServerOnAddr(ctx, addr, server, members, peerToken, adminToken, promotionReady)
}

func (s *PeerServer) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		s.closeErr = s.listener.Close()
		s.wg.Wait()
		s.logConnectionCounts("server_closed")
		// Listener.Close leaves established QUIC handlers alive. Explicitly
		// release sockets we own so the next process can bind immediately.
		if s.closeTransport != nil {
			s.closeErr = errors.Join(s.closeErr, s.closeTransport())
		}
	})
	return s.closeErr
}

func (s *PeerServer) Addr() string { return s.listener.Addr().String() }

func (s *PeerServer) diagnosticPhase(phase string, err error) {
	if observe := s.diagnostic.Load(); observe != nil {
		(*observe)(phase, err)
	}
}

func (s *PeerServer) serve(ctx context.Context) {
	for {
		conn, err := s.listener.Accept(ctx)
		s.diagnosticPhase("connection-accept", err)
		if err != nil {
			return
		}
		if s.reserveConnection() {
			s.capLogged.Store(false)
			s.wg.Add(1)
			go func() {
				defer func() { s.releaseConnection(); s.wg.Done() }()
				s.serveConnection(ctx, conn)
			}()
		} else {
			if s.capLogged.CompareAndSwap(false, true) {
				log.Printf("peer connection rejected reason=connection_limit limit=%d", maxPeerConnections)
				s.logConnectionCounts("connection_limit")
			}
			_ = conn.CloseWithError(1, "peer connection limit reached")
		}
	}
}

func (s *PeerServer) serveConnection(ctx context.Context, conn *quic.Conn) {
	defer conn.CloseWithError(0, "shutdown")
	for {
		stream, err := conn.AcceptStream(ctx)
		s.diagnosticPhase("stream-accept", err)
		if err != nil {
			return
		}
		select {
		case s.streams <- struct{}{}:
			s.wg.Add(1)
			go func() {
				defer func() { <-s.streams; s.wg.Done() }()
				s.serveStream(conn, stream)
			}()
		default:
			log.Printf("PEER_SERVER event=stream_rejected reason=capacity limit=%d", maxPeerStreams)
			stream.CancelRead(1)
			stream.CancelWrite(1)
		}
	}
}

func (s *PeerServer) serveStream(conn *quic.Conn, stream *quic.Stream) {
	defer stream.CancelRead(0)
	_ = stream.SetDeadline(time.Now().Add(30 * time.Second))
	response := &peerfb.ResponseT{}
	var learnedSlot quepaxa.Slot
	var learnedSender quepaxa.NodeID
	learned := false
	opName := "unknown"
	handleElapsed := time.Duration(0)
	data, releaseRead, err := readPeerFramePooled(stream)
	if releaseRead != nil {
		defer releaseRead()
	}
	s.diagnosticPhase("request-read", err)
	var certificateKey ed25519.PublicKey
	if err == nil {
		// Voter authorization is bound to the handshake certificate, so a
		// request is never accepted as replayable early data. Checked before
		// decoding so unauthenticated bytes are not materialized.
		state := conn.ConnectionState().TLS
		certificateKey, err = peerCertificateKey(&state)
		s.diagnosticPhase("request-handshake-check", err)
	}
	if err == nil {
		var request *peerfb.RequestT
		request, err = decodePeerRequest(data)
		s.diagnosticPhase("request-decode", err)
		if err == nil {
			opName = request.Operation.String()
			if request.Operation == peerfb.OperationLearned && request.Decision != nil {
				learned = true
				learnedSlot = quepaxa.Slot(request.Decision.Slot)
				learnedSender = quepaxa.NodeID(request.SenderId)
				if localtesthooks.Enabled {
					localtesthooks.Hit(fmt.Sprintf("network:learned:phase=received:node=%s:sender=%s:slot=%d", s.server.core.NodeID(), learnedSender, learnedSlot))
				}
			}
			ctx := stream.Context()
			if request.Operation == peerfb.OperationPrepareCheckpoint || request.Operation == peerfb.OperationPreVerifyCheckpoint {
				prepareTimeout := checkpointPrepareTimeout()
				_ = stream.SetDeadline(time.Now().Add(prepareTimeout))
				var cancelRPC context.CancelFunc
				ctx, cancelRPC = context.WithTimeout(ctx, prepareTimeout)
				defer cancelRPC()
			} else if request.Operation == peerfb.OperationRecord {
				var cancelRPC context.CancelFunc
				ctx, cancelRPC = context.WithTimeout(ctx, 30*time.Second)
				defer cancelRPC()
			}
			if learned && s.trustStream {
				ctx = safeapply.QUICStream(stream)
			}
			handleStarted := time.Now()
			response, err = s.handle(ctx, certificateKey, request)
			handleElapsed = time.Since(handleStarted)
			if handleElapsed >= 5*time.Second {
				log.Printf("PEER_SERVER event=slow_handler op=%s elapsed=%s err=%v", opName, handleElapsed, err)
			}
			if learned && localtesthooks.Enabled {
				message := ""
				if err != nil {
					message = err.Error()
				}
				localtesthooks.Hit(fmt.Sprintf("network:learned:phase=handler-result:node=%s:sender=%s:slot=%d:error=%q", s.server.core.NodeID(), learnedSender, learnedSlot, message))
			}
		}
	}
	if err != nil {
		response = &peerfb.ResponseT{Error: err.Error()}
		switch {
		case errors.Is(err, quepaxa.ErrQuorumUnavailable):
			response.ErrorCode = peerErrorQuorum
		case errors.Is(err, quepaxa.ErrCompacted):
			response.ErrorCode = peerErrorCompacted
		case errors.Is(err, ErrNotReady), errors.Is(err, ErrOverloaded):
			response.ErrorCode = peerErrorRetryable
		case errors.Is(err, errPeerConfigurationLag):
			response.ErrorCode = peerErrorConfigurationLag
		case errors.Is(err, errPeerValueMissing):
			response.ErrorCode = peerErrorValueMissing
		}
	}
	writeErr := packPeerResponseFrameWith(response, 512, func(frame []byte) error {
		return writeFramedPeerMessage(stream, frame)
	})
	s.diagnosticPhase("response-write", writeErr)
	if writeErr != nil {
		if handleElapsed >= 5*time.Second || !isRemotePeerStreamCancel(writeErr) {
			log.Printf("PEER_SERVER event=response_write_failed op=%s handle_elapsed=%s err=%v", opName, handleElapsed, writeErr)
		}
		stream.CancelWrite(1)
		return
	}
	if learned && localtesthooks.Enabled {
		localtesthooks.Hit(fmt.Sprintf("network:learned:phase=response-written:node=%s:sender=%s:slot=%d", s.server.core.NodeID(), learnedSender, learnedSlot))
	}
	closeErr := stream.Close()
	s.diagnosticPhase("response-close", closeErr)
}

func isRemotePeerStreamCancel(err error) bool {
	var streamErr *quic.StreamError
	return errors.As(err, &streamErr) && streamErr.Remote
}

func peerMember(config quepaxa.Cluster, id quepaxa.NodeID) (quepaxa.Member, bool) {
	for i := len(config.Members) - 1; i >= 0; i-- {
		if config.Members[i].ID == id {
			return config.Members[i], true
		}
	}
	return quepaxa.Member{}, false
}

// peerCertificateKey returns the Ed25519 public key of the certificate the
// client presented during the TLS handshake. A client without a client
// certificate yields nil and can only authenticate as a non-voter.
func peerCertificateKey(state *tls.ConnectionState) (ed25519.PublicKey, error) {
	if !state.HandshakeComplete {
		return nil, errors.New("peer authentication requires a completed TLS handshake")
	}
	certificates := state.PeerCertificates
	if len(certificates) != 1 {
		return nil, nil
	}
	key, _ := certificates[0].PublicKey.(ed25519.PublicKey)
	return key, nil
}

// handle serves one authenticated request. certificateKey is the Ed25519 key
// of the certificate the client proved possession of during the TLS
// handshake; nil means the client presented no peer identity and may only use
// the cluster admin token for read-only learner operations.
func (s *PeerServer) handle(ctx context.Context, certificateKey ed25519.PublicKey, request *peerfb.RequestT) (*peerfb.ResponseT, error) {
	config, err := s.configurationFor(request)
	mismatch := err != nil || request.ClusterId != string(s.server.cluster) || request.ConfigId != uint64(config.ConfigID)
	authenticatedCurrent := false
	currentConfig := uint(0)
	if mismatch && request.ClusterId == string(s.server.cluster) && certificateKey != nil {
		current := s.server.core.CurrentCluster()
		currentConfig = current.ConfigID
		member, known := peerMember(current, quepaxa.NodeID(request.SenderId))
		authenticatedCurrent = known && subtle.ConstantTimeCompare(certificateKey, member.PublicKey[:]) == 1
		if authenticatedCurrent && s.server.core.RecoverFrozenMembership(ctx) {
			config, err = s.configurationFor(request)
		}
	}
	if err != nil || request.ClusterId != string(s.server.cluster) || request.ConfigId != uint64(config.ConfigID) {
		if request.Operation == peerfb.OperationReadIndex {
			log.Printf("read-index peer refused reason=identity node_hash=%x sender_hash=%x requested_config=%d current_config=%d", sha256.Sum256([]byte(s.server.core.NodeID())), sha256.Sum256([]byte(request.SenderId)), request.ConfigId, s.server.core.ConfigID())
		}
		if request.Operation == peerfb.OperationReadIndex && authenticatedCurrent && request.ConfigId > uint64(currentConfig) {
			return nil, errPeerConfigurationLag
		}
		return nil, fmt.Errorf("cluster identity mismatch")
	}
	historical, historicalOK := peerMember(config, quepaxa.NodeID(request.SenderId))
	current := s.server.core.CurrentCluster()
	active, activeOK := peerMember(current, quepaxa.NodeID(request.SenderId))
	// A historical envelope does not keep a removed voter authorized after the
	// boundary. Existing voters must present the certificate key that the
	// historical and the active configuration both pin.
	voter := historicalOK && activeOK && certificateKey != nil &&
		subtle.ConstantTimeCompare(certificateKey, historical.PublicKey[:]) == 1 &&
		subtle.ConstantTimeCompare(certificateKey, active.PublicKey[:]) == 1
	// Non-voting clients never participate in a ReadIndex round themselves.
	admin := s.adminToken != "" && subtle.ConstantTimeCompare([]byte(request.AdminToken), []byte(s.adminToken)) == 1
	if request.Operation == peerfb.OperationLearnerReadFence {
		if !admin || certificateKey != nil || activeOK || historicalOK || request.SenderId == "" {
			return nil, fmt.Errorf("peer authentication failed")
		}
		return s.learnerReadFence(ctx, request, current)
	}
	if !voter && !(admin && request.Operation == peerfb.OperationSync) {
		if request.Operation == peerfb.OperationReadIndex {
			log.Printf("read-index peer refused reason=authentication node_hash=%x sender_hash=%x requested_config=%d current_config=%d", sha256.Sum256([]byte(s.server.core.NodeID())), sha256.Sum256([]byte(request.SenderId)), request.ConfigId, s.server.core.ConfigID())
		}
		return nil, fmt.Errorf("peer authentication failed")
	}
	switch request.Operation {
	case peerfb.OperationRecord:
		if s.promotionReady != nil {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-s.promotionReady:
			}
		}
		if request.Record == nil {
			return nil, fmt.Errorf("record is required")
		}
		proposal, err := proposalFromWire(request.Record.Proposal)
		if err != nil {
			return nil, err
		}
		if len(proposal.Value) != 0 {
			if err := s.server.validateExecutionPolicy(proposal.Value); err != nil {
				return nil, err
			}
		}
		if len(request.Hash) != 0 && len(request.Hash) != sha256.Size {
			return nil, fmt.Errorf("invalid reconfiguration ID")
		}
		record := quepaxa.RecordRequest{Slot: quepaxa.Slot(request.Record.Slot), Step: quepaxa.Step(request.Record.Step), ConfigID: uint(request.ConfigId), Proposal: proposal}
		copy(record.ReconfigurationID[:], request.Hash)
		if through := s.server.core.RecordCatchUpThrough(record); through > s.server.core.Tip() {
			source := quepaxa.NodeID(request.SenderId)
			if s.server.transport == nil || source == s.server.core.NodeID() {
				return nil, fmt.Errorf("record prefix is unavailable")
			}
			if err := s.server.catchUpFrom(ctx, source, through, false); err != nil {
				return nil, err
			}
		}
		if localtesthooks.Enabled {
			localtesthooks.Hit(fmt.Sprintf("network:record:phase=before:node=%s:sender=%s:slot=%d:hash=%x", s.server.core.NodeID(), request.SenderId, record.Slot, record.Proposal.Hash))
		}
		summary, err := s.server.core.Record(ctx, record)
		if err != nil {
			return nil, err
		}
		return &peerfb.ResponseT{Summary: summaryToWire(summary)}, nil
	case peerfb.OperationLearned:
		if !s.server.readyToLearn() {
			return nil, ErrNotReady
		}
		decision, err := decisionFromWire(request.Decision)
		if err != nil {
			return nil, err
		}
		if len(decision.Proposal.Value) == 0 {
			val, ok := s.server.core.HydrateLocalValue(decision.Proposal.Hash)
			if !ok {
				return nil, errPeerValueMissing
			}
			decision.Proposal.Value = val
		}
		if len(decision.Proposal.Value) != 0 {
			if err := s.server.validateExecutionPolicy(decision.Proposal.Value); err != nil {
				return nil, err
			}
		}
		reconfig, controlErr := quepaxa.DecodeReconfiguration(decision.Proposal.Value)
		if reconfig && localtesthooks.Enabled {
			localtesthooks.Hit(fmt.Sprintf("network:learned-control:phase=received:node=%s:sender=%s:slot=%d", s.server.core.NodeID(), request.SenderId, decision.Slot))
		}
		if controlErr != nil {
			return nil, controlErr
		} else if reconfig && decision.Slot > 1 {
			if localtesthooks.Enabled {
				localtesthooks.Hit(fmt.Sprintf("network:learned-control:phase=catchup-start:node=%s:sender=%s:slot=%d", s.server.core.NodeID(), request.SenderId, decision.Slot))
			}
			if s.server.core.Tip() < decision.Slot-1 {
				if s.server.transport == nil {
					if localtesthooks.Enabled {
						localtesthooks.Hit(fmt.Sprintf("network:learned-control:phase=catchup-failed:node=%s:sender=%s:slot=%d:error=%q", s.server.core.NodeID(), request.SenderId, decision.Slot, "transport unavailable"))
					}
					return nil, fmt.Errorf("reconfiguration control prefix is unavailable")
				}
				if err := s.server.catchUpFrom(ctx, quepaxa.NodeID(request.SenderId), decision.Slot-1, true); err != nil {
					if localtesthooks.Enabled {
						localtesthooks.Hit(fmt.Sprintf("network:learned-control:phase=catchup-failed:node=%s:sender=%s:slot=%d:error=%q", s.server.core.NodeID(), request.SenderId, decision.Slot, err.Error()))
					}
					return nil, err
				}
			}
			if err := s.server.core.WaitTip(ctx, decision.Slot-1); err != nil {
				if localtesthooks.Enabled {
					localtesthooks.Hit(fmt.Sprintf("network:learned-control:phase=catchup-failed:node=%s:sender=%s:slot=%d:error=%q", s.server.core.NodeID(), request.SenderId, decision.Slot, err.Error()))
				}
				return nil, err
			}
			if localtesthooks.Enabled {
				localtesthooks.Hit(fmt.Sprintf("network:learned-control:phase=catchup-complete:node=%s:sender=%s:slot=%d", s.server.core.NodeID(), request.SenderId, decision.Slot))
			}
		}
		_, checkpoint, checkpointErr := quepaxa.DecodeCheckpointSeal(decision.Proposal.Value)
		if checkpointErr != nil {
			return nil, checkpointErr
		}
		control := reconfig || checkpoint
		if !control && s.server.isAsyncLearnedApply() {
			if localtesthooks.Enabled {
				localtesthooks.Hit(fmt.Sprintf("network:learned:phase=accept-start:node=%s:sender=%s:slot=%d", s.server.core.NodeID(), request.SenderId, decision.Slot))
			}
			if err := s.server.core.AcceptDecisionHint(decision); err != nil {
				if localtesthooks.Enabled {
					localtesthooks.Hit(fmt.Sprintf("network:learned:phase=accept-failed:node=%s:sender=%s:slot=%d:error=%q", s.server.core.NodeID(), request.SenderId, decision.Slot, err.Error()))
				}
				return nil, err
			}
			if localtesthooks.Enabled {
				localtesthooks.Hit(fmt.Sprintf("network:learned:phase=accept-complete:node=%s:sender=%s:slot=%d", s.server.core.NodeID(), request.SenderId, decision.Slot))
			}
			if s.server.core.Tip() < decision.Slot {
				if err := s.server.core.WaitTip(ctx, decision.Slot); err != nil {
					return nil, err
				}
			}
			s.server.triggerAsyncApply(decision.Slot)
			return &peerfb.ResponseT{}, nil
		}
		if localtesthooks.Enabled {
			localtesthooks.Hit(fmt.Sprintf("network:learned:phase=accept-start:node=%s:sender=%s:slot=%d", s.server.core.NodeID(), request.SenderId, decision.Slot))
		}
		if decisionHasRecorder(decision, s.server.core.NodeID()) {
			err = s.server.core.AcceptDecisionHint(decision)
		} else {
			err = s.server.core.AcceptDecision(decision)
		}
		if err != nil {
			if localtesthooks.Enabled {
				localtesthooks.Hit(fmt.Sprintf("network:learned:phase=accept-failed:node=%s:sender=%s:slot=%d:error=%q", s.server.core.NodeID(), request.SenderId, decision.Slot, err.Error()))
			}
			return nil, err
		}
		if localtesthooks.Enabled {
			localtesthooks.Hit(fmt.Sprintf("network:learned:phase=accept-complete:node=%s:sender=%s:slot=%d", s.server.core.NodeID(), request.SenderId, decision.Slot))
			localtesthooks.Hit(fmt.Sprintf("network:learned:phase=apply-start:node=%s:sender=%s:slot=%d", s.server.core.NodeID(), request.SenderId, decision.Slot))
		}
		if err := s.server.applyDecisions(ctx, decision.Slot); err != nil {
			if localtesthooks.Enabled {
				localtesthooks.Hit(fmt.Sprintf("network:learned:phase=apply-failed:node=%s:sender=%s:slot=%d:error=%q", s.server.core.NodeID(), request.SenderId, decision.Slot, err.Error()))
			}
			return nil, err
		}
		if localtesthooks.Enabled {
			localtesthooks.Hit(fmt.Sprintf("network:learned:phase=apply-complete:node=%s:sender=%s:slot=%d", s.server.core.NodeID(), request.SenderId, decision.Slot))
		}
		return &peerfb.ResponseT{}, nil
	case peerfb.OperationSync:
		if request.From == 0 || request.Limit == 0 || request.Limit > 128 {
			return nil, fmt.Errorf("invalid decisions range")
		}
		decisions, tip, err := s.server.core.DecisionsFrom(quepaxa.Slot(request.From), int(request.Limit))
		if err != nil {
			return nil, err
		}
		response := &peerfb.ResponseT{ClusterId: string(s.server.cluster), ProposerId: string(s.server.core.NodeID()), ConfigId: request.ConfigId, Tip: uint64(tip)}
		wireDecisions := make([]*peerfb.DecidedValueT, len(decisions))
		for i := range decisions {
			wireDecisions[i] = decidedToWire(decisions[i])
		}
		fit := len(wireDecisions)
		if fit > 0 {
			// Fast path: most catch-up pages fit in a single frame. Try the full
			// page once before falling back to binary search (avoids 7x encodes).
			response.Decisions = wireDecisions
			if len(encodePeerResponse(response)) > maxPeerFrame {
				low, high := 1, len(wireDecisions)-1
				fit = 0
				for low <= high {
					mid := low + (high-low)/2
					response.Decisions = wireDecisions[:mid]
					if len(encodePeerResponse(response)) <= maxPeerFrame {
						fit = mid
						low = mid + 1
					} else {
						high = mid - 1
					}
				}
			}
		}
		if len(wireDecisions) > 0 && fit == 0 {
			return nil, fmt.Errorf("decision %d exceeds peer frame limit", decisions[0].Slot)
		}
		response.Decisions = wireDecisions[:fit]
		return response, nil
	case peerfb.OperationReadIndex:
		if err := s.server.core.AwaitReadIndexParticipation(ctx); err != nil {
			_, frozen := s.server.core.PendingReconfiguration()
			log.Printf("read-index peer refused reason=participation node_hash=%x sender_hash=%x requested_config=%d current_config=%d voter=%t frozen=%t", sha256.Sum256([]byte(s.server.core.NodeID())), sha256.Sum256([]byte(request.SenderId)), request.ConfigId, s.server.core.ConfigID(), s.server.core.IsVoter(), frozen)
			return nil, err
		}
		if !s.server.Ready() {
			log.Printf("read-index peer refused reason=readiness node_hash=%x sender_hash=%x requested_config=%d current_config=%d voter=%t ready=false tip=%d", sha256.Sum256([]byte(s.server.core.NodeID())), sha256.Sum256([]byte(request.SenderId)), request.ConfigId, s.server.core.ConfigID(), s.server.core.IsVoter(), s.server.core.Tip())
			return nil, ErrNotReady
		}
		return &peerfb.ResponseT{ClusterId: string(s.server.cluster), ProposerId: string(s.server.core.NodeID()), ConfigId: uint64(s.server.core.ConfigID()), Tip: uint64(s.server.core.Tip())}, nil
	case peerfb.OperationStageValue:
		if err := s.server.validateExecutionPolicy(request.Value); err != nil {
			return nil, err
		}
		if len(request.Hash) != sha256.Size {
			return nil, fmt.Errorf("invalid value hash")
		}
		var hash quepaxa.ValueHash
		copy(hash[:], request.Hash)
		s.diagnosticPhase("stage-value-enter", nil)
		err := s.server.core.StageValue(hash, request.Value)
		s.diagnosticPhase("stage-value-return", err)
		if err != nil {
			return nil, err
		}
		return &peerfb.ResponseT{}, nil
	case peerfb.OperationFetchValue:
		if len(request.Hash) != sha256.Size {
			return nil, fmt.Errorf("invalid value hash")
		}
		var hash quepaxa.ValueHash
		copy(hash[:], request.Hash)
		value, ok := s.server.core.Value(hash)
		if !ok {
			return nil, fmt.Errorf("value is unavailable")
		}
		return &peerfb.ResponseT{Value: value}, nil
	case peerfb.OperationFetchDiskCheckpoint:
		value, err := s.server.fetchDiskCheckpoint(ctx, quepaxa.NodeID(request.SenderId), request.Value)
		if err != nil {
			return nil, err
		}
		return &peerfb.ResponseT{ClusterId: string(s.server.cluster), ConfigId: request.ConfigId, ProposerId: string(s.server.core.NodeID()), Value: value}, nil
	case peerfb.OperationVerifyPrefix:
		if s.promotionReady != nil {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-s.promotionReady:
			}
		}
		if request.From == 0 || len(request.Hash) != sha256.Size || len(request.Value) != sha256.Size {
			return nil, fmt.Errorf("invalid durable-prefix request")
		}
		if !matchesWALIdentity(s.server.core.WALIdentity(), request.Value) {
			return nil, fmt.Errorf("learner WAL identity mismatch")
		}
		// The authenticated voter supplies a certified prefix; learner admission
		// must not depend on a background poll racing the terminal proposal.
		if s.server.core.Tip() < quepaxa.Slot(request.From) && s.server.transport == nil {
			return nil, fmt.Errorf("learner prefix source is unavailable")
		}
		if err := s.server.catchUpFrom(ctx, quepaxa.NodeID(request.SenderId), quepaxa.Slot(request.From), true); err != nil {
			return nil, err
		}
		var expected quepaxa.ValueHash
		copy(expected[:], request.Hash)
		actual, err := s.server.core.DurablePrefix(quepaxa.Slot(request.From))
		if err != nil {
			return nil, err
		}
		if actual != expected {
			return nil, fmt.Errorf("durable prefix mismatch")
		}
		return &peerfb.ResponseT{ClusterId: string(s.server.cluster), ProposerId: string(s.server.core.NodeID()), ConfigId: request.ConfigId, Tip: request.From}, nil
	case peerfb.OperationPrepareCheckpoint:
		var digest [sha256.Size]byte
		if len(request.Hash) != 0 {
			digest = sha256.Sum256(request.Value)
			if subtle.ConstantTimeCompare(request.Hash, digest[:]) != 1 {
				return nil, fmt.Errorf("invalid checkpoint preparation digest")
			}
		}
		seal, checkpoint, err := quepaxa.DecodeCheckpointSeal(request.Value)
		if err != nil || !checkpoint {
			if err == nil {
				err = fmt.Errorf("checkpoint seal is required")
			}
			return nil, err
		}
		if len(request.Hash) == 0 {
			if err := s.server.prepareCheckpoint(ctx, quepaxa.NodeID(request.SenderId), seal); err != nil {
				return nil, err
			}
			return &peerfb.ResponseT{}, nil
		}
		// Core.PrepareCheckpoint alone only records the marker. A disk
		// acknowledgement must come from an explicit snapshot validator.
		s.server.proposeMu.Lock()
		prepare := s.server.checkpointPrepare
		s.server.proposeMu.Unlock()
		if prepare == nil {
			return nil, fmt.Errorf("checkpoint snapshot preparation disabled")
		}
		if err := prepare(ctx, quepaxa.NodeID(request.SenderId), seal); err != nil {
			return nil, err
		}
		return &peerfb.ResponseT{ClusterId: string(s.server.cluster), ConfigId: request.ConfigId, ProposerId: string(s.server.core.NodeID()), Value: digest[:]}, nil
	case peerfb.OperationEphemeral:
		topic, payload, err := decodeEphemeralFrame(request.Value)
		if err != nil {
			return nil, err
		}
		s.server.ephemeral.deliver(topic, payload)
		return &peerfb.ResponseT{}, nil
	case peerfb.OperationPreVerifyCheckpoint:
		seal, checkpoint, err := quepaxa.DecodeCheckpointSeal(request.Value)
		if err != nil || !checkpoint {
			if err == nil {
				err = fmt.Errorf("checkpoint seal is required")
			}
			return nil, err
		}
		s.server.proposeMu.Lock()
		preVerify := s.server.checkpointPreVerify
		s.server.proposeMu.Unlock()
		if preVerify == nil {
			return nil, fmt.Errorf("checkpoint pre-verification disabled")
		}
		if err := preVerify(ctx, seal); err != nil {
			return nil, err
		}
		return &peerfb.ResponseT{}, nil
	default:
		return nil, fmt.Errorf("unknown peer operation %d", request.Operation)
	}
}

func (s *PeerServer) configurationFor(request *peerfb.RequestT) (quepaxa.Cluster, error) {
	switch request.Operation {
	case peerfb.OperationRecord:
		if request.Record != nil {
			return s.server.core.ClusterForSlot(quepaxa.Slot(request.Record.Slot)), nil
		}
	case peerfb.OperationLearned:
		if request.Decision != nil {
			return s.server.core.ClusterForSlot(quepaxa.Slot(request.Decision.Slot)), nil
		}
	case peerfb.OperationSync:
		current := s.server.core.CurrentCluster()
		if request.ConfigId == uint64(current.ConfigID) {
			return current, nil
		}
		if request.From != 0 {
			return s.server.core.ClusterForSlot(quepaxa.Slot(request.From)), nil
		}
	case peerfb.OperationPrepareCheckpoint:
		seal, checkpoint, err := quepaxa.DecodeCheckpointSeal(request.Value)
		if err != nil {
			return quepaxa.Cluster{}, err
		}
		if checkpoint {
			return s.server.core.ClusterForSlot(seal.Index + 1), nil
		}
	}
	return s.server.core.CurrentCluster(), nil
}

// PeerPublicKey derives the pinned public identity a peer token grants to one
// node. Callers use it to publish a public member without ever replicating the
// secret that owns the key.
func PeerPublicKey(clusterID types.ClusterID, nodeID quepaxa.NodeID, token string) ed25519.PublicKey {
	return peerPrivateKey(clusterID, nodeID, token).Public().(ed25519.PublicKey)
}

func peerPrivateKey(clusterID types.ClusterID, nodeID quepaxa.NodeID, token string) ed25519.PrivateKey {
	mac := hmac.New(sha256.New, []byte(token))
	mac.Write([]byte("rhiza-peer-certificate\x00"))
	mac.Write([]byte(clusterID))
	mac.Write([]byte{0})
	mac.Write([]byte(nodeID))
	return ed25519.NewKeyFromSeed(mac.Sum(nil))
}

func peerCertificate(clusterID types.ClusterID, nodeID quepaxa.NodeID, token string) (tls.Certificate, error) {
	privateKey := peerPrivateKey(clusterID, nodeID, token)
	publicKey := privateKey.Public().(ed25519.PublicKey)
	serialHash := sha256.Sum256(publicKey)
	serial := new(big.Int).SetBytes(serialHash[:20])
	template := &x509.Certificate{
		SerialNumber: serial, Subject: pkix.Name{CommonName: string(nodeID)}, DNSNames: []string{string(nodeID)},
		NotBefore: time.Unix(0, 0), NotAfter: time.Date(2125, 1, 1, 0, 0, 0, 0, time.UTC),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, publicKey, privateKey)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: privateKey}, nil
}
