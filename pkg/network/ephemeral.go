package network

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mrchypark/rhiza/pkg/network/peerfb"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

const (
	// MaxEphemeralTopicBytes bounds ephemeral pub/sub topic names.
	MaxEphemeralTopicBytes = 256
	// MaxEphemeralPayloadBytes bounds ephemeral pub/sub payloads (64 KiB).
	MaxEphemeralPayloadBytes = 64 << 10

	ephemeralSubscriberLimit = 256
	ephemeralQueueDepth      = 64
	ephemeralPeerTimeout     = 2 * time.Second
)

var (
	errEphemeralClosed = errors.New("ephemeral hub is closed")
	errEphemeralLimit  = errors.New("ephemeral subscriber limit reached")
)

type ephemeralSubscription struct {
	topic string
	ch    chan []byte
}

type ephemeralHub struct {
	mu     sync.Mutex
	closed bool
	nextID uint64
	subs   map[uint64]ephemeralSubscription
	drops  atomic.Uint64
}

func (h *ephemeralHub) subscribe(topic string) (<-chan []byte, func(), error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, nil, errEphemeralClosed
	}
	if len(h.subs) >= ephemeralSubscriberLimit {
		return nil, nil, errEphemeralLimit
	}
	if h.subs == nil {
		h.subs = make(map[uint64]ephemeralSubscription)
	}
	id := h.nextID
	h.nextID++
	ch := make(chan []byte, ephemeralQueueDepth)
	h.subs[id] = ephemeralSubscription{topic: topic, ch: ch}
	return ch, func() {
		h.mu.Lock()
		delete(h.subs, id)
		h.mu.Unlock()
	}, nil
}

func (h *ephemeralHub) deliver(topic string, payload []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || len(h.subs) == 0 {
		return
	}
	for _, sub := range h.subs {
		if sub.topic != topic {
			continue
		}
		copyPayload := make([]byte, len(payload))
		copy(copyPayload, payload)
		select {
		case sub.ch <- copyPayload:
		default:
			h.drops.Add(1)
		}
	}
}

func (h *ephemeralHub) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	h.closed = true
	for id, sub := range h.subs {
		close(sub.ch)
		delete(h.subs, id)
	}
}

func encodeEphemeralFrame(topic string, payload []byte) ([]byte, error) {
	if topic == "" || len(topic) > MaxEphemeralTopicBytes {
		return nil, ErrInvalidRequest
	}
	if len(payload) > MaxEphemeralPayloadBytes {
		return nil, ErrInvalidRequest
	}
	buf := make([]byte, 2+len(topic)+len(payload))
	binary.BigEndian.PutUint16(buf[:2], uint16(len(topic)))
	copy(buf[2:2+len(topic)], topic)
	copy(buf[2+len(topic):], payload)
	return buf, nil
}

func decodeEphemeralFrame(raw []byte) (string, []byte, error) {
	if len(raw) < 2 {
		return "", nil, fmt.Errorf("invalid ephemeral frame")
	}
	topicLen := int(binary.BigEndian.Uint16(raw[:2]))
	if topicLen == 0 || topicLen > MaxEphemeralTopicBytes || 2+topicLen > len(raw) {
		return "", nil, fmt.Errorf("invalid ephemeral topic")
	}
	payload := raw[2+topicLen:]
	if len(payload) > MaxEphemeralPayloadBytes {
		return "", nil, fmt.Errorf("ephemeral payload exceeds limit")
	}
	topic := string(raw[2 : 2+topicLen])
	cloned := make([]byte, len(payload))
	copy(cloned, payload)
	return topic, cloned, nil
}

// BroadcastEphemeral performs a best-effort parallel fan-out of an ephemeral
// topic/payload message to all other active peers over the existing QUIC pool.
// It never writes to QLog, consensus, SQLite, or object storage.
func (t *Transport) BroadcastEphemeral(ctx context.Context, topic string, payload []byte) error {
	frame, err := encodeEphemeralFrame(topic, payload)
	if err != nil {
		return err
	}
	active, err := t.transportFor(t.currentCluster())
	if err != nil {
		return nil
	}
	targets := make([]quepaxa.NodeID, 0, len(active.members))
	for id := range active.members {
		if id != active.localID {
			targets = append(targets, id)
		}
	}
	if len(targets) == 0 {
		return nil
	}
	var wg sync.WaitGroup
	for _, peerID := range targets {
		wg.Add(1)
		go func(to quepaxa.NodeID) {
			defer wg.Done()
			peerCtx, cancel := context.WithTimeout(ctx, ephemeralPeerTimeout)
			defer cancel()
			req := active.request(peerfb.OperationEphemeral)
			req.Value = frame
			_, _ = active.callContext(peerCtx, to, req)
		}(peerID)
	}
	wg.Wait()
	return nil
}

// EphemeralSubscribe subscribes to best-effort, non-replicated messages on a
// topic delivered locally or received from peers over QUIC.
func (s *Server) EphemeralSubscribe(topic string) (<-chan []byte, func(), error) {
	if s.localFailure() != nil {
		return nil, nil, ErrNotReady
	}
	if topic == "" || len(topic) > MaxEphemeralTopicBytes {
		return nil, nil, ErrInvalidRequest
	}
	ch, cancel, err := s.ephemeral.subscribe(topic)
	if err != nil {
		if errors.Is(err, errEphemeralClosed) {
			return nil, nil, ErrNotReady
		}
		return nil, nil, fmt.Errorf("%w: %v", ErrOverloaded, err)
	}
	return ch, cancel, nil
}

// EphemeralPublish delivers an ephemeral message to local subscribers and
// broadcasts it best-effort to all active peers over the existing QUIC pool
// without consensus or object-store traffic.
func (s *Server) EphemeralPublish(ctx context.Context, topic string, payload []byte) error {
	if s.localFailure() != nil {
		return ErrNotReady
	}
	s.proposeMu.Lock()
	closing := s.closing
	s.proposeMu.Unlock()
	if closing {
		return ErrNotReady
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if topic == "" || len(topic) > MaxEphemeralTopicBytes || len(payload) > MaxEphemeralPayloadBytes {
		return ErrInvalidRequest
	}
	cloned := make([]byte, len(payload))
	copy(cloned, payload)
	s.ephemeral.deliver(topic, cloned)
	if s.transport != nil {
		return s.transport.BroadcastEphemeral(ctx, topic, cloned)
	}
	return nil
}

// EphemeralDrops reports ephemeral messages dropped due to full subscriber buffers.
func (s *Server) EphemeralDrops() uint64 {
	return s.ephemeral.drops.Load()
}
