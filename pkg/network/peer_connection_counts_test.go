package network

import (
	"sync"
	"testing"
)

func TestPeerConnectionReservationCountsAndRecovery(t *testing.T) {
	s := &PeerServer{connections: make(chan struct{}, maxPeerConnections)}
	for range maxPeerConnections {
		if !s.reserveConnection() {
			t.Fatal("capacity rejected before limit")
		}
	}
	if s.reserveConnection() {
		t.Fatal("capacity exceeded")
	}
	if s.activeConnections.Load() != maxPeerConnections || s.peakConnections.Load() != maxPeerConnections || s.accepted.Load() != maxPeerConnections || s.rejectedConnections.Load() != 1 {
		t.Fatal("incorrect full-capacity counters")
	}
	for range maxPeerConnections {
		s.releaseConnection()
	}
	if len(s.connections) != 0 || s.activeConnections.Load() != 0 || s.closedConnections.Load() != maxPeerConnections {
		t.Fatal("released connections retained reservations")
	}
	if !s.reserveConnection() {
		t.Fatal("released capacity was not reusable")
	}
	s.releaseConnection()
	if s.accepted.Load() != s.closedConnections.Load() || s.activeConnections.Load() != 0 {
		t.Fatal("quiescent reservation accounting differs")
	}
}

func TestPeerConnectionReservationConcurrentAccounting(t *testing.T) {
	s := &PeerServer{connections: make(chan struct{}, maxPeerConnections)}
	var workers sync.WaitGroup
	for range 80 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for range 100 {
				if s.reserveConnection() {
					s.releaseConnection()
				}
			}
		}()
	}
	workers.Wait()
	if s.activeConnections.Load() != 0 || len(s.connections) != 0 || s.accepted.Load() != s.closedConnections.Load() || s.peakConnections.Load() > maxPeerConnections || s.accepted.Load()+s.rejectedConnections.Load() != 8000 {
		t.Fatal("concurrent reservations leaked or exceeded the limit")
	}
}
