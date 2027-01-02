package network

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestConfigureTuningConcurrentAccessRaceFree(t *testing.T) {
	t.Cleanup(func() {
		_ = ConfigureTuning(Tuning{
			PeerRPCTimeout:           defaultPeerRPCTimeout,
			PeerIdleTimeout:          defaultPeerIdleTimeout,
			CheckpointPrepareTimeout: defaultCheckpointPrepareTimeout,
			RecoveryStatusTimeout:    defaultRecoveryStatusTimeout,
			RecoveryArchiveTimeout:   defaultRecoveryArchiveTimeout,
			MaxRequestBodyBytes:      MaxRequestBodyBytes,
		})
	})

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := range 50 {
				if (i+j)%2 == 0 {
					_ = ConfigureTuning(Tuning{
						PeerRPCTimeout:           time.Duration(2+j%3) * time.Second,
						PeerIdleTimeout:          time.Duration(20+j%5) * time.Second,
						CheckpointPrepareTimeout: time.Duration(60+j%10) * time.Second,
						RecoveryStatusTimeout:    time.Duration(1+j%3) * time.Second,
						RecoveryArchiveTimeout:   time.Duration(15+j%5) * time.Second,
						MaxRequestBodyBytes:      int64(4096 + j*16),
					})
				} else {
					_ = peerRPCTimeout()
					_ = peerIdleTimeout()
					_ = checkpointPrepareTimeout()
					_ = recoveryStatusTimeout()
					_ = recoveryArchiveTimeout()
					_ = maxRequestBodyBytes()
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestTransportEmptyAndNonLocalMembersDoNotPanicOrGrantLocalQuorum(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	empty := &Transport{
		localID: "n1",
		members: map[quepaxa.NodeID]quepaxa.Member{},
		dynamic: map[uint]*Transport{},
	}
	if err := empty.prepareCheckpoint(ctx, quepaxa.CheckpointSeal{Index: 1}, checkpointOrdinary); err == nil {
		t.Fatal("expected prepareCheckpoint error on empty member set")
	}
	if err := empty.SendDecision(ctx, quepaxa.Decision{Slot: 1}); !errors.Is(err, quepaxa.ErrQuorumUnavailable) {
		t.Fatalf("empty SendDecision err=%v, want ErrQuorumUnavailable", err)
	}
	if err := empty.sendFreezeDecision(ctx, quepaxa.Decision{Slot: 1}); !errors.Is(err, quepaxa.ErrQuorumUnavailable) {
		t.Fatalf("empty sendFreezeDecision err=%v, want ErrQuorumUnavailable", err)
	}

	// Non-local initiator: localID "observer" is absent from 1-member set {"n1"}.
	nonLocal := NewTransport("cluster", "observer", &quepaxa.Cluster{
		ConfigID: 1,
		Members:  []quepaxa.Member{{ID: "n1", PeerURL: "127.0.0.1:1"}},
	}, "peer-token-0123456789")
	t.Cleanup(func() { _ = nonLocal.Close() })
	if err := nonLocal.prepareCheckpoint(ctx, quepaxa.CheckpointSeal{Index: 1}, checkpointOrdinary); err == nil {
		t.Fatal("expected prepareCheckpoint to reject non-voter initiator")
	}
	// Must fail because remote peer cannot be reached (must NOT credit local self-ACK).
	if err := nonLocal.SendDecision(ctx, quepaxa.Decision{Slot: 1}); err == nil {
		t.Fatal("non-local SendDecision unexpectedly succeeded without remote ack")
	}
	if err := nonLocal.sendFreezeDecision(ctx, quepaxa.Decision{Slot: 1}); err == nil {
		t.Fatal("non-local sendFreezeDecision unexpectedly succeeded without remote ack")
	}
}

func TestBroadcastEphemeralUsesCurrentTransport(t *testing.T) {
	tr := &Transport{
		localID: "n1",
		members: map[quepaxa.NodeID]quepaxa.Member{"n1": {ID: "n1"}},
		dynamic: map[uint]*Transport{},
	}
	if err := tr.BroadcastEphemeral(context.Background(), "topic", []byte("hi")); err != nil {
		t.Fatalf("BroadcastEphemeral: %v", err)
	}
	tr.dynamicMu.Lock()
	dynCount := len(tr.dynamic)
	tr.dynamicMu.Unlock()
	if dynCount != 0 {
		t.Fatalf("unbound BroadcastEphemeral opened %d dynamic transports, want 0", dynCount)
	}
}
