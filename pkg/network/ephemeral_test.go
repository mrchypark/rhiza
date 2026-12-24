package network

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestEphemeralFrameEncodeDecode(t *testing.T) {
	frame, err := encodeEphemeralFrame("room:42", []byte("typing"))
	if err != nil {
		t.Fatalf("encodeEphemeralFrame: %v", err)
	}
	topic, payload, err := decodeEphemeralFrame(frame)
	if err != nil {
		t.Fatalf("decodeEphemeralFrame: %v", err)
	}
	if topic != "room:42" || string(payload) != "typing" {
		t.Fatalf("got (%q, %q), want (%q, %q)", topic, string(payload), "room:42", "typing")
	}

	// Empty payload is allowed.
	emptyFrame, err := encodeEphemeralFrame("ping", nil)
	if err != nil {
		t.Fatalf("encode empty payload: %v", err)
	}
	topic, payload, err = decodeEphemeralFrame(emptyFrame)
	if err != nil || topic != "ping" || len(payload) != 0 {
		t.Fatalf("decode empty payload: topic=%q len=%d err=%v", topic, len(payload), err)
	}

	// Reject invalid topics and oversized payloads.
	if _, err := encodeEphemeralFrame("", []byte("x")); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("empty topic: got %v, want ErrInvalidRequest", err)
	}
	if _, err := encodeEphemeralFrame(strings.Repeat("a", MaxEphemeralTopicBytes+1), nil); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("oversized topic: got %v, want ErrInvalidRequest", err)
	}
	if _, err := encodeEphemeralFrame("ok", make([]byte, MaxEphemeralPayloadBytes+1)); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("oversized payload: got %v, want ErrInvalidRequest", err)
	}
	if _, _, err := decodeEphemeralFrame([]byte{0}); err == nil {
		t.Fatal("truncated frame accepted")
	}
}

func TestEphemeralThreeNodeQUICFanOut(t *testing.T) {
	cluster := newForegroundAPIPeers(t, t.TempDir())

	ch1, cancel1, err := cluster.servers["n1"].EphemeralSubscribe("room:1")
	if err != nil {
		t.Fatal(err)
	}
	defer cancel1()
	ch2, cancel2, err := cluster.servers["n2"].EphemeralSubscribe("room:1")
	if err != nil {
		t.Fatal(err)
	}
	defer cancel2()
	ch3, cancel3, err := cluster.servers["n3"].EphemeralSubscribe("room:1")
	if err != nil {
		t.Fatal(err)
	}
	defer cancel3()
	otherCh, cancelOther, err := cluster.servers["n2"].EphemeralSubscribe("room:2")
	if err != nil {
		t.Fatal(err)
	}
	defer cancelOther()

	payload := []byte(`{"user":"alice","typing":true}`)
	if err := cluster.servers["n1"].EphemeralPublish(context.Background(), "room:1", payload); err != nil {
		t.Fatalf("EphemeralPublish: %v", err)
	}
	// Mutating caller's slice after publish must not affect delivered copies.
	payload[0] = 'X'

	want := []byte(`{"user":"alice","typing":true}`)
	for name, ch := range map[string]<-chan []byte{"n1": ch1, "n2": ch2, "n3": ch3} {
		select {
		case got := <-ch:
			if !bytes.Equal(got, want) {
				t.Fatalf("%s received %q, want %q", name, got, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("%s timed out waiting for ephemeral message", name)
		}
	}

	// Unrelated topic must not receive the message.
	select {
	case got := <-otherCh:
		t.Fatalf("room:2 unexpectedly received %q", got)
	case <-time.After(50 * time.Millisecond):
	}

	// Ephemeral publish must not advance consensus or materialized tip.
	for _, id := range []quepaxa.NodeID{"n1", "n2", "n3"} {
		if tip := cluster.servers[id].core.Tip(); tip != 0 {
			t.Fatalf("%s core tip = %d, want 0 (ephemeral must not use consensus)", id, tip)
		}
		if tip := cluster.servers[id].material.Tip(); tip != 0 {
			t.Fatalf("%s material tip = %d, want 0", id, tip)
		}
	}
}

func TestEphemeralDropsLimitAndClose(t *testing.T) {
	var hub ephemeralHub
	ch, cancel, err := hub.subscribe("chat")
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()

	for i := 0; i < ephemeralQueueDepth+5; i++ {
		hub.deliver("chat", []byte("msg"))
	}
	if got := hub.drops.Load(); got != 5 {
		t.Fatalf("drops = %d, want 5", got)
	}

	// Fill remaining subscriber slots up to ephemeralSubscriberLimit.
	cancels := make([]func(), 0, ephemeralSubscriberLimit-1)
	for i := 0; i < ephemeralSubscriberLimit-1; i++ {
		_, c, err := hub.subscribe("chat")
		if err != nil {
			t.Fatalf("subscribe #%d: %v", i, err)
		}
		cancels = append(cancels, c)
	}
	if _, _, err := hub.subscribe("chat"); !errors.Is(err, errEphemeralLimit) {
		t.Fatalf("exceeding limit: got %v, want errEphemeralLimit", err)
	}
	for _, c := range cancels {
		c()
	}

	hub.close()
	for len(ch) > 0 {
		<-ch
	}
	if _, ok := <-ch; ok {
		t.Fatal("expected channel to be closed after hub.close()")
	}
	if _, _, err := hub.subscribe("chat"); !errors.Is(err, errEphemeralClosed) {
		t.Fatalf("subscribe after close: got %v, want errEphemeralClosed", err)
	}
}
