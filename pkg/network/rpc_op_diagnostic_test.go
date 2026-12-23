package network

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestPeerRPCErrorIncludesOperation(t *testing.T) {
	err := &peerRPCError{
		diagnostic: PeerRPCDiagnostic{
			Operation: "PrepareCheckpoint",
			Phase:     "response-read",
			Elapsed:   31 * time.Second,
		},
		cause: context.DeadlineExceeded,
	}
	msg := err.Error()
	for _, want := range []string{"op=PrepareCheckpoint", "phase=response-read", "elapsed=31s"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("peerRPCError.Error() = %q, want substring %q", msg, want)
		}
	}

	plain := &peerRPCError{
		diagnostic: PeerRPCDiagnostic{Phase: "dial", Elapsed: time.Second},
		cause:      context.DeadlineExceeded,
	}
	if strings.Contains(plain.Error(), "op=") {
		t.Fatalf("expected no op= when Operation is empty, got %q", plain.Error())
	}
}
