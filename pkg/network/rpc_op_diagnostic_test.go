package network

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/network/peerfb"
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

func TestCallRPCPreservesOperationOnOuterDiagnostic(t *testing.T) {
	tr := &Transport{}
	_, err := tr.callRPC(t.Context(), "missing-node", peerfb.OperationPrepareCheckpoint, func() []byte { return nil })
	if err == nil {
		t.Fatal("expected error for unknown node")
	}
	var diagErr interface{ RPCDiagnostic() PeerRPCDiagnostic }
	if !errors.As(err, &diagErr) {
		t.Fatalf("expected RPCDiagnostic error, got %T: %v", err, err)
	}
	if got := diagErr.RPCDiagnostic().Operation; got != "PrepareCheckpoint" {
		t.Fatalf("outer RPCDiagnostic().Operation = %q, want PrepareCheckpoint", got)
	}
}
