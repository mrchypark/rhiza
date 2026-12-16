package quepaxa

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza/pkg/qlog"
)

func TestCompleteDecisionPayloadOwnership(t *testing.T) {
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	const original = "independent decision"
	var sent [][]byte
	var sendErr error
	transport := &mockTransport{sendDecision: func(_ context.Context, d Decision) error {
		if string(d.Proposal.Value) != original {
			t.Fatalf("transport received mutated decision")
		}
		sent = append(sent, d.Proposal.Value)
		d.Proposal.Value[0] = '!'
		return sendErr
	}}
	core := newCore("n1", &Cluster{Members: []Member{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}}}, wal, transport)
	input := []byte(original)
	slot, _, err := core.Propose(t.Context(), input)
	if err != nil || string(input) != original {
		t.Fatalf("proposal changed or failed: %v", err)
	}
	result, err := core.CompleteDecision(t.Context(), slot)
	if err != nil || string(result.Value) != original || len(sent) != 2 {
		t.Fatalf("completion changed or failed: sends=%d err=%v", len(sent), err)
	}
	certificate := bytes.Clone(result.Certificate)
	borrowed, err := core.certifiedDecision(result)
	if err != nil {
		t.Fatal(err)
	}
	borrowed.Proposal.Value[1] = '?'
	sent[0][2], sent[1][3] = '?', '?'
	if string(result.Value) != original || sent[0][3] != original[3] || sent[1][2] != original[2] {
		t.Fatal("transport, decoded proposal, or completion shared a payload")
	}
	result.Value[4], result.Certificate[0] = '?', 0
	if sent[1][4] != original[4] || borrowed.Proposal.Value[4] != original[4] {
		t.Fatal("returned payload aliases another owner")
	}
	sendErr = errors.New("delivery failed")
	failed, err := core.CompleteDecision(t.Context(), slot)
	if !errors.Is(err, ErrQuorumUnavailable) || failed.Slot != 0 || failed.Value != nil || failed.Certificate != nil {
		t.Fatalf("failed completion exposed state: slot=%d err=%v", failed.Slot, err)
	}
	live, ok := core.CertifiedValue(slot)
	if !ok || string(live.Value) != original || !bytes.Equal(live.Certificate, certificate) {
		t.Fatal("external mutation reached core decision")
	}
	if value, ok := core.Value(live.Hash); !ok || string(value) != original {
		t.Fatal("external mutation reached stored value")
	}
	core.mu.RLock()
	loc := core.decisionLocs[slot]
	core.mu.RUnlock()
	disk, err := core.readColdDecision(slot, coldDecision{loc: loc, hash: live.Hash})
	if err != nil || string(disk.Value) != original || !bytes.Equal(disk.Certificate, certificate) {
		t.Fatalf("WAL decision changed: %v", err)
	}
}
