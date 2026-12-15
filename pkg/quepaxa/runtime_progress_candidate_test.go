package quepaxa

import (
	"context"
	"testing"
)

func TestRuntimeProgressSingleRecorderCandidate(t *testing.T) {
	cores, _ := newTestCluster(t)
	c := cores["n1"]
	record := func(slot Slot, step Step, value string) {
		t.Helper()
		if _, err := c.Record(context.Background(), RecordRequest{Slot: slot, Step: step, ConfigID: 1, Proposal: newProposal(Priority{}, "n2", []byte(value))}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want bool) {
		t.Helper()
		p := c.RuntimeProgressSnapshot()
		if p.SingleRecorderCandidate != want || p.CertifiedTip != 0 || p.RecorderHashIsCertified {
			t.Fatalf("progress=%+v want candidate=%t", p, want)
		}
	}
	check(false)
	record(1, 5, "one")
	check(true)
	hash := c.RuntimeProgressSnapshot().RecorderHash
	if c.RecorderCandidateValue(hash, 2) != nil || string(c.RecorderCandidateValue(hash, 3)) != "one" || c.HasRecentCertificate(1, hash) {
		t.Fatal("candidate exceeded copy limit or counted as a certificate")
	}
	record(1, 6, "two")
	check(false)
	record(2, 5, "three")
	check(false)
}
