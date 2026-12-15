package quepaxa

import (
	"context"
	"crypto/sha256"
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
	if c.RecentCertifiedBytes(1, hash, 3) != nil {
		t.Fatal("recorder entry counted as a certificate")
	}
	record(1, 6, "two")
	check(false)
	record(2, 5, "three")
	check(false)
}

func TestRecentCertifiedBytesExactBoundedCopy(t *testing.T) {
	cores, _ := newTestCluster(t)
	c := cores["n1"]
	value := []byte("one")
	hash := sha256.Sum256(value)
	slot, _, err := c.Propose(t.Context(), value)
	if err != nil {
		t.Fatal(err)
	}
	if c.RecentCertifiedBytes(slot, hash, 2) != nil || c.RecentCertifiedBytes(slot, ValueHash{}, 3) != nil || c.RecentCertifiedBytes(slot+1, hash, 3) != nil {
		t.Fatal("returned oversized or unrelated certificate bytes")
	}
	got := c.RecentCertifiedBytes(slot, hash, 3)
	if string(got) != "one" {
		t.Fatalf("certified bytes = %q", got)
	}
	got[0] = 'x'
	if string(c.RecentCertifiedBytes(slot, hash, 3)) != "one" {
		t.Fatal("returned bytes alias the decision")
	}
}
