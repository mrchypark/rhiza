package quepaxa

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestCertifiedProposerPreferenceRequiresAgreedSchedule(t *testing.T) {
	cores, _ := newTestCluster(t)
	c := cores["n2"]
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	propose := func() Slot {
		t.Helper()
		slot, _, err := c.Propose(ctx, []byte(fmt.Sprintf("command-%d", c.Tip())))
		if err != nil {
			t.Fatal(err)
		}
		return slot
	}
	for c.Tip() < 96 {
		propose()
	}
	// Make the EWMA order deterministic and different from the ingress.
	c.mu.Lock()
	c.timings["n1"] = leaderTiming{average: 1, samples: 2}
	c.timings["n3"] = leaderTiming{average: 2, samples: 2}
	c.timings["n2"] = leaderTiming{average: 3, samples: 2}
	original := c.decided[85]
	c.deleteDecidedLocked(85)
	c.mu.Unlock()
	check := func(want ...NodeID) {
		t.Helper()
		got, err := c.calculateLeaderSchedule(97)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("proposed order=%v err=%v want %v", got, err, want)
		}
	}
	check("n1", "n3", "n2")
	c.mu.Lock()
	c.putDecidedLocked(85, original)
	c.mu.Unlock()
	check("n2", "n1", "n3")

	// Slot 97 proposes the schedule for 113, not for its own epoch.
	for _, first := range []Slot{97, 113} {
		slow := 0
		for i := first + 1; i < first+leaderEpochSize; i++ {
			if slot := propose(); slot != i {
				t.Fatalf("user slot=%d want %d", slot, i)
			}
			v, ok := c.CertifiedValue(i)
			d, err := decodeDecision(v.Certificate)
			if !ok || err != nil || d.Proposal.ProposerID != "n2" || (d.Step != 4 && d.Step != 6) {
				t.Fatalf("slot %d: ok=%t err=%v proposer=%s step=%d", i, ok, err, d.Proposal.ProposerID, d.Step)
			}
			if d.Step == 6 {
				slow++
			}
		}
		if (first == 97 && slow != 15) || (first == 113 && slow != 0) {
			t.Fatalf("epoch starting %d: %d/15 step 6", first, slow)
		}
	}
}
