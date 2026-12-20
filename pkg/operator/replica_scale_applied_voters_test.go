package operator

import (
	"slices"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
)

func TestAppliedVoterIDsAfterTerminalRepair(t *testing.T) {
	t.Run("prefers certified FinalVoterIDs when appliedVoterIDs still contains replaced voter", func(t *testing.T) {
		count := int32(5)
		s := V1Alpha2StatusSnapshot{
			appliedVoterCount: &count,
			appliedVoterIDs: []types.NodeID{
				"n1", "n2", "n3", "n4", "old",
			},
			replicaStep: &V1Alpha2ReplicaStep{
				ConfigID: 5,
				From:     5,
				To:       4,
			},
			repair: &V1Alpha2RepairRecord{
				State: "Completed",
				Plan: V1Alpha2RepairPlan{
					OldNodeID:     "old",
					FinalVoterIDs: []types.NodeID{"n1", "n2", "n3", "n4", "new"},
				},
				Completion: &V1Alpha2RepairCompletion{
					Kind:     "Terminal",
					ConfigID: 5,
				},
			},
		}
		got, err := s.AppliedVoterIDs()
		if err != nil {
			t.Fatal(err)
		}
		want := []types.NodeID{"n1", "n2", "n3", "n4", "new"}
		if !slices.Equal(got, want) {
			t.Fatalf("AppliedVoterIDs()=%v, want %v", got, want)
		}
	})

	t.Run("keeps appliedVoterIDs when count changed by later scale step", func(t *testing.T) {
		count := int32(3)
		s := V1Alpha2StatusSnapshot{
			appliedVoterCount: &count,
			appliedVoterIDs:   []types.NodeID{"n1", "n2", "old"},
			repair: &V1Alpha2RepairRecord{
				State: "Completed",
				Plan: V1Alpha2RepairPlan{
					OldNodeID:     "old",
					FinalVoterIDs: []types.NodeID{"n1", "n2", "n3", "n4", "new"},
				},
				Completion: &V1Alpha2RepairCompletion{
					Kind: "Terminal",
				},
			},
		}
		got, err := s.AppliedVoterIDs()
		if err != nil {
			t.Fatal(err)
		}
		want := []types.NodeID{"n1", "n2", "old"}
		if !slices.Equal(got, want) {
			t.Fatalf("AppliedVoterIDs()=%v, want %v", got, want)
		}
	})

	t.Run("prefers certified FinalVoterIDs after unscaled terminal repair", func(t *testing.T) {
		s := V1Alpha2StatusSnapshot{
			repair: &V1Alpha2RepairRecord{
				State: "Completed",
				Plan: V1Alpha2RepairPlan{
					OldNodeID:     "old",
					FinalVoterIDs: []types.NodeID{"n1", "n2", "new"},
				},
				Completion: &V1Alpha2RepairCompletion{
					Kind:     "Terminal",
					ConfigID: 3,
				},
			},
		}
		got, err := s.AppliedVoterIDs()
		if err != nil {
			t.Fatal(err)
		}
		want := []types.NodeID{"n1", "n2", "new"}
		if !slices.Equal(got, want) {
			t.Fatalf("AppliedVoterIDs()=%v, want %v", got, want)
		}
	})

	t.Run("keeps appliedVoterIDs when repair is not terminal", func(t *testing.T) {
		count := int32(5)
		s := V1Alpha2StatusSnapshot{
			appliedVoterCount: &count,
			appliedVoterIDs:   []types.NodeID{"n1", "n2", "n3", "n4", "old"},
			repair: &V1Alpha2RepairRecord{
				State: "Closed",
				Plan: V1Alpha2RepairPlan{
					OldNodeID:     "old",
					FinalVoterIDs: []types.NodeID{"n1", "n2", "n3", "n4", "new"},
				},
			},
		}
		got, err := s.AppliedVoterIDs()
		if err != nil {
			t.Fatal(err)
		}
		want := []types.NodeID{"n1", "n2", "n3", "n4", "old"}
		if !slices.Equal(got, want) {
			t.Fatalf("AppliedVoterIDs()=%v, want %v", got, want)
		}
	})
}
