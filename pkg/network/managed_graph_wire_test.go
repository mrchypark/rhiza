package network

import (
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestManagedGraphWireBudgetUsesRawIDs(t *testing.T) {
	// Seven proposal references fit with the longest raw ID (21 KiB).
	// JSON would select the shorter ampersand ID and charge 120 KiB per
	// reference, exceeding the 768 KiB left after the execution value.
	config := quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{
		{ID: "n1"},
		{ID: quepaxa.NodeID(strings.Repeat("&", 20<<10))},
		{ID: quepaxa.NodeID(strings.Repeat("x", 21<<10))},
	}}
	transport := NewTransport(types.ClusterID("cluster"), "n1", &config, "")
	defer transport.Close()
	if err := transport.ValidateManagedGraphWireBudget(); err != nil {
		t.Fatalf("HTML escaping must not affect binary ID budgets: %v", err)
	}
}

func TestManagedGraphActualWireBudget(t *testing.T) {
	config := quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}}}
	transport := NewTransport(types.ClusterID("cluster"), "n1", &config, "")
	defer transport.Close()
	transport.adminToken = "local-test-admin"
	if err := transport.ValidateManagedGraphWireBudget(); err != nil {
		t.Fatal(err)
	}
	transport.adminToken = strings.Repeat("x", maxPeerFrame)
	if err := transport.ValidateManagedGraphWireBudget(); err == nil {
		t.Fatal("oversized actual credential accepted")
	}
}
