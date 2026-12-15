package managedsql

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestPartitionSourceID(t *testing.T) {
	configs, _ := sqlCluster(t)
	n, id := sqlSourceNode(t, configs[0])
	h := &Host{node: n, identity: id}
	want, err := h.PartitionSourceID()
	if err != nil {
		t.Fatal(err)
	}
	if raw, err := hex.DecodeString(want); err != nil || len(raw) != sha256.Size {
		t.Fatal("expected an opaque SHA-256 digest")
	}
	for _, cfg := range configs[1:] {
		peer, other := sqlSourceNode(t, cfg)
		got, err := (&Host{node: peer, identity: other}).PartitionSourceID()
		if err != nil || got != want {
			t.Fatalf("different source on another voter: %v", err)
		}
	}
	h.identity.Member.PodUID = "replacement"
	h.identity.Member.NodeID = "new-voter"
	h.identity.Member.ConfigDigest = "new-config"
	h.identity.Fresh = !id.Fresh
	if got, err := h.PartitionSourceID(); err != nil || got != want {
		t.Fatalf("replacement changed source: %v", err)
	}
	for name, mutate := range map[string]func(){
		"generation": func() { h.identity.Member.Generation++ },
		"cluster":    func() { h.identity.Member.ClusterUID += "x" },
		"plan":       func() { h.identity.BootstrapPlanDigest += "x" },
		"storage": func() {
			h.identity.PhysicalBinding += "x"
			h.identity.Member.SourceBinding = h.identity.PhysicalBinding
		},
	} {
		h.identity = id
		mutate()
		if got, err := h.PartitionSourceID(); err != nil || got == want {
			t.Fatalf("%s change did not yield a distinct identity: %v", name, err)
		}
	}
	h.identity = id
	h.identity.Member.Generation = -1
	for _, bad := range []*Host{nil, {}, {node: n}, {node: n, identity: id, closed: true}, h} {
		if got, err := bad.PartitionSourceID(); err == nil || got != "" {
			t.Fatal("invalid or closed source accepted")
		}
	}
}
