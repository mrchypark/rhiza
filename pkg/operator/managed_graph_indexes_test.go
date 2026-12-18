package operator

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
)

func TestManagedGuardArchiveBindings(t *testing.T) {
	for _, p := range []V1Alpha2RuntimeProfile{testGuardProfile(), asyncGuardProfile()} {
		p.EmbeddedRuntime, p.GuardOnly.SQLSecret = true, nil
		ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "source", UID: "old"}
		build := func(compression, inline bool) V1Alpha2ApplicationInitPlan {
			t.Helper()
			p.Storage.ObjStoreArchiveCompression, p.Storage.ObjStoreArchiveInline = compression, inline
			a, _, err := BuildV1Alpha2RuntimePlan(ref, "logical", "dep", p, nil)
			if (err != nil) != (inline && !compression) {
				t.Fatalf("compression=%v inline=%v: %v", compression, inline, err)
			}
			return a
		}
		build(false, true)
		base, compressed, inline := build(false, false), build(true, false), build(true, true)
		for _, pair := range [][2]V1Alpha2ApplicationInitPlan{{base, compressed}, {compressed, inline}, {base, inline}} {
			a, b := pair[0], pair[1]
			if a.AssignmentID == b.AssignmentID || a.PhysicalBinding == b.PhysicalBinding || a.BootstrapPlanDigest == b.BootstrapPlanDigest {
				t.Fatal("guard did not bind archive format")
			}
		}
	}
}

func TestManagedGraphIndexProfile(t *testing.T) {
	p := phase9GraphRuntimeProfile()
	index := types.GraphNodePropertyIndex{Label: "BenchmarkNode", Property: "id"}
	p.Storage.LocalGraphNodePropertyIndexes = []types.GraphNodePropertyIndex{index}
	b, err := json.Marshal(p)
	if err != nil || !bytes.Contains(b, []byte(`"local_graph_node_property_indexes":[{"label":"BenchmarkNode","property":"id"}]`)) {
		t.Fatal("missing runtime profile declaration")
	}
	got, err := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(b))
	if err != nil || len(got.Storage.LocalGraphNodePropertyIndexes) != 1 || got.Storage.LocalGraphNodePropertyIndexes[0] != index {
		t.Fatalf("profile decode: %v", err)
	}
	s, kube := phase9Setup(t, phase9ClusterWithProtocol(p.ApplicationProtocol), p)
	for range 2 {
		if _, err := ReconcileV1Alpha2ManagedInitialization(t.Context(), kube, phase2Ref, p); err != nil {
			t.Fatal(err)
		}
	}
	if s.posts != 1 || s.puts != 1 {
		t.Fatal("indexed genesis was not idempotent")
	}
	p.Storage.LocalGraphNodePropertyIndexes = nil
	if _, err := ReconcileV1Alpha2ManagedInitialization(t.Context(), kube, phase2Ref, p); err == nil {
		t.Fatal("accepted a changed installed profile")
	}
}

func TestManagedGraphIndexGuardBindings(t *testing.T) {
	for _, p := range []V1Alpha2RuntimeProfile{testGuardProfile(), asyncGuardProfile()} {
		p.EmbeddedRuntime, p.GuardOnly.SQLSecret = true, nil
		p.ApplicationProtocol = sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol
		p.EvidenceFormat = p.ApplicationProtocol
		for _, ref := range []V1Alpha2ClusterRef{{Namespace: "ns", Name: "source", UID: "old"}, {Namespace: "ns", Name: guardTargetPrefix + "new", UID: "new"}} {
			build := func(indexes ...types.GraphNodePropertyIndex) V1Alpha2ApplicationInitPlan {
				t.Helper()
				p.Storage.LocalGraphNodePropertyIndexes = indexes
				a, _, err := BuildV1Alpha2RuntimePlan(ref, "logical", "dep", p, nil)
				if err != nil {
					t.Fatal(err)
				}
				return a
			}
			base := build()
			index := types.GraphNodePropertyIndex{Label: "Item", Property: "id"}
			a := build(index)
			if a != build(index) || base.AssignmentID == a.AssignmentID || base.BootstrapPlanDigest == a.BootstrapPlanDigest {
				t.Fatal("guard did not bind exact index declaration")
			}
			index.Property = "other"
			if other := build(index); other.AssignmentID == a.AssignmentID || other.PhysicalBinding == a.PhysicalBinding {
				t.Fatal("guard accepted index drift")
			}
		}
	}
}

func TestManagedGraphIndexInvalidProfile(t *testing.T) {
	index := types.GraphNodePropertyIndex{Label: "Item", Property: "id"}
	tooMany := make([]types.GraphNodePropertyIndex, 65)
	for i := range tooMany {
		tooMany[i] = index
	}
	for _, indexes := range [][]types.GraphNodePropertyIndex{{{Label: "Item"}}, {{Property: "id"}}, tooMany, {index}} {
		p := phase9GraphRuntimeProfile()
		if len(indexes) == 1 && indexes[0] == index {
			p = phase9RuntimeProfile()
		}
		p.Storage.LocalGraphNodePropertyIndexes = indexes
		if _, err := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(mustMarshal(p))); err == nil {
			t.Fatal("invalid graph declaration accepted")
		}
	}
}
