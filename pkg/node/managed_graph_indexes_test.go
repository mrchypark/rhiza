package node

import (
	"path/filepath"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
)

func TestManagedGraphIndexBinding(t *testing.T) {
	protocol := sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol
	a := types.GraphNodePropertyIndex{Label: "Item", Property: "id"}
	b := types.GraphNodePropertyIndex{Label: "Item", Property: "name"}
	n := New(&types.ExecutionConfig{ClusterID: "cluster", NodeID: "member"})
	seen := make(map[string]bool)
	for _, indexes := range [][]types.GraphNodePropertyIndex{nil, {a, b}, {b, a}, {a, a, b}} {
		n.config.LocalGraphNodePropertyIndexes = indexes
		source, config, err := n.PreparedStartupBindingDigestsForProtocol(protocol)
		if err != nil {
			t.Fatal(err)
		}
		plan, err := n.ManagedBootstrapPlanDigestForProtocol(source, protocol, protocol)
		if err != nil {
			t.Fatal(err)
		}
		for _, digest := range []string{source, config, plan} {
			if digest == "" || seen[digest] {
				t.Fatalf("missing or reused binding for %v", indexes)
			}
			seen[digest] = true
		}
	}
}

func TestManagedGraphOpenPinsIndexPolicy(t *testing.T) {
	for _, protocol := range []string{sqlpolicy.ManagedGraphRequestApplicationProtocol, sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol} {
		t.Run(protocol, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "sqlite.db")
			indexes := []types.GraphNodePropertyIndex{{Label: "Item", Property: "id"}}
			n := New(&types.ExecutionConfig{LocalGraphNodePropertyIndexes: indexes})
			n.managedStartup = &ManagedStartupConfig{
				expectedPolicy: sqlpolicy.ManagedGraphRequestMaterializationPolicy,
				Identity:       ManagedStartupIdentity{ApplicationProtocol: protocol},
			}
			m, err := n.openMaterializer(path, 1)
			if protocol == sqlpolicy.ManagedGraphRequestApplicationProtocol {
				if err == nil {
					m.Close()
					t.Fatal("legacy Graph accepted a managed index policy")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			value, err := types.EncodeManagedGraphExecution(types.GraphCommand{RequestID: "create", Cypher: "CREATE (:Item {id: 42})"})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(t.Context(), 1, value); err != nil {
				t.Fatal(err)
			}
			want, err := m.ManagedGraphHistory(t.Context())
			if err != nil || want.LastGraphSlot != 1 {
				t.Fatalf("history=%+v err=%v", want, err)
			}
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
			n.config.LocalGraphNodePropertyIndexes = nil
			if wrong, err := n.openMaterializer(path, 1); err == nil {
				wrong.Close()
				t.Fatal("reopened without index policy")
			}
			n.config.LocalGraphNodePropertyIndexes = indexes
			reopened, err := n.openMaterializer(path, 1)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if got, err := reopened.ManagedGraphHistory(t.Context()); err != nil || got != want {
				t.Fatalf("reopened history=%+v want=%+v err=%v", got, want, err)
			}
		})
	}
}
