//go:build !rhiza_legacy_latticedb

package materializer

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestLatticeV019CompositeIndexCatalogAndRangeQueries(t *testing.T) {
	ctx := t.Context()
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 2)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	// Duplicate/same property in composite index must be rejected.
	if _, err := ValidateLocalGraphNodePropertyIndexes([]types.GraphNodePropertyIndex{
		{Label: "Event", Property: "tenant", RangeProperty: "tenant"},
	}); err == nil {
		t.Fatal("expected composite index with identical property and range_property to fail validation")
	}

	indexes := []types.GraphNodePropertyIndex{
		{Label: "Event", Property: "id"},
		{Label: "Event", Property: "tenant", RangeProperty: "ts"},
	}
	if err := m.ConfigureLocalGraphNodePropertyIndexes(indexes); err != nil {
		t.Fatalf("ConfigureLocalGraphNodePropertyIndexes: %v", err)
	}

	cmds := []types.GraphCommand{
		{RequestID: "e1", Cypher: `CREATE (:Event {id: 'e1', tenant: 'acme', ts: 10})`},
		{RequestID: "e2", Cypher: `CREATE (:Event {id: 'e2', tenant: 'acme', ts: 20})`},
		{RequestID: "e3", Cypher: `CREATE (:Event {id: 'e3', tenant: 'acme', ts: 40})`},
		{RequestID: "e4", Cypher: `CREATE (:Event {id: 'e4', tenant: 'beta', ts: 20})`},
	}
	var decisions []quepaxa.DecidedValue
	for i, cmd := range cmds {
		encoded, err := types.EncodeGraphCommand(cmd)
		if err != nil {
			t.Fatal(err)
		}
		decisions = append(decisions, quepaxa.DecidedValue{
			Slot:  quepaxa.Slot(i + 1),
			Value: encoded,
		})
	}
	if err := m.ApplyBatch(ctx, decisions); err != nil {
		t.Fatalf("ApplyBatch: %v", err)
	}

	// Composite range query.
	res, err := m.GraphQuery(ctx, `MATCH (e:Event) WHERE e.tenant = $t AND e.ts >= 10 AND e.ts <= 30 RETURN e.id ORDER BY e.ts`, map[string]any{"t": "acme"})
	if err != nil {
		t.Fatalf("composite range query: %v", err)
	}
	if len(res.Rows) != 2 || res.Rows[0][0] != "e1" || res.Rows[1][0] != "e2" {
		t.Fatalf("unexpected composite range rows: %+v", res.Rows)
	}

	// IN $list query on ordered single-property index.
	inRes, err := m.GraphQuery(ctx, `MATCH (e:Event) WHERE e.id IN $ids RETURN e.id ORDER BY e.id`, map[string]any{"ids": []any{"e1", "e4"}})
	if err != nil {
		t.Fatalf("IN list query: %v", err)
	}
	if len(inRes.Rows) != 2 || inRes.Rows[0][0] != "e1" || inRes.Rows[1][0] != "e4" {
		t.Fatalf("unexpected IN rows: %+v", inRes.Rows)
	}

	// STARTS WITH query on ordered single-property index.
	swRes, err := m.GraphQuery(ctx, `MATCH (e:Event) WHERE e.id STARTS WITH 'e' RETURN e.id ORDER BY e.id`, nil)
	if err != nil {
		t.Fatalf("STARTS WITH query: %v", err)
	}
	if len(swRes.Rows) != 4 {
		t.Fatalf("unexpected STARTS WITH rows: %+v", swRes.Rows)
	}

	// Built-in rrf() function (v0.19.0).
	rrfRes, err := m.GraphQuery(ctx, `RETURN rrf(1, 60) AS score`, nil)
	if err != nil {
		t.Fatalf("rrf() query failed: %v", err)
	}
	if len(rrfRes.Rows) != 1 {
		t.Fatalf("unexpected rrf() rows: %+v", rrfRes.Rows)
	}

	// Verify composite index is registered in LatticeDB schema catalog.
	catalog, err := m.graph.db.SchemaCatalogContext(ctx)
	if err != nil {
		t.Fatalf("SchemaCatalogContext: %v", err)
	}
	if len(catalog.NodePropertyIndexes) < 2 {
		t.Fatalf("expected both single and composite indexes in schema catalog, got: %+v", catalog.NodePropertyIndexes)
	}
}

func TestLatticeV019GraphShortestPath(t *testing.T) {
	ctx := t.Context()
	m, err := Open(filepath.Join(t.TempDir(), "sqlite.db"), 2)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	if err := m.ConfigureLocalGraphNodePropertyIndexes([]types.GraphNodePropertyIndex{
		{Label: "Node", Property: "id"},
	}); err != nil {
		t.Fatal(err)
	}

	cmds := []types.GraphCommand{
		{RequestID: "n-a", Cypher: `CREATE (:Node {id: 'a'})`},
		{RequestID: "n-b", Cypher: `CREATE (:Node {id: 'b'})`},
		{RequestID: "n-c", Cypher: `CREATE (:Node {id: 'c'})`},
		{RequestID: "n-d", Cypher: `CREATE (:Node {id: 'd'})`},
		{RequestID: "n-e", Cypher: `CREATE (:Node {id: 'e'})`},
		{RequestID: "e-ab", Cypher: `MATCH (x:Node {id: 'a'}), (y:Node {id: 'b'}) CREATE (x)-[:LINK]->(y)`},
		{RequestID: "e-bd", Cypher: `MATCH (x:Node {id: 'b'}), (y:Node {id: 'd'}) CREATE (x)-[:LINK]->(y)`},
		{RequestID: "e-ac", Cypher: `MATCH (x:Node {id: 'a'}), (y:Node {id: 'c'}) CREATE (x)-[:ALT]->(y)`},
		{RequestID: "e-cd", Cypher: `MATCH (x:Node {id: 'c'}), (y:Node {id: 'd'}) CREATE (x)-[:ALT]->(y)`},
		{RequestID: "e-ae", Cypher: `MATCH (x:Node {id: 'a'}), (y:Node {id: 'e'}) CREATE (x)-[:LINK]->(y)`},
	}
	var decisions []quepaxa.DecidedValue
	for i, cmd := range cmds {
		encoded, err := types.EncodeGraphCommand(cmd)
		if err != nil {
			t.Fatal(err)
		}
		decisions = append(decisions, quepaxa.DecidedValue{
			Slot:  quepaxa.Slot(i + 1),
			Value: encoded,
		})
	}
	if err := m.ApplyBatch(ctx, decisions); err != nil {
		t.Fatalf("ApplyBatch: %v", err)
	}

	// Single shortest path filtered by edge type.
	single, err := m.GraphShortestPath(ctx, types.GraphShortestPathRequest{
		StartLabel:     "Node",
		StartProperty:  "id",
		StartValue:     "a",
		EndLabel:       "Node",
		EndProperty:    "id",
		EndValue:       "d",
		EdgeTypes:      []string{"LINK"},
		Direction:      types.GraphShortestPathDirectionOutgoing,
		ResultProperty: "id",
		MaxHops:        4,
		MaxBytes:       4096,
	})
	if err != nil {
		t.Fatalf("GraphShortestPath single: %v", err)
	}
	if !single.StartFound || !single.EndFound || len(single.Paths) != 1 {
		t.Fatalf("unexpected single shortest path result: %+v", single)
	}
	if !reflect.DeepEqual(single.Paths[0].Values, []any{"a", "b", "d"}) || single.Paths[0].Hops != 2 {
		t.Fatalf("unexpected single path: %+v", single.Paths[0])
	}

	// AllPaths across both LINK and ALT returns 2 distinct 2-hop paths.
	all, err := m.GraphShortestPath(ctx, types.GraphShortestPathRequest{
		StartLabel:     "Node",
		StartProperty:  "id",
		StartValue:     "a",
		EndLabel:       "Node",
		EndProperty:    "id",
		EndValue:       "d",
		Direction:      types.GraphShortestPathDirectionOutgoing,
		ResultProperty: "id",
		MaxHops:        4,
		AllPaths:       true,
		MaxBytes:       4096,
	})
	if err != nil {
		t.Fatalf("GraphShortestPath all: %v", err)
	}
	if len(all.Paths) != 2 {
		t.Fatalf("expected 2 shortest paths, got %+v", all.Paths)
	}

	// Incoming direction from d -> a.
	rev, err := m.GraphShortestPath(ctx, types.GraphShortestPathRequest{
		StartLabel:     "Node",
		StartProperty:  "id",
		StartValue:     "d",
		EndLabel:       "Node",
		EndProperty:    "id",
		EndValue:       "a",
		EdgeTypes:      []string{"ALT"},
		Direction:      types.GraphShortestPathDirectionIncoming,
		ResultProperty: "id",
		MaxHops:        4,
		MaxBytes:       4096,
	})
	if err != nil {
		t.Fatalf("GraphShortestPath incoming: %v", err)
	}
	if len(rev.Paths) != 1 || !reflect.DeepEqual(rev.Paths[0].Values, []any{"d", "c", "a"}) {
		t.Fatalf("unexpected incoming shortest path: %+v", rev.Paths)
	}

	// Missing end node returns EndFound=false without error.
	missing, err := m.GraphShortestPath(ctx, types.GraphShortestPathRequest{
		StartLabel:     "Node",
		StartProperty:  "id",
		StartValue:     "a",
		EndLabel:       "Node",
		EndProperty:    "id",
		EndValue:       "missing",
		ResultProperty: "id",
		MaxHops:        4,
		MaxBytes:       4096,
	})
	if err != nil || !missing.StartFound || missing.EndFound || len(missing.Paths) != 0 {
		t.Fatalf("unexpected missing end result: %+v err=%v", missing, err)
	}

	// RequireAppliedSlot mismatch returns ErrReadVersionMismatch.
	wrongSlot := uint64(999)
	if _, err := m.GraphShortestPath(ctx, types.GraphShortestPathRequest{
		StartLabel:         "Node",
		StartProperty:      "id",
		StartValue:         "a",
		EndLabel:           "Node",
		EndProperty:        "id",
		EndValue:           "d",
		ResultProperty:     "id",
		MaxHops:            4,
		MaxBytes:           4096,
		RequireAppliedSlot: &wrongSlot,
	}); !errors.Is(err, ErrReadVersionMismatch) {
		t.Fatalf("expected ErrReadVersionMismatch, got %v", err)
	}

	// MaxBytes budget overflow returns ErrGraphResourceLimit.
	if _, err := m.GraphShortestPath(context.Background(), types.GraphShortestPathRequest{
		StartLabel:     "Node",
		StartProperty:  "id",
		StartValue:     "a",
		EndLabel:       "Node",
		EndProperty:    "id",
		EndValue:       "d",
		ResultProperty: "id",
		MaxHops:        4,
		MaxBytes:       8,
	}); !errors.Is(err, ErrGraphResourceLimit) {
		t.Fatalf("expected ErrGraphResourceLimit, got %v", err)
	}
}
