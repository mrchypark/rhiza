package operator

import (
	"encoding/json"
	"testing"
)

func TestManagedRolloutStrategyIsMissingFirst(t *testing.T) {
	expected := json.RawMessage(`{"type":"RollingUpdate","rollingUpdate":{"maxSurge":0,"maxUnavailable":1}}`)
	if !sameJSON(mustManagedJSON(managedRolloutStrategy()), expected) {
		t.Fatal("rollout must remove one voter before admitting its replacement")
	}
	for _, invalid := range []string{
		`{"type":"RollingUpdate","rollingUpdate":{"maxSurge":1,"maxUnavailable":0}}`,
		`{"type":"RollingUpdate","rollingUpdate":{"maxSurge":"25%","maxUnavailable":"25%"}}`,
		`{"type":"RollingUpdate","rollingUpdate":{"maxSurge":0,"maxUnavailable":2}}`,
		`{"type":"Recreate"}`,
		`null`,
	} {
		if managedRolloutStrategyMatches(json.RawMessage(invalid)) {
			t.Fatalf("unsafe strategy accepted: %s", invalid)
		}
	}
}

func TestManagedCandidateRequiresExactSerialRolloutStrategy(t *testing.T) {
	expected := map[string]any{
		"strategy": managedRolloutStrategy(),
		"template": map[string]any{
			"metadata": map[string]any{},
			"spec": map[string]any{
				"containers":     []any{map[string]any{"name": "app", "image": "app:1"}},
				"initContainers": []any{},
			},
		},
	}
	if !managedCandidateSpecMatches(mustManagedJSON(expected), mustManagedJSON(expected)) {
		t.Fatal("serial strategy rejected")
	}
	for _, strategy := range []any{
		map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxSurge": 1, "maxUnavailable": 0}},
		map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxSurge": "25%", "maxUnavailable": "25%"}},
		map[string]any{"type": "Recreate"},
	} {
		actual := map[string]any{"strategy": strategy, "template": expected["template"]}
		if managedCandidateSpecMatches(mustManagedJSON(actual), mustManagedJSON(expected)) {
			t.Fatal("non-serial candidate strategy accepted")
		}
	}
}
