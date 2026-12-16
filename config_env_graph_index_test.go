package rhiza

import (
	"os"
	"slices"
	"strings"
	"testing"
)

func TestConfigFromEnvGraphIndexes(t *testing.T) {
	const key = "RHIZA_LOCAL_GRAPH_NODE_PROPERTY_INDEXES"
	t.Setenv(key, "")
	if err := os.Unsetenv(key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RHIZA_LOCAL", "false")
	cfg, err := ConfigFromEnv()
	if err != nil || cfg.LocalGraphNodePropertyIndexes != nil {
		t.Fatalf("unset: indexes=%v err=%v", cfg.LocalGraphNodePropertyIndexes, err)
	}
	const entry = `{"label":"BenchmarkNode","property":"id"}`
	for _, tc := range []struct {
		raw  string
		want []GraphNodePropertyIndex
	}{
		{"[" + strings.Repeat(entry+",", MaxLocalGraphPropertyIndexes-1) + entry + "]", []GraphNodePropertyIndex{{Label: "BenchmarkNode", Property: "id"}}},
		{`[{"label":"노드","property":"키"},{"label":"Item","property":"name"}]`, []GraphNodePropertyIndex{{Label: "노드", Property: "키"}, {Label: "Item", Property: "name"}}},
	} {
		t.Setenv(key, tc.raw)
		cfg, err := ConfigFromEnv()
		if err != nil || cfg.Local || !slices.Equal(cfg.LocalGraphNodePropertyIndexes, tc.want) {
			t.Fatalf("indexes=%v local=%t err=%v", cfg.LocalGraphNodePropertyIndexes, cfg.Local, err)
		}
	}
	for _, raw := range []string{
		"", "null", entry, "[", "[null]", "[] []", "[] trailing",
		`[{"label":"Item"}]`, `[{"label":"","property":"id"}]`,
		`[{"label":"Item","property":42}]`, `[{"Label":"Item","property":"id"}]`,
		`[{"label":"Item","property":"id","unique":true}]`,
		`[{"label":"Item","label":"Other","property":"id"}]`,
		`[{"label":"\ud800","property":"id"}]`,
		"[" + strings.Replace(entry, "BenchmarkNode", "\xff", 1) + "]",
		"[" + strings.Repeat(entry+",", MaxLocalGraphPropertyIndexes) + entry + "]",
	} {
		t.Setenv(key, raw)
		if _, err := ConfigFromEnv(); err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("expected %s rejection for %q, got %v", key, raw, err)
		}
	}
}

func TestConfigFromEnvGraphIndexesEmptyLocalReopen(t *testing.T) {
	const key = "RHIZA_LOCAL_GRAPH_NODE_PROPERTY_INDEXES"
	t.Setenv("RHIZA_LOCAL", "true")
	t.Setenv(key, "")
	if err := os.Unsetenv(key); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, setting := range []string{"unset", "[]"} {
		if setting != "unset" {
			t.Setenv(key, setting)
		}
		cfg, err := ConfigFromEnv()
		if err != nil || !cfg.Local {
			t.Fatalf("%s: local=%t err=%v", setting, cfg.Local, err)
		}
		if cfg.LocalGraphNodePropertyIndexes != nil {
			t.Errorf("%s: expected nil indexes, got %#v", setting, cfg.LocalGraphNodePropertyIndexes)
		}
		db, err := Open(t.Context(), Config{Local: cfg.Local, NodeID: "local", DataDir: dir, LocalGraphNodePropertyIndexes: cfg.LocalGraphNodePropertyIndexes})
		if err != nil {
			t.Fatalf("%s: open: %v", setting, err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("%s: close: %v", setting, err)
		}
	}
}
