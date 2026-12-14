package managedruntime

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/operator"
)

func TestAppConfigUsesOnlyPVCFile(t *testing.T) {
	for _, key := range []string{"POD_NAME", "POD_NAMESPACE", "POD_UID", "RHIZA_CLUSTER_NAME", "RHIZA_CLUSTER_UID"} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("RHIZA_APP_MODE", "direct")
	t.Setenv("RHIZA_LOCAL", "true")
	t.Setenv("RHIZA_CLUSTER_MEMBERS", "invalid environment must not be merged")
	path := filepath.Join(t.TempDir(), "config.json")
	t.Setenv("RHIZA_PVC_CONFIG", path)
	cfg := rhiza.Config{DataDir: t.TempDir(), ClusterID: "cluster", NodeID: "a", Members: []rhiza.Member{{ID: "a"}, {ID: "b"}, {ID: "c"}}}
	writeConfig := func(cfg rhiza.Config) {
		t.Helper()
		raw, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	writeConfig(cfg)
	got, err := AppConfigFromEnvironment()
	if err != nil || got == nil || got.Local || got.DataDir != cfg.DataDir || got.NodeID != cfg.NodeID || len(got.Members) != 3 {
		t.Fatalf("PVC config not selected: %v", err)
	}
	learner, mutable := cfg, cfg
	learner.Learner = &rhiza.Member{ID: "d"}
	mutable.EnableReconfiguration = true
	for name, invalid := range map[string]rhiza.Config{"learner": learner, "reconfiguration": mutable} {
		writeConfig(invalid)
		if got, err := AppConfigFromEnvironment(); err == nil || got != nil {
			t.Errorf("accepted %s in fixed PVC configuration", name)
		}
	}
}

func TestOpenAppRejectsPartialManagedIdentityBeforeDirectOpen(t *testing.T) {
	keys := []string{operator.GenerationGuardEnv, "RHIZA_CLUSTER_NAME", "RHIZA_CLUSTER_UID", "POD_NAME", "POD_UID", "POD_NAMESPACE"}
	for _, key := range append(keys, "RHIZA_PVC_CONFIG") {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("RHIZA_APP_MODE", "direct")
	t.Setenv("RHIZA_LOCAL", "true")
	path := filepath.Join(t.TempDir(), "must-not-open")
	t.Setenv("RHIZA_DATA_DIR", path)
	for _, key := range keys {
		t.Run(key, func(t *testing.T) {
			for _, value := range []string{"", "partial"} {
				t.Setenv(key, value)
				if db, err := OpenAppFromEnvironment(t.Context()); err == nil {
					_ = db.Close()
					t.Fatalf("accepted %s in direct mode", key)
				}
			}
		})
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("unexpected direct data path: %v", err)
	}
}
