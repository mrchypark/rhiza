package managedruntime

import (
	"os"
	"path/filepath"
	"testing"
)

func TestOpenAppRejectsPartialManagedIdentityBeforeDirectOpen(t *testing.T) {
	keys := []string{"RHIZA_CLUSTER_NAME", "RHIZA_CLUSTER_UID", "POD_NAME", "POD_UID", "POD_NAMESPACE"}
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
