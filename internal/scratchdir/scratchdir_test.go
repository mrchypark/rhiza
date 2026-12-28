package scratchdir

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMkdirTempPrecedence(t *testing.T) {
	t.Cleanup(func() { SetDefaultBase("") })

	// 1. Registered defaultBase is used when RHIZA_TEMP_DIR and TMPDIR are unset.
	dataRoot := t.TempDir()
	base := filepath.Join(dataRoot, ".rhiza-tmp")
	SetDefaultBase(base)
	t.Setenv(EnvVar, "")
	t.Setenv("TMPDIR", "")

	dir, err := MkdirTemp("rhiza-sql-evidence-*")
	if err != nil {
		t.Fatalf("MkdirTemp with defaultBase: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if filepath.Dir(dir) != base {
		t.Fatalf("expected dir under %s, got %s", base, dir)
	}
	if !strings.HasPrefix(filepath.Base(dir), "rhiza-sql-evidence-") {
		t.Fatalf("unexpected prefix: %s", dir)
	}

	// 2. Explicit TMPDIR overrides defaultBase (preserves Go/test expectations).
	tmpOverride := t.TempDir()
	t.Setenv("TMPDIR", tmpOverride)
	dir2, err := MkdirTemp("rhiza-sql-evidence-sort-*")
	if err != nil {
		t.Fatalf("MkdirTemp with TMPDIR: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir2) })
	if filepath.Dir(dir2) != tmpOverride {
		t.Fatalf("expected dir under TMPDIR %s, got %s", tmpOverride, dir2)
	}

	// 3. Explicit RHIZA_TEMP_DIR overrides both TMPDIR and defaultBase.
	rhizaOverride := filepath.Join(t.TempDir(), "custom-scratch")
	t.Setenv(EnvVar, rhizaOverride)
	dir3, err := MkdirTemp("rhiza-readonly-verify-*")
	if err != nil {
		t.Fatalf("MkdirTemp with RHIZA_TEMP_DIR: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir3) })
	if filepath.Dir(dir3) != rhizaOverride {
		t.Fatalf("expected dir under RHIZA_TEMP_DIR %s, got %s", rhizaOverride, dir3)
	}

	// 4. Stale defaultBase whose parent no longer exists falls back cleanly.
	t.Setenv(EnvVar, "")
	t.Setenv("TMPDIR", "")
	SetDefaultBase(filepath.Join(t.TempDir(), "missing-parent", ".rhiza-tmp"))
	dir4, err := MkdirTemp("rhiza-fallback-*")
	if err != nil {
		t.Fatalf("MkdirTemp fallback: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir4) })
	if filepath.Dir(dir4) != filepath.Clean(os.TempDir()) {
		t.Fatalf("expected fallback under %s, got %s", os.TempDir(), dir4)
	}
}
