package scratchdir

import (
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
)

const EnvVar = "RHIZA_TEMP_DIR"

var defaultBase atomic.Pointer[string]

// SetDefaultBase registers a fallback parent directory for internal Rhiza
// temporary verification/sort directories (for example, /var/lib/rhiza/.rhiza-tmp
// on managed NoPVC pods where /tmp is capped to a small EmptyDir).
//
// Precedence in MkdirTemp:
//  1. RHIZA_TEMP_DIR environment variable (explicit override)
//  2. TMPDIR environment variable (standard Go/OS override, including tests)
//  3. Registered defaultBase, if its parent directory currently exists
//  4. Standard os.TempDir()
func SetDefaultBase(dir string) {
	cleaned := strings.TrimSpace(dir)
	if cleaned == "" {
		defaultBase.Store(nil)
		return
	}
	cleaned = filepath.Clean(cleaned)
	defaultBase.Store(&cleaned)
}

// MkdirTemp creates a temporary directory using Rhiza's scratch-directory
// precedence rules so managed pods with a large rhiza-data volume do not
// overflow a small /tmp EmptyDir during SQL evidence or read-only verification.
func MkdirTemp(pattern string) (string, error) {
	if envDir := strings.TrimSpace(os.Getenv(EnvVar)); envDir != "" {
		if err := os.MkdirAll(envDir, 0o700); err != nil {
			return "", err
		}
		return os.MkdirTemp(envDir, pattern)
	}
	if strings.TrimSpace(os.Getenv("TMPDIR")) != "" {
		return os.MkdirTemp("", pattern)
	}
	if p := defaultBase.Load(); p != nil && *p != "" {
		parent := filepath.Dir(*p)
		if info, err := os.Stat(parent); err == nil && info.IsDir() {
			if err := os.MkdirAll(*p, 0o700); err == nil {
				return os.MkdirTemp(*p, pattern)
			}
		}
	}
	return os.MkdirTemp("", pattern)
}
