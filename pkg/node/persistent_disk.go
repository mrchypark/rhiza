package node

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/mrchypark/rhiza/internal/atomicdir"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/qlog"
)

// PersistentVoterID inspects an existing, offline voter disk. It never creates
// a WAL, binds a new identity, or grants voting rights.
func PersistentVoterID(dataDir string) (id types.NodeID, err error) {
	local, err := loadVoterIdentity(&types.ExecutionConfig{DataDir: dataDir})
	if err != nil {
		return "", err
	}
	if local.identity == nil || local.identity.Node != local.identity.Nonce {
		return "", fmt.Errorf("%w: missing persistent voter identity", ErrVoterStateLost)
	}
	wal, err := qlog.OpenReadOnly(filepath.Join(dataDir, "qlog"))
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, wal.Close()) }()
	raw, ok := wal.Identity()
	if !ok || hex.EncodeToString(raw) != local.identity.Node {
		return "", fmt.Errorf("%w: persistent voter WAL mismatch", ErrVoterStateLost)
	}
	return types.NodeID(local.identity.Node), nil
}

// PrepareOrInspectPersistentVoter handles a new PVC subdirectory or validates
// a retained disk. An existing, even empty, data directory cannot opt back
// into provisioning. The caller must compare the ID to a frozen roster.
func PrepareOrInspectPersistentVoter(dataDir string) (types.NodeID, error) {
	return provisionPersistentVoter(dataDir, PreparePersistentVoter)
}

func provisionPersistentVoter(dataDir string, prepare func(string) (types.NodeID, error)) (types.NodeID, error) {
	if info, err := os.Lstat(dataDir); err == nil {
		if !info.IsDir() {
			return "", fmt.Errorf("%w: expected persistent data directory", ErrVoterStateLost)
		}
		return PersistentVoterID(dataDir)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	// Only the published directory counts. A killed init may leave an
	// incomplete sibling; never adopt it or remove another init's staging.
	parent, err := filepath.Abs(filepath.Dir(dataDir))
	if err != nil {
		return "", err
	}
	parent, err = filepath.EvalSymlinks(parent)
	if err != nil {
		return "", err
	}
	staging, err := os.MkdirTemp(parent, ".voter-init-*")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(staging)
	id, err := prepare(staging)
	if err != nil {
		return "", err
	}
	if err := atomicdir.RenameNoReplace(staging, filepath.Join(parent, filepath.Base(dataDir))); err != nil {
		return "", err
	}
	return id, nil
}
