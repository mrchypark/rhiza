package node

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"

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
	if err := os.Mkdir(dataDir, 0700); err == nil {
		return PreparePersistentVoter(dataDir)
	} else if !errors.Is(err, os.ErrExist) {
		return "", err
	}
	return PersistentVoterID(dataDir)
}
