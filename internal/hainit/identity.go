package hainit

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/mrchypark/rhiza/pkg/managedbootstrap"
)

func prepareIdentityFile(filename, clusterID, nodeID string) (string, error) {
	if clusterID == "" || nodeID == "" {
		return "", errors.New("cluster and node identity are required")
	}
	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		return "", err
	}
	want := managedbootstrap.IdentityFile{Version: 1, ClusterID: clusterID, NodeID: nodeID, Token: hex.EncodeToString(secret[:])}
	data, err := json.Marshal(want)
	if err != nil {
		return "", err
	}
	f, err := os.CreateTemp(filepath.Dir(filename), ".rhiza-identity-*")
	if err != nil {
		return "", fmt.Errorf("create temporary identity: %w", err)
	}
	tmp := f.Name()
	var resultErr error
	defer func() { resultErr = errors.Join(resultErr, os.Remove(tmp)) }()
	_, writeErr := f.Write(data)
	if writeErr == nil {
		writeErr = f.Sync()
	}
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return "", fmt.Errorf("persist identity: %w", err)
	}
	if err := os.Link(tmp, filename); err != nil && !errors.Is(err, os.ErrExist) {
		return "", fmt.Errorf("publish identity: %w", err)
	}
	token, err := managedbootstrap.ReadIdentityFile(filename, clusterID, nodeID)
	if err != nil {
		return "", err
	}
	dir, err := os.Open(filepath.Dir(filename))
	if err != nil {
		return "", err
	}
	if err := errors.Join(dir.Sync(), dir.Close()); err != nil {
		return "", fmt.Errorf("sync identity directory: %w", err)
	}
	return token, resultErr
}
