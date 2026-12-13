package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/node"
)

// prepare-pvc reports only the public voter ID. A different disk receives a
// different ID, which cannot pass the existing cluster's ordinal check.
func preparePVC(dir, message string) error {
	id, err := node.PrepareOrInspectPersistentVoter(dir)
	if err != nil {
		return err
	}
	return os.WriteFile(message, []byte(id), 0600)
}

// await-pvc runs with the private seed mounted only in this init container.
// The application receives only its own derived token and public membership.
func awaitPVC(dir, roster, output string) error {
	// An optional ConfigMap mount lets all the first init containers finish
	// before the controller can publish the immutable roster.
	deadline := time.Now().Add(5 * time.Minute)
	raw, err := os.ReadFile(roster)
	for errors.Is(err, os.ErrNotExist) && time.Now().Before(deadline) {
		time.Sleep(time.Second)
		raw, err = os.ReadFile(roster)
	}
	if err != nil {
		return err
	}
	var ids []rhiza.NodeID
	if err := json.Unmarshal(raw, &ids); err != nil || len(ids) < 3 || len(ids) > 64 {
		return errors.New("invalid persistent roster")
	}
	id, err := node.PersistentVoterID(dir)
	if err != nil {
		return err
	}
	cfg, err := rhiza.ConfigFromEnv()
	if err != nil {
		return err
	}
	// Each voter mounts a private claim, never a shared filesystem.
	if cfg.ObjStoreDir != "" || strings.EqualFold(strings.TrimSpace(cfg.ObjStoreProvider), rhiza.ObjectStoreProviderFilesystem) {
		return errors.New("persistent voters require remote object storage or disk-only mode")
	}
	// ConfigFromEnv fills tuning defaults even without a store. Check explicit
	// inputs instead so a partial Secret never silently selects disk-only HA.
	for _, entry := range os.Environ() {
		key, value, _ := strings.Cut(entry, "=")
		if !strings.HasPrefix(key, "RHIZA_OBJSTORE_") || value == "" {
			continue
		}
		switch cfg.ObjStoreProvider {
		case rhiza.ObjectStoreProviderS3, rhiza.ObjectStoreProviderGCS, rhiza.ObjectStoreProviderAzure:
		default:
			return errors.New("persistent object storage requires an explicit remote provider")
		}
		if strings.TrimSpace(cfg.ObjStoreBucket) == "" {
			return errors.New("persistent object storage requires a bucket")
		}
		if os.Getenv("RHIZA_OBJSTORE_DURABILITY") == "" {
			cfg.ObjStoreDurability = rhiza.ObjectStoreDurabilityBeforeAck
		}
		break
	}
	pod, service := os.Getenv("POD_NAME"), os.Getenv("RHIZA_PVC_SERVICE")
	port := os.Getenv("RHIZA_PVC_PEER_PORT")
	seed := os.Getenv("RHIZA_PVC_PEER_TOKEN")
	prefix, ordinal, ok := splitOrdinal(pod)
	if !ok || ordinal >= len(ids) || ids[ordinal] != id {
		return errors.New("persistent disk does not match frozen ordinal")
	}
	if p, err := strconv.Atoi(port); err != nil || p < 1 || p > 65535 || service == "" || len(seed) < 32 {
		return errors.New("invalid persistent service, peer port or peer seed")
	}
	if cfg.Local || cfg.Learner != nil || cfg.EnableReconfiguration || len(cfg.Members) != 0 || cfg.PeerToken != "" {
		return errors.New("incompatible persistent runtime configuration")
	}
	cfg.ClusterID, err = node.PersistentClusterID(ids)
	if err != nil {
		return err
	}
	cfg.NodeID, cfg.DataDir, cfg.PeerAddr = string(id), dir, net.JoinHostPort("0.0.0.0", port)
	for i, voter := range ids {
		mac := hmac.New(sha256.New, []byte(seed))
		fmt.Fprintf(mac, "rhiza-pvc-peer\x00%s\x00%s", cfg.ClusterID, voter)
		token := hex.EncodeToString(mac.Sum(nil))
		host := fmt.Sprintf("%s-%d.%s", prefix, i, service)
		cfg.Members = append(cfg.Members, rhiza.Member{ID: voter, WALIdentity: string(voter),
			PeerURL: "quic://" + net.JoinHostPort(host, port), PublicKey: rhiza.PeerPublicKey(cfg.ClusterID, string(voter), token)})
		if voter == id {
			cfg.PeerToken = token
		}
	}
	f, err := os.CreateTemp(filepath.Dir(output), ".config-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := errors.Join(json.NewEncoder(f).Encode(cfg), f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), output)
}

func splitOrdinal(pod string) (string, int, bool) {
	i := strings.LastIndexByte(pod, '-')
	if i < 1 {
		return "", 0, false
	}
	n, err := strconv.Atoi(pod[i+1:])
	return pod[:i], n, err == nil && n >= 0 && strconv.Itoa(n) == pod[i+1:]
}
