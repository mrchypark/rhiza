package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza"
)

func TestPVCInit(t *testing.T) {
	for _, env := range os.Environ() {
		name, _, _ := strings.Cut(env, "=")
		if strings.HasPrefix(name, "RHIZA_") {
			t.Setenv(name, "")
		}
	}
	root := t.TempDir()
	roster := filepath.Join(root, "roster.json")
	output := filepath.Join(root, "config.json")
	message := filepath.Join(root, "termination")
	var ids []string
	dirs := []string{filepath.Join(root, "a"), filepath.Join(root, "b"), filepath.Join(root, "c")}
	for _, dir := range dirs {
		if err := preparePVC(dir, message); err != nil {
			t.Fatal(err)
		}
		id, err := os.ReadFile(message)
		if err != nil || len(id) != 64 {
			t.Fatalf("identity: %v", err)
		}
		ids = append(ids, string(id))
	}
	raw, _ := json.Marshal(ids)
	if err := os.WriteFile(roster, raw, 0600); err != nil {
		t.Fatal(err)
	}
	seed := strings.Repeat("x", 32)
	t.Setenv("RHIZA_PVC_PEER_TOKEN", seed)
	t.Setenv("RHIZA_PVC_PEER_PORT", "8822")
	t.Setenv("RHIZA_PVC_SERVICE", "peers")
	var first rhiza.Config
	for i, dir := range dirs {
		t.Setenv("POD_NAME", fmt.Sprintf("my-set-%d", i))
		if err := awaitPVC(dir, roster, output); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(output)
		if err != nil || strings.Contains(string(data), seed) {
			t.Fatalf("unsafe handoff: %v", err)
		}
		var cfg rhiza.Config
		if err := json.Unmarshal(data, &cfg); err != nil {
			t.Fatal(err)
		}
		if cfg.Local || cfg.NodeID != ids[i] || cfg.DataDir != dir || len(cfg.Members) != 3 || cfg.PeerToken == "" {
			t.Fatal("incorrect voter configuration")
		}
		if i == 0 {
			first = cfg
		}
		if first.ClusterID != cfg.ClusterID || first.Members[i].PeerURL != fmt.Sprintf("quic://my-set-%d.peers:8822", i) || first.Members[i].PublicKey != rhiza.PeerPublicKey(cfg.ClusterID, cfg.NodeID, cfg.PeerToken) {
			t.Fatal("inconsistent public membership")
		}
	}
	if err := awaitPVC(dirs[0], roster, output); err == nil {
		t.Fatal("accepted swapped disk")
	}
	t.Setenv("POD_NAME", "my-set-0")
	for _, key := range []string{"RHIZA_FILESYSTEM_DIR", "RHIZA_OBJSTORE_DIR", "RHIZA_OBJSTORE_PROVIDER"} {
		t.Run(key, func(t *testing.T) {
			value := "/data/archive"
			if key == "RHIZA_OBJSTORE_PROVIDER" {
				value = "filesystem"
			}
			t.Setenv(key, value)
			target := filepath.Join(t.TempDir(), "config.json")
			err := awaitPVC(dirs[0], roster, target)
			_, statErr := os.Stat(target)
			if err == nil || !os.IsNotExist(statErr) {
				t.Fatal("published a local filesystem archive as shared storage")
			}
		})
	}
	for key, value := range map[string]string{
		"PREFIX": "archive", "ACCESS_KEY": "test-key", "SECRET_KEY": "test-secret",
		"SERVICE_ACCOUNT": "test-service", "AZURE_CONNECTION_STRING": "test-connection",
		"ENDPOINT": "localhost:9010", "PROVIDER": "s3", "BUCKET": "archive",
		"DURABILITY": "async", "SYNC_INTERVAL": "1m", "INSECURE": "false",
	} {
		t.Run("incomplete-"+key, func(t *testing.T) {
			t.Setenv("RHIZA_OBJSTORE_"+key, value)
			target := filepath.Join(t.TempDir(), "config.json")
			err := awaitPVC(dirs[0], roster, target)
			if err == nil || !strings.Contains(err.Error(), "persistent object storage requires") {
				t.Fatalf("expected incomplete storage rejection for %s", key)
			}
			if _, err := os.Stat(target); !os.IsNotExist(err) {
				t.Fatal("published handoff for incomplete object storage")
			}
		})
	}
	for _, provider := range []string{"s3", "gcs", "azure"} {
		t.Run(provider, func(t *testing.T) {
			t.Setenv("RHIZA_OBJSTORE_PROVIDER", provider)
			t.Setenv("RHIZA_OBJSTORE_BUCKET", "test-bucket")
			t.Setenv("RHIZA_OBJSTORE_PREFIX", "test-prefix")
			for _, override := range []string{"", "async", "before-ack"} {
				t.Setenv("RHIZA_OBJSTORE_DURABILITY", override)
				if err := awaitPVC(dirs[0], roster, output); err != nil {
					t.Fatal(err)
				}
				data, err := os.ReadFile(output)
				if err != nil {
					t.Fatal(err)
				}
				var cfg rhiza.Config
				if err := json.Unmarshal(data, &cfg); err != nil {
					t.Fatal(err)
				}
				want := rhiza.ObjectStoreDurabilityBeforeAck
				if override == "async" {
					want = rhiza.ObjectStoreDurabilityAsync
				}
				if cfg.ObjStoreProvider != provider || cfg.ObjStoreBucket != "test-bucket" || cfg.ObjStorePrefix != "test-prefix" || cfg.ObjStoreDurability != want {
					t.Fatalf("remote storage handoff mismatch for durability override %q", override)
				}
			}
		})
	}
}
