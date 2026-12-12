package node

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/thanos-io/objstore"
)

func TestPersistentDiskInterruptedProvisioning(t *testing.T) {
	if target := os.Getenv("RHIZA_TEST_INTERRUPT_PVC_TARGET"); target != "" {
		_, err := provisionPersistentVoter(target, func(staging string) (types.NodeID, error) {
			if _, err := PreparePersistentVoter(staging); err != nil {
				return "", err
			}
			// Simulate process loss after WAL close and before publication.
			os.Exit(42)
			return "", nil
		})
		t.Fatalf("expected interruption before publication, got %v", err)
	}
	root := t.TempDir()
	target := filepath.Join(root, "rhiza")
	cmd := exec.Command(os.Args[0], "-test.run=^TestPersistentDiskInterruptedProvisioning$")
	cmd.Env = append(os.Environ(), "RHIZA_TEST_INTERRUPT_PVC_TARGET="+target)
	if out, err := cmd.CombinedOutput(); err == nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 42 {
		t.Fatalf("interrupted init: %v: %s", err, out)
	}
	if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("interrupted init exposed its target: %v", err)
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected one abandoned staging directory: %v", err)
	}
	staged, err := PersistentVoterID(filepath.Join(root, entries[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	id, err := PrepareOrInspectPersistentVoter(target)
	if err != nil || id == staged {
		t.Fatalf("retry failed or adopted unpublished identity: %v", err)
	}
	if again, err := PrepareOrInspectPersistentVoter(target); err != nil || again != id {
		t.Fatalf("published identity changed on restart: %v", err)
	}
}

func TestPersistentDiskConcurrentPublication(t *testing.T) {
	for _, empty := range []bool{true, false} {
		root := t.TempDir()
		target := filepath.Join(root, "rhiza")
		var winner types.NodeID
		_, err := provisionPersistentVoter(target, func(staging string) (types.NodeID, error) {
			id, err := PreparePersistentVoter(staging)
			if err != nil {
				return "", err
			}
			// Force a second creator to win the race after the absence check.
			if empty {
				err = os.Mkdir(target, 0700)
			} else {
				winner, err = PrepareOrInspectPersistentVoter(target)
			}
			return id, err
		})
		if !errors.Is(err, os.ErrExist) {
			t.Fatalf("overwrote concurrent destination or unexpected error: %v", err)
		}
		id, err := PrepareOrInspectPersistentVoter(target)
		if empty {
			if !errors.Is(err, ErrVoterStateLost) {
				t.Fatalf("reissued existing empty disk: %v", err)
			}
		} else if err != nil || id != winner {
			t.Fatalf("changed winning disk identity: %v", err)
		}
		if entries, err := os.ReadDir(root); err != nil || len(entries) != 1 {
			t.Fatalf("losing staging directory leaked: %v", err)
		}
	}
}

func TestPersistentDiskRegistration(t *testing.T) {
	root := t.TempDir()
	var ids []types.NodeID
	for _, name := range []string{"a", "b", "c"} {
		dir := filepath.Join(root, name)
		id, err := PrepareOrInspectPersistentVoter(dir)
		if err != nil {
			t.Fatal(err)
		}
		if again, err := PrepareOrInspectPersistentVoter(dir); err != nil || again != id {
			t.Fatalf("retained identity: %v, changed=%t", err, again != id)
		}
		ids = append(ids, id)
	}
	config := voterTestConfig(t)
	cluster, err := PersistentClusterID(ids)
	if err != nil {
		t.Fatal(err)
	}
	config.DataDir, config.NodeID, config.ClusterID = filepath.Join(root, "a"), ids[0], types.ClusterID(cluster)
	config.ObjStoreDurability = types.ObjectStoreDurabilityBeforeAck
	for i, id := range ids {
		config.Members[i] = peerMember(cluster, id, "test-"+string(id))
		config.Members[i].WALIdentity = string(id)
	}
	bucket := objstore.NewInMemBucket()
	disk := *config
	disk.NodeID, disk.DataDir = ids[1], filepath.Join(root, "b")
	disk.ObjStoreBucket, disk.ObjStoreProvider = "", ""
	state, err := loadVoterIdentity(&disk)
	if err != nil {
		t.Fatal(err)
	}
	wal, err := qlog.Open(filepath.Join(disk.DataDir, "qlog"))
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(bindPersistentRoster(&disk, wal, state), wal.Close()); err != nil {
		t.Fatal(err)
	}
	disk.ObjStoreBucket, disk.ObjStoreProvider = config.ObjStoreBucket, config.ObjStoreProvider
	if err := registerTestVoter(t, &disk, bucket, false); !errors.Is(err, ErrVoterStateLost) {
		t.Fatalf("disk-only voter converted to remote: %v", err)
	}
	for range 2 {
		if err := registerTestVoter(t, config, bucket, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := registerTestVoter(t, config, objstore.NewInMemBucket(), false); !errors.Is(err, ErrVoterStateLost) {
		t.Fatalf("missing original remote membership accepted: %v", err)
	}
	if err := os.Rename(filepath.Join(config.DataDir, "qlog"), filepath.Join(root, "held")); err != nil {
		t.Fatal(err)
	}
	if _, err := PrepareOrInspectPersistentVoter(config.DataDir); !errors.Is(err, ErrVoterStateLost) {
		t.Fatalf("reprovisioned existing disk after WAL loss: %v", err)
	}
}
