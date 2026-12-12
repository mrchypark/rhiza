package node

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/thanos-io/objstore"
)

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
