package node

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestPersistentVoterDiskCheckpointRevalidatesPreparedFiles(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	configs := persistentVoterConfigs(t)
	var voters []*Node
	for i := range configs {
		n := New(&configs[i])
		if err := n.Open(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := n.Shutdown(); err != nil {
				t.Error(err)
			}
		})
		voters = append(voters, n)
	}
	wait := func(ok func() bool) {
		t.Helper()
		for !ok() {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	for _, v := range voters {
		wait(v.Ready)
	}
	n := voters[0]
	var cut quepaxa.Slot
	for _, key := range []string{"before", "after"} {
		ack, err := n.server.KVPut(ctx, network.KVMutationRequest{Key: key, RequestID: key, Value: []byte(key)})
		if err != nil {
			t.Fatal(err)
		}
		if cut == 0 {
			cut = quepaxa.Slot(ack.Slot)
		}
	}
	wait(func() bool { return n.material.Tip() > uint64(cut) })
	seal, err := n.diskSeal(cut)
	if err != nil {
		t.Fatal(err)
	}
	prepare := func() error { return n.prepareDiskCheckpoint(ctx, n.diskCoordinator(), seal) }
	if err := prepare(); err != nil {
		t.Fatal(err)
	}
	files, err := n.diskFiles(seal)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := n.openMaterializer(filepath.Join(t.TempDir(), "sqlite.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	if err := restored.RestoreCheckpoint(ctx, files); err != nil {
		t.Fatal(err)
	}
	if restored.Tip() != uint64(cut) || n.material.Tip() <= restored.Tip() {
		t.Fatal("did not isolate historical cut")
	}
	if err := os.Remove(files[0].Path); err != nil {
		t.Fatal(err)
	}
	if err := n.core.RequirePreparedCheckpoint(seal); err != nil {
		t.Fatal(err)
	}
	if err := prepare(); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("prepared marker hid missing file: %v", err)
	}
	if err := n.recoverDiskCheckpoint(ctx); err == nil {
		t.Fatal("restart accepted incomplete prepared root")
	}
	if n.core.CompactionFloor() != 0 {
		t.Fatal("unsealed cut reclaimed WAL")
	}
}
