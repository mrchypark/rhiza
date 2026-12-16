package node

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestPersistentVoterDiskCheckpointInstallFailureRequiresReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	voters, open := openDiskCheckpointVoters(t, ctx)
	wait := func(stage string, ready func() bool) {
		t.Helper()
		for !ready() {
			select {
			case <-ctx.Done():
				t.Fatalf("%s: %v", stage, ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	const key = "install-failure"
	put := func(value string) uint64 {
		t.Helper()
		ack, err := voters[1].server.KVPut(ctx, network.KVMutationRequest{Key: key, RequestID: value, Value: []byte(value)})
		if err != nil || ack.Slot == 0 {
			t.Fatalf("write %s: %+v err=%v", value, ack, err)
		}
		return ack.Slot
	}
	initial := put("old")
	wait("old value applied", func() bool { return voters[0].material.Tip() >= initial })
	config := voters[0].config
	stop := func() {
		t.Helper()
		if err := voters[0].Shutdown(); err != nil {
			t.Fatal(err)
		}
		voters[0] = nil
	}
	start := func() *Node {
		t.Helper()
		next := New(config)
		if err := open(next); err != nil {
			t.Fatal(err)
		}
		voters[0] = next
		return next
	}
	stop()
	cut := put("new")
	for _, n := range voters[1:] {
		wait("quorum applied", func() bool { return n.material.Tip() >= cut })
	}
	if err := voters[1].advanceDiskCheckpoint(ctx, true); err != nil {
		t.Fatal(err)
	}
	blocker := filepath.Join(config.DataDir, "sqlite.db.restore-backup")
	for _, n := range voters[1:] {
		wait("quorum compacted", func() bool { return uint64(n.core.CompactionFloor()) >= cut })
		// A stale backup prevents only the live install. The separately
		// staged restore probe and the replacement WAL must both succeed.
		n.server.SetDiskCheckpointFetch(func(ctx context.Context, sender quepaxa.NodeID, request []byte) ([]byte, error) {
			if len(request) == 0 {
				if err := os.WriteFile(blocker, nil, 0600); err != nil {
					return nil, err
				}
			}
			return n.serveDiskCheckpoint(ctx, sender, request)
		})
	}
	failed := start()
	wait("failed live install", func() bool {
		failed.replayMu.Lock()
		defer failed.replayMu.Unlock()
		return failed.diskRecoveryErr != nil
	})
	if failed.Ready() || uint64(failed.core.CompactionFloor()) < cut || failed.material.Tip() != initial {
		t.Fatalf("wrong fault boundary: ready=%v floor=%d materialized=%d", failed.Ready(), failed.core.CompactionFloor(), failed.material.Tip())
	}
	read := network.KVGetRequest{Key: key, Consistency: "local"}
	if got, err := failed.server.KVGet(ctx, read); err == nil || got.Found {
		t.Fatalf("unsafe local read after failed install: %+v err=%v", got, err)
	}
	if err := failed.replayLocalDecisions(ctx); err == nil || !strings.Contains(err.Error(), "stale SQLite restore backup exists") {
		t.Fatalf("suffix replay did not preserve installation failure: %v", err)
	}
	stop()
	for _, n := range voters[1:] {
		n.server.SetDiskCheckpointFetch(n.serveDiskCheckpoint)
	}
	if err := os.Remove(blocker); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	suffix := put("suffix")
	reopened := start()
	wait("installed WAL and suffix", func() bool { return reopened.Ready() && reopened.material.Tip() >= suffix })
	got, err := reopened.server.KVGet(ctx, read)
	if err != nil || !got.Found || string(got.Value) != "suffix" {
		t.Fatalf("reopen read: %+v err=%v", got, err)
	}
	status, err := reopened.server.RequestStatus(ctx, network.RequestStatusRequest{Kind: "kv", RequestID: "new"})
	if err != nil || status.Receipt == nil || status.Receipt.Slot != cut {
		t.Fatalf("lost installed checkpoint receipt: %+v err=%v", status, err)
	}
}
