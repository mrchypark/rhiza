package node

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

// Kill the entire three-voter process after compaction, without Shutdown or a
// remote archive. Only the independently persisted disks can satisfy reopen.
func TestPersistentVoterDiskCheckpointCrash(t *testing.T) {
	const childEnv = "RHIZA_TEST_DISK_CHECKPOINT_CHILD"
	const count = 10
	var input struct {
		Configs []types.ExecutionConfig
		Marker  string
	}
	var slots [count + 2]uint64
	child := os.Getenv(childEnv) == "1"
	if child {
		if err := json.NewDecoder(os.Stdin).Decode(&input); err != nil {
			t.Fatal(err)
		}
	} else {
		input.Marker = filepath.Join(t.TempDir(), "compacted")
		input.Configs = persistentVoterConfigs(t)
		for i := range input.Configs {
			input.Configs[i].MaxWALBytes = 1 << 20
			input.Configs[i].CheckpointInterval = time.Second
		}
		// Stop the old fixed coordinator, not just an arbitrary follower.
		for i := range 2 {
			if input.Configs[i].NodeID < input.Configs[2].NodeID {
				input.Configs[i], input.Configs[2] = input.Configs[2], input.Configs[i]
			}
		}
		payload, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPersistentVoterDiskCheckpointCrash$", "-test.v")
		cmd.Env = append(os.Environ(), childEnv+"=1")
		cmd.Stdin = bytes.NewReader(payload)
		var log bytes.Buffer
		cmd.Stdout, cmd.Stderr = &log, &log
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		if err := awaitLocalNodeCrashBoundary(cmd, input.Marker, "", 45*time.Second); err != nil {
			t.Fatalf("%v\n%s", err, log.String())
		}
		t.Log(log.String())
		data, err := os.ReadFile(input.Marker)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, &slots); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	var voters [3]*Node
	stop := func(i int) {
		if voters[i] != nil {
			if err := voters[i].Shutdown(); err != nil {
				t.Error(err)
			}
			voters[i] = nil
		}
	}
	defer func() {
		for i := range voters {
			stop(i)
		}
	}()
	start := func(i int) error {
		voters[i] = New(&input.Configs[i])
		return voters[i].Open(ctx)
	}
	wait := func(n *Node, done func() bool) {
		t.Helper()
		for !done() {
			select {
			case <-ctx.Done():
				t.Fatalf("deadline: applied=%d tip=%d floor=%d wal=%+v", n.material.Tip(), n.core.Tip(), n.core.CompactionFloor(), n.wal.Capacity())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	// A crash can leave a recorded but uncertified slot. Open starts the
	// peer listener, then may need a quorum before it can return.
	var opening sync.WaitGroup
	var openErr [len(voters)]error
	for i := range voters {
		opening.Go(func() { openErr[i] = start(i) })
	}
	opening.Wait()
	for i, err := range openErr {
		if err != nil {
			t.Fatalf("open voter %d: %v", i, err)
		}
	}
	for _, n := range voters {
		wait(n, n.Ready)
	}
	request := func(i int) network.KVMutationRequest {
		key := fmt.Sprintf("disk-checkpoint-%d", i)
		return network.KVMutationRequest{Key: key, RequestID: key, Value: bytes.Repeat([]byte{byte(i + 1)}, 16<<10)}
	}
	verify := func(j, last int) {
		t.Helper()
		n := voters[j]
		wait(n, func() bool { return n.material.Tip() >= slots[last] })
		for i, slot := range slots[:last+1] {
			r := request(i)
			got, err := n.server.KVGet(ctx, network.KVGetRequest{Key: r.Key, Consistency: "local"})
			if err != nil || !got.Found || !bytes.Equal(got.Value, r.Value) {
				t.Fatalf("voter %d lost %s: %v", j, r.Key, err)
			}
			status, err := n.server.RequestStatus(ctx, network.RequestStatusRequest{Kind: "kv", RequestID: r.RequestID})
			if err != nil || slot == 0 || status.State != string(types.MutationCommitted) || status.Receipt == nil || status.Receipt.Slot != slot {
				t.Fatalf("voter %d receipt %s: %+v err=%v, want slot %d", j, r.Key, status, err, slot)
			}
		}
	}
	if !child {
		for j, n := range voters {
			if uint64(n.core.CompactionFloor()) < slots[count-1] {
				t.Fatalf("voter %d lost checkpoint floor", j)
			}
			verify(j, count+1)
		}
		replay, err := voters[1].server.KVPut(ctx, request(0))
		if err != nil || replay.Slot != slots[0] {
			t.Fatalf("compacted request replay: slot=%d want=%d err=%v", replay.Slot, slots[0], err)
		}
		return
	}
	put := func(i int) {
		t.Helper()
		ack, err := voters[0].server.KVPut(ctx, request(i))
		if err != nil || ack.Status != types.MutationCommitted {
			t.Fatalf("write %d: %+v err=%v", i, ack, err)
		}
		slots[i] = ack.Slot
	}
	stop(2)
	physical := func(i int) int64 { return diskSegmentBytes(t, input.Configs[i].DataDir) }
	var peak [2]int64
	for i := range count {
		put(i)
		for j := range peak {
			peak[j] = max(peak[j], physical(j))
		}
	}
	// Neither peer can supply a complete log when the third voter returns.
	for i, n := range voters[:2] {
		wait(n, func() bool { return n.Ready() && uint64(n.core.CompactionFloor()) >= slots[count-1] })
		wait(n, func() bool { size := physical(i); return size > 0 && size < peak[i] && n.wal.Bytes() < peak[i] })
		t.Logf("voter 2 offline, voter %d WAL segment bytes %d -> %d, floor=%d", i, peak[i], physical(i), n.core.CompactionFloor())
	}
	put(count)
	if err := start(2); err != nil {
		t.Fatalf("reopen laggard: %v", err)
	}
	laggard := voters[2]
	wait(laggard, func() bool { return laggard.Ready() && uint64(laggard.core.CompactionFloor()) >= slots[count-1] })
	verify(2, count)
	put(count + 1)
	data, err := json.Marshal(slots)
	if err != nil {
		t.Fatal(err)
	}
	// The parent can kill us as soon as the marker exists.
	if err := os.WriteFile(input.Marker+".tmp", data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(input.Marker+".tmp", input.Marker); err != nil {
		t.Fatal(err)
	}
	<-ctx.Done()
	t.Fatal("parent did not kill the child")
}

func diskSegmentBytes(t *testing.T, dataDir string) int64 {
	t.Helper()
	files, err := os.ReadDir(filepath.Join(dataDir, "qlog"))
	if err != nil {
		t.Fatal(err)
	}
	var size int64
	for _, file := range files {
		if filepath.Ext(file.Name()) != ".log" {
			continue
		}
		info, err := file.Info()
		if os.IsNotExist(err) {
			continue // replaced by a concurrent compaction
		}
		if err != nil {
			t.Fatal(err)
		}
		size += info.Size()
	}
	return size
}

func TestPersistentVoterDiskCheckpointCycles(t *testing.T) {
	const limit = 1 << 20
	const perCycle = 10
	const valueSize = 16 << 10
	const cycles = limit/(perCycle*valueSize) + 1
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	configs := persistentVoterConfigs(t)
	var voters [3]*Node
	stop := func() {
		for i, n := range voters {
			if n != nil {
				if err := n.Shutdown(); err != nil {
					t.Error(err)
				}
				voters[i] = nil
			}
		}
	}
	defer stop()
	wait := func(n *Node, ready func() bool) {
		t.Helper()
		for !ready() {
			select {
			case <-ctx.Done():
				t.Fatalf("checkpoint deadline: applied=%d tip=%d floor=%d wal=%+v", n.material.Tip(), n.core.Tip(), n.core.CompactionFloor(), n.wal.Capacity())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	start := func() {
		t.Helper()
		for i := range configs {
			configs[i].MaxWALBytes = limit
			configs[i].CheckpointInterval = time.Second
			voters[i] = New(&configs[i])
			if err := voters[i].Open(ctx); err != nil {
				t.Fatalf("open voter %d: %v", i, err)
			}
		}
		for _, n := range voters {
			wait(n, n.Ready)
		}
	}
	start()
	request := func(i int) network.KVMutationRequest {
		key := fmt.Sprintf("disk-cycle-%d", i)
		return network.KVMutationRequest{Key: key, RequestID: key, Value: bytes.Repeat([]byte{byte(i + 1)}, valueSize)}
	}
	var slots []uint64
	// A quorum ACK need not include the third voter. Hold off checkpoint
	// preparation and truncation until every voter has applied the batch;
	// otherwise its entire WAL growth and rewrite can fall between samples.
	writeBatch := func(cycle int) (peak [3]int64) {
		t.Helper()
		if cycle == 0 {
			// Force one voter to miss every ACK-time sample.
			if err := voters[2].Shutdown(); err != nil {
				t.Fatal(err)
			}
			voters[2] = nil
		}
		for _, n := range voters {
			if n != nil {
				n.compactionMu.Lock()
				defer n.compactionMu.Unlock()
			}
		}
		for range perCycle {
			ack, err := voters[cycle%len(voters)].server.KVPut(ctx, request(len(slots)))
			if err != nil || ack.Status != types.MutationCommitted || ack.Slot == 0 {
				t.Fatalf("cycle %d write %d: %+v err=%v", cycle, len(slots), ack, err)
			}
			slots = append(slots, ack.Slot)
		}
		var offlineBytes int64
		if cycle == 0 {
			offlineBytes = diskSegmentBytes(t, configs[2].DataDir)
			n := New(&configs[2])
			voters[2] = n
			if err := n.Open(ctx); err != nil {
				t.Fatal(err)
			}
			n.compactionMu.Lock()
			defer n.compactionMu.Unlock()
		}
		last := slots[len(slots)-1]
		for i, n := range voters {
			wait(n, func() bool { return n.material.Tip() >= last })
			peak[i] = diskSegmentBytes(t, configs[i].DataDir)
		}
		if cycle == 0 {
			t.Logf("voter 2: offline at ACK=%d bytes, caught up before compaction=%d bytes", offlineBytes, peak[2])
			if peak[2] <= offlineBytes {
				t.Fatal("late voter did not record the missing batch before compaction")
			}
		}
		return peak
	}
	for cycle := range cycles {
		peak := writeBatch(cycle)
		last := slots[len(slots)-1]
		for i, n := range voters {
			var after int64
			t.Logf("cycle %d voter %d: last ACK=%d pre-compaction bytes=%d", cycle, i, last, peak[i])
			wait(n, func() bool {
				if uint64(n.core.CompactionFloor()) < last {
					return false
				}
				after = diskSegmentBytes(t, configs[i].DataDir)
				return after > 0 && after < peak[i] && n.wal.Bytes() < peak[i]
			})
			if capacity := n.wal.Capacity(); capacity.Limit != limit || capacity.Used > limit {
				t.Fatalf("voter %d exceeded or changed WAL limit: %+v", i, capacity)
			}
			t.Logf("cycle %d voter %d: segment bytes %d -> %d, floor=%d", cycle, i, peak[i], after, n.core.CompactionFloor())
		}
	}
	if written := len(slots) * valueSize; written <= limit {
		t.Fatalf("acknowledged payload %d must exceed WAL limit %d", written, limit)
	}
	stop()
	start()
	for i, n := range voters {
		if uint64(n.core.CompactionFloor()) < slots[len(slots)-1] {
			t.Fatalf("voter %d lost latest checkpoint on restart", i)
		}
		for j, slot := range slots {
			r := request(j)
			got, err := n.server.KVGet(ctx, network.KVGetRequest{Key: r.Key, Consistency: "local"})
			if err != nil || !got.Found || !bytes.Equal(got.Value, r.Value) {
				t.Fatalf("voter %d lost %s after restart: %v", i, r.Key, err)
			}
			status, err := n.server.RequestStatus(ctx, network.RequestStatusRequest{Kind: "kv", RequestID: r.RequestID})
			if err != nil || status.State != string(types.MutationCommitted) || status.Receipt == nil || status.Receipt.Slot != slot {
				t.Fatalf("voter %d receipt %s: %+v err=%v, want slot %d", i, r.Key, status, err, slot)
			}
		}
	}
}
