//go:build rhiza_local_testhooks

package network

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestAsyncLearnerACKsBeforeApplyAndWaitsForTip(t *testing.T) {
	cluster := newForegroundAPIPeers(t, t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Confirm default async mode is active on non-local servers.
	for id, srv := range cluster.servers {
		if !srv.isAsyncLearnedApply() {
			t.Fatalf("%s expected default async learned apply", id)
		}
	}

	var applyEvents atomic.Int32
	var responseWritten atomic.Int32
	restore := localtesthooks.Set(func(event string) {
		if strings.Contains(event, ":slot=1") && (strings.Contains(event, "node=n2:") || strings.Contains(event, "node=n3:")) {
			if strings.Contains(event, "phase=apply-start") || strings.Contains(event, "phase=apply-complete") {
				applyEvents.Add(1)
			}
			if strings.Contains(event, "phase=response-written") {
				responseWritten.Add(1)
			}
		}
	})
	defer restore()

	// Hold applyMu on both remote learners; OperationLearned must ACK without blocking on applyMu.
	cluster.servers["n2"].applyMu.Lock()
	cluster.servers["n3"].applyMu.Lock()

	kvItem, err := types.EncodeKVBatchItem(types.KVCommand{
		RequestID: "async-ack-1", Operation: "put", Key: "k1", Value: []byte("v1"), ObservedAtUnixMS: time.Now().UnixMilli(),
	})
	if err != nil {
		t.Fatal(err)
	}
	beforeSyncsN2 := cluster.wals[1].SyncCount()
	beforeSyncsN3 := cluster.wals[2].SyncCount()

	slot1, _, err := cluster.cores["n1"].Propose(ctx, types.AssembleKVBatch([][]byte{kvItem}))
	if err != nil || slot1 != 1 {
		t.Fatalf("Propose slot=%d err=%v", slot1, err)
	}

	// Learners must have ACKed without applying SQLite and with at most 1 fsync (Record), no 2nd fsync.
	if cluster.materials["n2"].Tip() != 0 || cluster.materials["n3"].Tip() != 0 {
		t.Fatalf("remote learners applied synchronously while applyMu was held: n2=%d n3=%d", cluster.materials["n2"].Tip(), cluster.materials["n3"].Tip())
	}
	if applyEvents.Load() != 0 {
		t.Fatalf("OperationLearned entered synchronous apply path: applyEvents=%d", applyEvents.Load())
	}
	if cluster.wals[1].SyncCount()-beforeSyncsN2 > 1 || cluster.wals[2].SyncCount()-beforeSyncsN3 > 1 {
		t.Fatalf("extra fsync in async learner: n2=%d n3=%d", cluster.wals[1].SyncCount()-beforeSyncsN2, cluster.wals[2].SyncCount()-beforeSyncsN3)
	}

	cluster.servers["n2"].applyMu.Unlock()
	cluster.servers["n3"].applyMu.Unlock()

	// Background async applier must converge every ACKing remote learner to slot 1 without extra fsyncs
	// (quorum SendDecision cancels the remaining learner RPC once 2-of-3 quorum succeeds).
	ackedLearners := make([]quepaxa.NodeID, 0, 2)
	for _, id := range []quepaxa.NodeID{"n2", "n3"} {
		if cluster.cores[id].Tip() >= 1 {
			ackedLearners = append(ackedLearners, id)
		}
	}
	if len(ackedLearners) == 0 {
		t.Fatalf("no remote learner ACKed slot 1: n2_core=%d n3_core=%d", cluster.cores["n2"].Tip(), cluster.cores["n3"].Tip())
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		allConverged := true
		for _, id := range ackedLearners {
			if cluster.materials[id].Tip() < 1 {
				allConverged = false
				break
			}
		}
		if allConverged {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	for _, id := range ackedLearners {
		if cluster.materials[id].Tip() != 1 {
			t.Fatalf("background async apply did not converge on %s (core_tip=%d): mat_tip=%d", id, cluster.cores[id].Tip(), cluster.materials[id].Tip())
		}
	}
	if cluster.wals[1].SyncCount()-beforeSyncsN2 > 1 || cluster.wals[2].SyncCount()-beforeSyncsN3 > 1 {
		t.Fatalf("background async apply triggered fsync #2: n2=%d n3=%d", cluster.wals[1].SyncCount()-beforeSyncsN2, cluster.wals[2].SyncCount()-beforeSyncsN3)
	}

	// Gap handling in async mode: drop slot 2 on n2 and n3, then propose slot 3.
	// OperationLearned must still wait in WaitTip until slot 2 is caught up, then ACK before apply.
	drops := make(chan string, 2)
	releaseDrop := make(chan struct{})
	var releaseOnce sync.Once
	releaseDrops := func() { releaseOnce.Do(func() { close(releaseDrop) }) }
	defer releaseDrops()

	waitingTip := make(chan struct{}, 2)
	restoreGap := localtesthooks.Set(func(event string) {
		if strings.Contains(event, "network:learned:phase=received:") && strings.Contains(event, ":slot=2") &&
			(strings.Contains(event, "node=n2:") || strings.Contains(event, "node=n3:")) {
			drops <- event
			<-releaseDrop
			runtime.Goexit()
		}
		if event == "core:wait-tip:waiting" {
			select {
			case waitingTip <- struct{}{}:
			default:
			}
		}
	})
	defer restoreGap()

	kv2, _ := types.EncodeKVBatchItem(types.KVCommand{RequestID: "async-gap-2", Operation: "put", Key: "k2", Value: []byte("v2")})
	failCtx, cancelFail := context.WithTimeout(ctx, 250*time.Millisecond)
	go func() { _, _, _ = cluster.cores["n1"].Propose(failCtx, types.AssembleKVBatch([][]byte{kv2})) }()
	for range 2 {
		<-drops
	}
	cancelFail()
	restoreGap()

	// Install WaitTip observer for slot 3.
	restoreTip := localtesthooks.Set(func(event string) {
		if event == "core:wait-tip:waiting" {
			select {
			case waitingTip <- struct{}{}:
			default:
			}
		}
	})
	defer restoreTip()

	kv3, _ := types.EncodeKVBatchItem(types.KVCommand{RequestID: "async-gap-3", Operation: "put", Key: "k3", Value: []byte("v3")})
	slot3Done := make(chan error, 1)
	go func() {
		_, _, err := cluster.cores["n1"].Propose(ctx, types.AssembleKVBatch([][]byte{kv3}))
		slot3Done <- err
	}()
	for range 2 {
		select {
		case <-waitingTip:
		case <-ctx.Done():
			t.Fatal("async OperationLearned did not enter WaitTip on prefix gap")
		}
	}
	select {
	case err := <-slot3Done:
		t.Fatalf("slot 3 ACKed while prefix gap existed: %v", err)
	default:
	}

	// Hold applyMu while catching up prefix concurrently; OperationLearned must ACK once Tip >= 3 even while applyMu is held.
	cluster.servers["n2"].applyMu.Lock()
	cluster.servers["n3"].applyMu.Lock()
	catchUpErrs := make(chan error, 2)
	for _, id := range []quepaxa.NodeID{"n2", "n3"} {
		go func(node quepaxa.NodeID) {
			catchUpErrs <- cluster.servers[node].catchUpFrom(ctx, "n1", 3, false)
		}(id)
	}
	for range 2 {
		if err := <-catchUpErrs; err != nil {
			t.Fatalf("catchUpFrom: %v", err)
		}
	}
	select {
	case err := <-slot3Done:
		if err != nil {
			t.Fatalf("slot 3 failed after prefix catch-up: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("slot 3 did not ACK after prefix catch-up while applyMu held")
	}
	if cluster.materials["n2"].Tip() >= 3 || cluster.materials["n3"].Tip() >= 3 {
		t.Fatalf("remote learners applied slot 3 while applyMu was held: n2=%d n3=%d", cluster.materials["n2"].Tip(), cluster.materials["n3"].Tip())
	}
	cluster.servers["n2"].applyMu.Unlock()
	cluster.servers["n3"].applyMu.Unlock()

	deadline = time.Now().Add(5 * time.Second)
	for (cluster.materials["n2"].Tip() < 3 && cluster.materials["n3"].Tip() < 3) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if cluster.materials["n2"].Tip() < 3 && cluster.materials["n3"].Tip() < 3 {
		t.Fatalf("no ACKing async learner converged through gap to 3: n2=%d n3=%d", cluster.materials["n2"].Tip(), cluster.materials["n3"].Tip())
	}
	_ = fmt.Sprintf("")
}
