package node

import (
	"context"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestManagedControlTimingWaitFields(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	deadline, _ := ctx.Deadline()
	sql := context.WithValue(ctx, managedSQLQueryDiagnosticKey{}, true)
	var timing managedControlTiming
	timing.start()
	var out strings.Builder
	defer log.SetOutput(log.Writer())
	log.SetOutput(&out)
	timing.report(new(managedControlBudget), "worker", "success", timing.started, nil)
	for _, tc := range []struct {
		ctx  context.Context
		at   time.Time
		kind managedWaitKind
		want string
	}{
		{sql, deadline.Add(-42 * time.Millisecond), managedWaitStart, "start sql_query=true deadline_budget_us=42000"},
		{ctx, deadline.Add(time.Second), managedWaitJoin, "join sql_query=false deadline_budget_us=0"},
		{context.WithValue(context.Background(), managedSQLQueryDiagnosticKey{}, "private"), deadline, managedWaitObserve, "observe sql_query=false deadline_budget_us=-1"},
	} {
		wait := managedWaitAt(tc.ctx, tc.at, tc.kind)
		timing.report(new(managedControlBudget), "waiter", "success", timing.started, &wait)
		if !strings.Contains(out.String(), "wait_kind="+tc.want) {
			t.Fatalf("missing %s: %s", tc.want, out.String())
		}
	}
	if timing.seq == 0 || strings.Count(out.String(), fmt.Sprintf("worker_seq=%d", timing.seq)) != 4 || strings.Contains(out.String(), "private") {
		t.Fatalf("unsafe or uncorrelated logs: %s", out.String())
	}
}

func TestManagedControlTimingJoinDeadlineDoesNotCancelOwner(t *testing.T) {
	// Isolate this non-parallel test from earlier samples in the same process.
	for _, b := range []*managedControlBudget{&managedControlLogs.worker, &managedControlLogs.waiter, &managedControlLogs.deadline} {
		fast, slow := b.fast.Swap(0), b.slow.Swap(0)
		t.Cleanup(func() {
			b.fast.Store(fast)
			b.slow.Store(slow)
		})
	}
	var out strings.Builder
	original := log.Writer()
	log.SetOutput(&out)
	var seq uint64
	// The fixture drains the worker before this check. Its final timing can
	// arrive after the successful waiter has returned.
	t.Cleanup(func() {
		log.SetOutput(original)
		if t.Failed() {
			return
		}
		key := fmt.Sprintf(" worker_seq=%d", seq)
		for _, pattern := range []string{
			"role=worker outcome=success .*" + key + "$",
			"role=waiter outcome=success .*" + key + " wait_kind=start sql_query=false deadline_budget_us=[1-9][0-9]*$",
			"role=waiter outcome=deadline .*" + key + " wait_kind=join sql_query=true deadline_budget_us=[1-9][0-9]*$",
		} {
			if seq == 0 || !regexp.MustCompile("(?m)MANAGED_CONTROL_TIMING "+pattern).MatchString(out.String()) {
				t.Errorf("missing %s in %s", pattern, out.String())
			}
		}
	})
	f := newManagedGraphAdmissionRaceFixture(t)
	defer f.transport.releaseHeld()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n := f.node
	binding := n.internalApplication.Load()
	owner := make(chan error, 1)
	go func() {
		slot, err := n.waitManagedControlAt(ctx, binding, 9)
		if err == nil && slot != 9 {
			err = fmt.Errorf("unexpected proof %d", slot)
		}
		owner <- err
	}()
	f.awaitPendingControl(t)
	n.managedGraphControlMu.Lock()
	seq = n.managedGraphControl.timing.seq
	n.managedGraphControlMu.Unlock()
	// A positive entry budget on the deadline sample proves the join began
	// before expiration. Keep the proposal held until that waiter returns.
	join, stop := context.WithTimeout(context.WithValue(ctx, managedSQLQueryDiagnosticKey{}, true), 150*time.Millisecond)
	defer stop()
	if _, err := n.waitManagedControlAt(join, binding, 9); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("join: %v", err)
	}
	f.transport.releaseHeld()
	if err := <-owner; err != nil {
		t.Fatal(err)
	}
}

func TestManagedControlTimingSnapshot(t *testing.T) {
	var timing managedControlTiming
	for p, at := range []int64{0, 2, 7, 10, 11, 15} {
		timing.boundary[p].Store(at + 1)
	}
	for _, tc := range []struct {
		age   time.Duration
		phase managedControlPhase
		want  [5]time.Duration
	}{
		{1, managedControlQueued, [5]time.Duration{1}},
		{9, managedControlWaitTip, [5]time.Duration{2, 5, 2}},
		{13, managedControlReplay, [5]time.Duration{2, 5, 3, 1, 2}},
		{20, managedControlDone, [5]time.Duration{2, 5, 3, 1, 4}},
	} {
		got, durations := timing.phases(tc.age)
		if got != tc.phase || durations != tc.want {
			t.Errorf("age %v: got %v %v, want %v %v", tc.age, got, durations, tc.phase, tc.want)
		}
	}
}

func TestManagedControlTimingEarlyFailure(t *testing.T) {
	var timing managedControlTiming
	timing.boundary[managedControlPropose].Store(3)
	timing.boundary[managedControlDone].Store(8)
	if phase, d := timing.phases(20); phase != managedControlDone || d != [5]time.Duration{2, 5} {
		t.Fatalf("failed proposal: %v %v", phase, d)
	}
}

func TestManagedControlTimingBudget(t *testing.T) {
	var budget managedControlBudget
	now := time.Now()
	var wg sync.WaitGroup
	var emitted atomic.Int32
	for range 32 {
		wg.Go(func() {
			if budget.allow(now, time.Second) {
				emitted.Add(1)
			}
		})
	}
	wg.Wait()
	if emitted.Load() != 1 || !budget.allow(now, 0) || budget.allow(now.Add(time.Second), 0) ||
		!budget.allow(now.Add(time.Second), time.Second) || !budget.allow(now.Add(time.Minute), 0) {
		t.Fatalf("budgets not independent or bounded: %d simultaneous emissions", emitted.Load())
	}
}

func TestManagedControlTimingBeforeAckNames(t *testing.T) {
	if len(managedControlAckLogs) != 2 || managedControlAckLogs[managedControlWAL].name != "wal" || managedControlAckLogs[managedControlArchive].name != "archive" {
		t.Fatal("unexpected BeforeAck phases")
	}
	observeManagedControlBeforeAck(255, time.Now(), nil)
}
