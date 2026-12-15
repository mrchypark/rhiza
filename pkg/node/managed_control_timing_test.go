package node

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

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
