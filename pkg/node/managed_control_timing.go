package node

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync/atomic"
	"time"
)

type managedControlPhase int

const (
	managedControlQueued managedControlPhase = iota
	managedControlPropose
	managedControlWaitTip
	managedControlCertificate
	managedControlReplay
	managedControlDone
)

var managedControlPhaseNames = [...]string{"queued", "propose", "wait_tip", "certificate", "replay", "done"}

// One writer (the worker) publishes each boundary once. Deadline waiters
// must not touch the worker's slot or error before done closes.
type managedControlTiming struct {
	seq      uint64
	started  time.Time
	boundary [managedControlDone + 1]atomic.Int64
}

// Process-local correlation only. Publish both fields before sharing the operation.
var managedControlSequence atomic.Uint64

func (t *managedControlTiming) start() {
	t.seq = managedControlSequence.Add(1)
	t.started = time.Now()
}

type managedWaitKind uint8

const (
	managedWaitObserve managedWaitKind = iota
	managedWaitStart
	managedWaitJoin
)

type managedWaitTiming struct {
	kind     managedWaitKind
	sqlQuery bool
	budgetUS int64
}

func managedWaitAt(ctx context.Context, started time.Time, kind managedWaitKind) managedWaitTiming {
	sql, _ := ctx.Value(managedSQLQueryDiagnosticKey{}).(bool)
	budget := int64(-1)
	if deadline, ok := ctx.Deadline(); ok {
		budget = max(0, deadline.Sub(started).Microseconds())
	}
	return managedWaitTiming{kind: kind, sqlQuery: sql, budgetUS: budget}
}

func (t *managedControlTiming) enter(p managedControlPhase) {
	// Offset by one so even a zero-duration transition is visible.
	t.boundary[p].Store(int64(time.Since(t.started)) + 1)
}

// Read backwards so observing a later transition also publishes all prior
// transitions. A worker failure can skip directly to done from any phase.
func (t *managedControlTiming) phases(age time.Duration) (managedControlPhase, [managedControlDone]time.Duration) {
	var durations [managedControlDone]time.Duration
	current := managedControlQueued
	end := age
	for p := managedControlDone; p > managedControlQueued; p-- {
		at := time.Duration(t.boundary[p].Load() - 1)
		if at < 0 || at > age {
			continue
		}
		if current == managedControlQueued {
			current = p
		}
		if p != managedControlDone {
			durations[p] = end - at
		}
		end = at
	}
	durations[managedControlQueued] = end
	return current, durations
}

// Separate process-wide budgets keep a burst of deadlines from hiding
// eventual worker completion. Sample fast successes less frequently.
type managedControlBudget struct {
	fast, slow atomic.Int64
}

var managedControlLogs struct {
	worker, failure, waiter, deadline managedControlBudget
}

func (b *managedControlBudget) allow(now time.Time, elapsed time.Duration) bool {
	next, interval := &b.fast, time.Minute
	if elapsed >= 100*time.Millisecond {
		next, interval = &b.slow, time.Second
	}
	old := next.Load()
	return now.UnixNano() >= old && next.CompareAndSwap(old, now.Add(interval).UnixNano())
}

func (t *managedControlTiming) finish(err error) {
	t.enter(managedControlDone)
	if err != nil {
		t.report(&managedControlLogs.failure, "worker", "error", t.started, nil)
		return
	}
	t.report(&managedControlLogs.worker, "worker", "success", t.started, nil)
}

func (t *managedControlTiming) waited(started time.Time, wait managedWaitTiming, err error) {
	if err == nil {
		t.report(&managedControlLogs.waiter, "waiter", "success", started, &wait)
	} else if errors.Is(err, context.DeadlineExceeded) {
		t.report(&managedControlLogs.deadline, "waiter", "deadline", started, &wait)
	}
}

func (t *managedControlTiming) report(b *managedControlBudget, role, outcome string, started time.Time, wait *managedWaitTiming) {
	if t.started.IsZero() {
		return
	}
	now := time.Now()
	elapsed := now.Sub(started)
	if !b.allow(now, elapsed) {
		return
	}
	age := now.Sub(t.started)
	phase, d := t.phases(age)
	var details string
	if wait != nil {
		kind := [...]string{"observe", "start", "join"}[wait.kind]
		details = fmt.Sprintf(" wait_kind=%s sql_query=%t deadline_budget_us=%d", kind, wait.sqlQuery, wait.budgetUS)
	}
	log.Printf("MANAGED_CONTROL_TIMING role=%s outcome=%s phase=%s elapsed_us=%d barrier_age_us=%d queued_us=%d propose_us=%d wait_tip_us=%d certificate_us=%d replay_us=%d worker_seq=%d%s",
		role, outcome, managedControlPhaseNames[phase], elapsed.Microseconds(), age.Microseconds(),
		d[managedControlQueued].Microseconds(), d[managedControlPropose].Microseconds(), d[managedControlWaitTip].Microseconds(),
		d[managedControlCertificate].Microseconds(), d[managedControlReplay].Microseconds(), t.seq, details)
}

// BeforeAck may overlap other work, so it has independent clocks rather
// than advancing the shared worker's sequential phase boundaries.
type managedControlAckPhase uint8

const (
	managedControlWAL managedControlAckPhase = iota
	managedControlArchive
)

var managedControlAckLogs = [...]struct {
	name             string
	success, failure managedControlBudget
}{
	managedControlWAL:     {name: "wal"},
	managedControlArchive: {name: "archive"},
}

func observeManagedControlBeforeAck(phase managedControlAckPhase, started time.Time, err error) {
	if int(phase) >= len(managedControlAckLogs) || started.IsZero() {
		return
	}
	entry := &managedControlAckLogs[phase]
	budget, outcome := &entry.success, "success"
	if err != nil {
		budget, outcome = &entry.failure, "error"
	}
	now := time.Now()
	elapsed := now.Sub(started)
	if budget.allow(now, elapsed) {
		log.Printf("MANAGED_CONTROL_TIMING role=before_ack outcome=%s phase=%s elapsed_us=%d", outcome, entry.name, elapsed.Microseconds())
	}
}
