package quepaxa

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrchypark/rhiza/pkg/qlog"
)

type retentionRecordRound struct {
	slot  Slot
	step  Step
	owner bool
}

// Count both remote attempts, including the unavailable third voter. A round's
// replies wait for both attempts so the final count cannot miss a late sender.
type retentionActiveOwnerTransport struct {
	*clusterTransport
	mu               sync.Mutex
	rounds           map[retentionRecordRound]int
	ready            map[retentionRecordRound]chan struct{}
	active           bool
	ownerRecorded    chan struct{}
	recoveryRecorded chan struct{}
	releaseOwner     chan struct{}
	releaseRecovery  chan struct{}
}

func (transport *retentionActiveOwnerTransport) SendRecord(ctx context.Context, to NodeID, request RecordRequest) (Summary, error) {
	round := retentionRecordRound{request.Slot, request.Step, ctx.Value(retentionProposalOwnerKey{}) == true}
	transport.mu.Lock()
	if transport.ready[round] == nil {
		transport.ready[round] = make(chan struct{})
	}
	ready := transport.ready[round]
	transport.rounds[round]++
	if transport.rounds[round] == 2 {
		close(ready)
	}
	transport.mu.Unlock()
	select {
	case <-ready:
	case <-ctx.Done():
		return Summary{}, ctx.Err()
	}
	summary, err := transport.clusterTransport.SendRecord(ctx, to, request)
	if transport.active && err == nil && request.Slot == 96 {
		recorded, release := transport.recoveryRecorded, transport.releaseRecovery
		if round.owner {
			recorded, release = transport.ownerRecorded, transport.releaseOwner
		}
		select {
		case recorded <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-ctx.Done():
			return Summary{}, ctx.Err()
		}
	}
	return summary, err
}

type retentionOwnerCost struct {
	rpc     int
	append  int
	receipt int
	sync    uint64
}

func TestRetentionScheduleActiveOwnerCost(t *testing.T) {
	for _, reconfiguration := range []bool{false, true} {
		t.Run(fmt.Sprintf("reconfiguration=%t", reconfiguration), func(t *testing.T) {
			run := func(t *testing.T, active bool) retentionOwnerCost {
				t.Helper()
				cores, inner := newTestCluster(t)
				for _, core := range cores {
					core.reconfigEnabled = reconfiguration
					core.now = func() time.Time { return time.Unix(1, 0) }
				}
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				var proposers sync.WaitGroup
				t.Cleanup(func() { cancel(); proposers.Wait() })
				core := cores["n1"]
				order, err := core.LeaderOrder(96)
				if err != nil {
					t.Fatal(err)
				}
				core = cores[order[0]] // The original owner's ordinary fast path.
				for _, id := range order[2:] {
					inner.fail(id)
				}
				// With one peer unavailable, each successful seed round requires
				// both live recorders to finish before installing observation hooks.
				if err := core.RecoverThrough(ctx, 95); err != nil {
					t.Fatal(err)
				}
				transport := &retentionActiveOwnerTransport{clusterTransport: inner, active: active,
					rounds: make(map[retentionRecordRound]int), ready: make(map[retentionRecordRound]chan struct{}),
					ownerRecorded: make(chan struct{}, 1), recoveryRecorded: make(chan struct{}, 1),
					releaseOwner: make(chan struct{}), releaseRecovery: make(chan struct{})}
				core.transport = transport
				before := make(map[NodeID]int)
				beforeSync := make(map[NodeID]uint64)
				for id, node := range cores {
					entries, err := node.wal.Read()
					if err != nil {
						t.Fatal(err)
					}
					before[id], beforeSync[id] = len(entries), node.wal.SyncCount()
				}
				localRecords := make(chan struct{}, 16)
				core.recordBeforeAppend = func() { localRecords <- struct{}{} }
				type result struct {
					slot     Slot
					receipts []Receipt
					err      error
				}
				ownerDone := make(chan result, 1)
				prior, offered := EncodeReadBarrier([ReadBarrierNonceSize]byte{71}), EncodeReadBarrier([ReadBarrierNonceSize]byte{72})
				proposers.Add(1)
				go func() {
					defer proposers.Done()
					slot, receipts, err := core.Propose(context.WithValue(ctx, retentionProposalOwnerKey{}, true), prior)
					ownerDone <- result{slot, receipts, err}
				}()
				await := func(ch <-chan struct{}) {
					t.Helper()
					select {
					case <-ch:
					case <-ctx.Done():
						t.Fatal("proposal gate expired", ctx.Err())
					}
				}
				var owner result
				secondDone := make(chan result, 1)
				if active {
					await(transport.ownerRecorded)
					await(localRecords)
					if core.Tip() != 95 || core.RecorderTip() != 96 {
						t.Fatal("owner was not in flight at slot 96")
					}
					proposers.Add(1)
					go func() {
						defer proposers.Done()
						slot, receipts, err := core.Propose(ctx, offered)
						secondDone <- result{slot, receipts, err}
					}()
					await(transport.recoveryRecorded)
					await(localRecords) // Both real Record calls have reached WAL append.
					close(transport.releaseOwner)
				}
				select {
				case owner = <-ownerDone:
				case <-ctx.Done():
					t.Fatal("active owner did not finish", ctx.Err())
				}
				if owner.err != nil || owner.slot != 96 || !core.IsQuorum(owner.receipts) {
					t.Fatalf("original owner: %+v", owner)
				}
				if active {
					close(transport.releaseRecovery)
				} else {
					proposers.Add(1)
					go func() {
						defer proposers.Done()
						slot, receipts, err := core.Propose(ctx, offered)
						secondDone <- result{slot, receipts, err}
					}()
				}
				var second result
				select {
				case second = <-secondDone:
				case <-ctx.Done():
					t.Fatal("schedule owner did not finish", ctx.Err())
				}
				if second.err != nil || second.slot != 98 || !core.IsQuorum(second.receipts) || core.Tip() != 98 {
					t.Fatalf("schedule owner: %+v tip=%d", second, core.Tip())
				}
				for slot, want := range map[Slot][]byte{96: prior, 98: offered} {
					got, ok := core.CertifiedValue(slot)
					if !ok || !bytes.Equal(got.Value, want) {
						t.Fatalf("changed original at slot %d", slot)
					}
				}
				schedule, ok := core.CertifiedValue(97)
				decoded, valid, err := DecodeLeaderSchedule(schedule.Value)
				if !ok || err != nil || !valid || !core.validateLeaderSchedule(decoded) {
					t.Fatal("invalid schedule", err)
				}
				cost := retentionOwnerCost{}
				transport.mu.Lock()
				for round, count := range transport.rounds {
					if count != 2 || round.step < 4 || round.step > 6 || round.slot < 96 || round.slot > 98 {
						t.Fatalf("unexpected Record round %+v: %d", round, count)
					}
					cost.rpc += count
				}
				transport.mu.Unlock()
				for id, node := range cores {
					entries, err := node.wal.Read()
					if err != nil {
						t.Fatal(err)
					}
					decisions := make(map[uint64]int)
					for _, entry := range entries[before[id]:] {
						if entry.Slot > 98 {
							t.Fatalf("node %s submitted an extra slot %d", id, entry.Slot)
						}
						cost.append++
						if entry.Type == qlog.EntryReceipt {
							cost.receipt++
							if entry.Slot == 96 && entry.Hash != sha256.Sum256(prior) || entry.Slot == 98 && entry.Hash != sha256.Sum256(offered) {
								t.Fatalf("node %s recorded another original at slot %d", id, entry.Slot)
							}
						}
						if entry.Type == qlog.EntryDecide {
							decisions[entry.Slot]++
						}
					}
					for slot, count := range decisions {
						if count != 1 {
							t.Fatalf("node %s decided slot %d %d times", id, slot, count)
						}
					}
					cost.sync += node.wal.SyncCount() - beforeSync[id]
					if id == core.nodeID {
						for _, slot := range []uint64{96, 97, 98} {
							if decisions[slot] != 1 {
								t.Fatalf("local slot %d decision markers=%d", slot, decisions[slot])
							}
						}
					}
				}
				t.Logf("active=%t RecordRPC=%d WALAppend=%d receiptAppend=%d WALSync=%d", active, cost.rpc, cost.append, cost.receipt, cost.sync)
				return cost
			}
			baseline, active := run(t, false), run(t, true)
			if active.rpc != baseline.rpc+2 || active.receipt != baseline.receipt+2 || active.append != baseline.append+2 || active.sync < baseline.sync || active.sync > baseline.sync+3 {
				t.Fatalf("active-owner cost exceeds one extra Record round and durability barrier: baseline=%+v active=%+v", baseline, active)
			}
		})
	}
}

type retentionProposalOwnerKey struct{}

type retentionDelayedRecordReply struct {
	*clusterTransport
	recorded chan struct{}
}

func (transport *retentionDelayedRecordReply) SendRecord(ctx context.Context, to NodeID, request RecordRequest) (Summary, error) {
	summary, err := transport.clusterTransport.SendRecord(ctx, to, request)
	if err == nil && request.Slot == 96 && ctx.Value(retentionProposalOwnerKey{}) == true {
		select {
		case transport.recorded <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return Summary{}, ctx.Err()
	}
	return summary, err
}

func TestRetentionProposalRecoversAllocatedPrefixBeforeSchedule(t *testing.T) {
	for _, reconfiguration := range []bool{false, true} {
		for _, gap := range []bool{false, true} {
			t.Run(fmt.Sprintf("reconfiguration=%t/gap=%t", reconfiguration, gap), func(t *testing.T) {
				cores, transport := newTestCluster(t)
				for _, core := range cores {
					core.reconfigEnabled = reconfiguration
				}
				core := cores["n1"]
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				through := Slot(96)
				if gap {
					through--
				}
				if err := core.RecoverThrough(ctx, through); err != nil {
					t.Fatal(err)
				}
				transport.fail("n3")
				prior := EncodeReadBarrier([ReadBarrierNonceSize]byte{1})
				if gap {
					// The real proposal remains in flight after the peer records it.
					delayed := &retentionDelayedRecordReply{clusterTransport: transport, recorded: make(chan struct{}, 1)}
					core.transport = delayed
					owner, stopOwner := context.WithCancel(context.WithValue(ctx, retentionProposalOwnerKey{}, true))
					done := make(chan struct{})
					go func() {
						defer close(done)
						_, _, _ = core.Propose(owner, prior)
					}()
					t.Cleanup(func() { stopOwner(); <-done })
					select {
					case <-delayed.recorded:
					case <-ctx.Done():
						t.Fatal("original proposal did not reach the peer recorder")
					}
					if core.Tip() != 95 || core.RecorderTip() != 96 || core.IsDecided(96) {
						t.Fatal("fixture did not retain an unpublished recorder prefix")
					}
				}
				value := EncodeReadBarrier([ReadBarrierNonceSize]byte{2})
				operation, stop := context.WithTimeout(ctx, time.Second)
				defer stop()
				slot, receipts, err := core.Propose(operation, value)
				if err != nil {
					t.Fatalf("retention proposal stopped before schedule: slot=%d tip=%d recorder=%d: %v", slot, core.Tip(), core.RecorderTip(), err)
				}
				if slot != 98 || core.Tip() != 98 || !core.IsQuorum(receipts) {
					t.Fatalf("slot=%d tip=%d quorum=%t", slot, core.Tip(), core.IsQuorum(receipts))
				}
				if gap {
					retained, ok := core.CertifiedValue(96)
					if !ok || !bytes.Equal(retained.Value, prior) {
						t.Fatal("recovery changed the earlier recorded barrier")
					}
				}
				schedule, ok := core.CertifiedValue(97)
				order, scheduled, err := DecodeLeaderSchedule(schedule.Value)
				if !ok || err != nil || !scheduled || !core.validateLeaderSchedule(order) {
					t.Fatalf("invalid recovered schedule: %v", err)
				}
				decision, ok := core.CertifiedValue(slot)
				if !ok || !bytes.Equal(decision.Value, value) {
					t.Fatal("retention proposal did not retain its offered value")
				}
			})
		}
	}
}

func TestRetentionSchedulePrefixRecoveryRequiresQuorum(t *testing.T) {
	cores, transport := newTestCluster(t)
	core := cores["n1"]
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := core.RecoverThrough(ctx, 95); err != nil {
		t.Fatal(err)
	}
	slot, _ := core.reserveSlot()
	prior := EncodeReadBarrier([ReadBarrierNonceSize]byte{1})
	if _, err := core.runSlot(ctx, slot, prior, false); err != nil {
		t.Fatal(err)
	}
	transport.fail("n2", "n3")
	operation, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	got, receipts, err := core.Propose(operation, EncodeReadBarrier([ReadBarrierNonceSize]byte{2}))
	if !errors.Is(err, ErrQuorumUnavailable) || got != 0 || len(receipts) != 0 || core.Tip() != 95 {
		t.Fatalf("minority advanced retention: slot=%d tip=%d receipts=%d err=%v", got, core.Tip(), len(receipts), err)
	}
	if !strings.Contains(err.Error(), "schedule_prefix reserved_slot=97 target_slot=96") {
		t.Fatalf("missing failed boundary: %v", err)
	}
	if core.IsDecided(96) || core.IsDecided(97) || core.IsDecided(98) || core.RecorderTip() != 96 {
		t.Fatal("minority turned recorder state into a certified prefix")
	}
	core.mu.RLock()
	recorded := core.recorders[96].FirstCurrent
	preserved := recorded != nil && recorded.Hash == sha256.Sum256(prior) && bytes.Equal(core.values[recorded.Hash], prior) && core.valueDurable[recorded.Hash]
	core.mu.RUnlock()
	if !preserved {
		t.Fatal("minority recovery discarded the recorded value")
	}
}

func TestRetentionProposalFailureStage(t *testing.T) {
	for _, reconfiguration := range []bool{false, true} {
		for _, stage := range []string{"pipeline", "leader_schedule"} {
			t.Run(fmt.Sprintf("reconfiguration=%t/stage=%s", reconfiguration, stage), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					core := newCore("n1", &Cluster{ConfigID: 1, Members: []Member{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}}}, nil, nil)
					core.reconfigEnabled = reconfiguration
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					var err error
					if stage == "pipeline" {
						for range cap(core.pipeline) {
							core.pipeline <- struct{}{}
						}
						slot, receipts, cause := core.Propose(ctx, EncodeReadBarrier([ReadBarrierNonceSize]byte{1}))
						err = cause
						if slot != 0 || len(receipts) != 0 || len(core.pipeline) != cap(core.pipeline) {
							t.Fatal("pipeline wait changed another proposal's ownership")
						}
					} else {
						err = core.waitLeaderSchedule(ctx, 113)
					}
					want := "pipeline reserved_slot=0 target_slot=0"
					if stage == "leader_schedule" {
						want = "leader_schedule reserved_slot=113 target_slot=97"
					}
					if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), want) {
						t.Fatalf("unclassified proposal wait: %v", err)
					}
				})
			})
		}
	}
}
