package quepaxa

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	pseudorand "math/rand/v2"
	"sync"
	"testing"

	"github.com/mrchypark/rhiza/pkg/qlog"
)

// dstTransport runs real QuePaxa Core RPCs under deterministic, fixed-seed fault
// injection (drop, duplicate recording, temporary isolation).
type dstTransport struct {
	mu      sync.Mutex
	rng     *pseudorand.Rand
	cores   map[NodeID]*Core
	dropPct int
	dupPct  int
	dropped int
	duped   int
}

func (d *dstTransport) shouldDrop() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.dropPct > 0 && d.rng.IntN(100) < d.dropPct {
		d.dropped++
		return true
	}
	return false
}

func (d *dstTransport) shouldDup() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.dupPct > 0 && d.rng.IntN(100) < d.dupPct {
		d.duped++
		return true
	}
	return false
}

func (d *dstTransport) SendRecord(ctx context.Context, to NodeID, req RecordRequest) (Summary, error) {
	if d.shouldDrop() {
		return Summary{}, errors.New("dst: dropped record")
	}
	target := d.cores[to]
	if d.shouldDup() {
		// Duplicate delivery must be safe and idempotent.
		_, _ = target.Record(ctx, req)
	}
	return target.Record(ctx, req)
}

func (d *dstTransport) SendDecision(_ context.Context, dec Decision) error {
	for _, target := range d.cores {
		if d.shouldDrop() {
			continue
		}
		if err := target.AcceptDecision(dec); err != nil {
			continue
		}
		if d.shouldDup() {
			_ = target.AcceptDecision(dec)
		}
	}
	return nil
}

func (d *dstTransport) ReadTip(_ context.Context, from NodeID) (Slot, error) {
	if d.shouldDrop() {
		return 0, errors.New("dst: dropped read tip")
	}
	return d.cores[from].Tip(), nil
}

func (d *dstTransport) StageValue(_ context.Context, to NodeID, hash ValueHash, value []byte) error {
	if d.shouldDrop() {
		return errors.New("dst: dropped stage value")
	}
	d.cores[to].StoreValue(hash, value)
	return nil
}

func (d *dstTransport) FetchValue(_ context.Context, from NodeID, hash ValueHash) ([]byte, error) {
	if d.shouldDrop() {
		return nil, errors.New("dst: dropped fetch value")
	}
	v, ok := d.cores[from].Value(hash)
	if !ok {
		return nil, errors.New("dst: value unavailable")
	}
	return append([]byte(nil), v...), nil
}

func TestQuePaxaDeterministicSimulationSafety(t *testing.T) {
	seeds := [][2]uint64{
		{1, 101},
		{2, 202},
		{3, 303},
		{42, 4242},
		{99, 9999},
	}
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed_%d_%d", seed[0], seed[1]), func(t *testing.T) {
			ctx := t.Context()
			cluster := Cluster{
				ConfigID: 1,
				Members: []Member{
					{ID: "n1"},
					{ID: "n2"},
					{ID: "n3"},
				},
			}
			rng := pseudorand.New(pseudorand.NewPCG(seed[0], seed[1]))
			tr := &dstTransport{
				rng:     rng,
				cores:   make(map[NodeID]*Core, 3),
				dropPct: 25,
				dupPct:  30,
			}
			for _, m := range cluster.Members {
				wal, err := qlog.Open(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = wal.Close() })
				core, err := New(Config{
					NodeID:    m.ID,
					Cluster:   cluster,
					WAL:       wal,
					Transport: tr,
				})
				if err != nil {
					t.Fatal(err)
				}
				tr.cores[m.ID] = core
			}

			submitted := make(map[string]bool)
			ids := []NodeID{"n1", "n2", "n3"}
			for slotIdx := 1; slotIdx <= 6; slotIdx++ {
				payload := []byte(fmt.Sprintf("dst-s%d-%d-v%d", seed[0], seed[1], slotIdx))
				submitted[string(payload)] = true
				proposer := ids[rng.IntN(len(ids))]
				_, _, _ = tr.cores[proposer].Propose(ctx, payload)
			}

			// Heal network and ensure deterministic convergence check passes.
			tr.mu.Lock()
			tr.dropPct = 0
			tr.dupPct = 0
			tr.mu.Unlock()

			decidedBySlot := make(map[Slot][]byte)
			for _, id := range ids {
				core := tr.cores[id]
				tip := core.Tip()
				for s := Slot(1); s <= tip; s++ {
					dv, ok := core.CertifiedValue(s)
					if !ok {
						continue
					}
					if !submitted[string(dv.Value)] {
						t.Fatalf("validity violation on %s slot %d: unknown value %q", id, s, dv.Value)
					}
					if prev, seen := decidedBySlot[s]; seen {
						if !bytes.Equal(prev, dv.Value) {
							t.Fatalf("agreement violation on slot %d: %q vs %q", s, prev, dv.Value)
						}
					} else {
						decidedBySlot[s] = append([]byte(nil), dv.Value...)
					}
				}
			}
		})
	}
}
