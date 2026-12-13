package quepaxa

import (
	"fmt"
	"math"

	"github.com/mrchypark/rhiza/pkg/qlog"
)

// All accesses are under Core.mu. A recorder vote can outlive its caller:
// neither cancellation nor deciding in RAM releases its WAL allowance.
type diskWALBudget struct {
	header, certificate, receipt int64
	checkpoint                   int64
	preparedHash                 ValueHash
	preparedIndex                Slot
	pending                      map[Slot]diskSlotReserve
}

// Only the exact prepared proposal may spend the checkpoint reserve. A
// caller-controlled QCKP prefix is not evidence of a durable local marker.
func (c *Core) diskSealReservedLocked(hash ValueHash) bool {
	return c.diskWAL.preparedIndex > c.floor && c.diskWAL.preparedHash == hash
}

// Reserve one marker and a normal seal round before ordinary writes can
// exhaust a PVC. The fixed roster uses the same IDs in both permutations.
func (c *Core) diskCheckpointBytesLocked() int64 {
	b := c.diskWAL
	var maxHash [32]byte
	for i := range maxHash {
		maxHash[i] = 255
	}
	ids := rotateMembers(c.config.Members, 0)
	payload, err := EncodeCheckpointSeal(CheckpointSeal{ConfigID: c.config.ConfigID, Index: math.MaxUint64, RootHash: maxHash, PrefixHash: maxHash, StateHash: maxHash, NextLeaderOrder: ids, FollowingLeaderOrder: ids, GenerationAnchorHash: c.generationAnchorHash})
	if err != nil {
		return math.MaxInt64 / 2
	}
	return 2*(b.header+int64(len(payload))) + b.decision(len(payload)) + diskRoundReceipts*b.receipt
}

type diskSlotReserve struct{ decision, receipts, stage int64 }

func (r diskSlotReserve) bytes() int64 { return r.decision + r.receipts + r.stage }

func (c *Core) initDiskWAL() error {
	// Fixed PVC members use hex WAL identities. Size the widest proposal and
	// every summary, not just those needed for a majority on the fast path.
	var id NodeID
	for _, m := range c.config.Members {
		if len(m.ID) > len(id) {
			id = m.ID
		}
	}
	p := Proposal{ProposerID: id}
	for i := range p.Priority {
		p.Priority[i] = 255
	}
	for i := range p.Hash {
		p.Hash[i] = 255
	}
	d := Decision{Slot: math.MaxUint64, Step: math.MaxUint64, Proposal: p}
	for _, m := range c.config.Members {
		d.Summaries = append(d.Summaries, Summary{RecorderID: m.ID, Step: d.Step, FirstCurrent: &p, AggregatePrior: &p})
	}
	cert, err := encodeCertificate(c.config.ConfigID, d)
	if err != nil {
		return err
	}
	a, b := p, p
	a.Priority[0]--
	b.Priority[1]--
	r := encodeRecorderEntry(d.Slot, ISR{Step: d.Step, FirstCurrent: &p, AggregateCurrent: &a, AggregatePrior: &b})
	header := int64(len((qlog.Entry{}).Encode()))
	budget := &diskWALBudget{header: header, certificate: int64(len(cert)), receipt: header + int64(len(r)), pending: make(map[Slot]diskSlotReserve)}
	// Rebuild only the outstanding decision debt. A restart must not demand
	// another full round of space that may already have been consumed.
	c.diskWAL = budget
	for slot, state := range c.recorders {
		budget.pending[slot] = diskSlotReserve{decision: budget.decision(c.diskISRSizeLocked(state))}
	}
	return nil
}

// The most recent input need not be the value retained by the recorder.
// Use the same three references both for live admission and WAL replay.
func (c *Core) diskISRSizeLocked(state ISR) int {
	size := 0
	for _, p := range []*Proposal{state.FirstCurrent, state.AggregateCurrent, state.AggregatePrior} {
		if p != nil {
			size = max(size, len(c.values[p.Hash]))
		}
	}
	return size
}

func (b *diskWALBudget) decision(size int) int64 {
	model := localCostModel{entryHeaderBytes: uint64(b.header), certificateBytes: uint64(b.certificate)}
	n, err := model.decisionBytes(uint64(size))
	if err != nil || n > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(n)
}

// Allow a normal four-step round and one recovery round. Further attempts
// may use free space but never spend the decision record itself.
const diskRoundReceipts = 8

func (b *diskWALBudget) reserve(slot Slot, size int, spent int64) diskSlotReserve {
	res, ok := b.pending[slot]
	if !ok {
		res.receipts = diskRoundReceipts * b.receipt
	}
	res.decision = b.decision(size)
	res.stage = 0
	res.receipts = max(0, res.receipts-spent)
	return res
}

func (b *diskWALBudget) admit(wal *qlog.WAL, size int, stage, checkpoint bool) error {
	need := b.decision(size) + diskRoundReceipts*b.receipt
	if !checkpoint {
		need += b.checkpoint
	}
	if stage {
		need += b.header + int64(size)
	}
	return b.check(wal, 0, need)
}

func (b *diskWALBudget) check(wal *qlog.WAL, replacing Slot, need int64) error {
	c := wal.Capacity()
	if c.Fatal != nil {
		return c.Fatal
	}
	available := c.Limit - c.Used
	for slot, reserved := range b.pending {
		if slot != replacing {
			available -= reserved.bytes()
		}
	}
	if need < 0 || need > available {
		return fmt.Errorf("%w: disk voter requires %d bytes, available %d after decision reserve", qlog.ErrCapacity, need, available)
	}
	return nil
}
