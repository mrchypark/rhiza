package quepaxa

import (
	"bytes"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza/pkg/qlog"
)

func TestDiskWALCompetingRecordAfterDecision(t *testing.T) {
	cores, _ := newTestCluster(t)
	c := cores["n1"]
	if err := c.wal.SetMaxBytes(256 << 10); err != nil {
		t.Fatal(err)
	}
	if err := c.initDiskWAL(); err != nil {
		t.Fatal(err)
	}
	slot, _, err := c.Propose(t.Context(), []byte("winner"))
	if err != nil {
		t.Fatal(err)
	}
	winner, ok := c.CertifiedValue(slot)
	if !ok {
		t.Fatal("missing winner")
	}
	other := newProposal(Priority{}, "n2", []byte("late competitor"))
	req := RecordRequest{Slot: slot, Step: 4, ConfigID: 1, Proposal: other}
	got, err := c.Record(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if got.FirstCurrent == nil || got.FirstCurrent.Hash != winner.Hash || !bytes.Equal(got.FirstCurrent.Value, winner.Value) {
		t.Fatalf("did not return certified winner: %+v", got)
	}
	if _, ok := c.stagedValue(other.Hash); ok {
		t.Fatal("late competitor consumed WAL")
	}
	req.Proposal.Value = []byte("bad hash")
	if _, err := c.Record(t.Context(), req); err == nil {
		t.Fatal("invalid hash accepted")
	}
}

func TestDiskWALConcurrentProposals(t *testing.T) {
	cores, _ := newTestCluster(t)
	c := cores["n1"]
	if _, err := New(Config{NodeID: c.nodeID, Cluster: *c.config, WAL: c.wal, Transport: c.transport, ProtectDiskWAL: true}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("unbounded WAL accepted: %v", err)
	}
	if err := c.wal.SetMaxBytes(56 << 10); err != nil {
		t.Fatal(err)
	}
	if err := c.initDiskWAL(); err != nil {
		t.Fatal(err)
	}
	type result struct {
		slot Slot
		err  error
	}
	results := make(chan result, 2)
	start := make(chan struct{})
	for i := range 2 {
		go func() {
			<-start
			slot, _, err := c.reserveSlot(ValueHash{byte(i)}, 16<<10)
			results <- result{slot, err}
		}()
	}
	close(start)
	a, b := <-results, <-results
	if a.err != nil {
		a, b = b, a
	}
	if a.slot != 1 || a.err != nil || b.slot != 0 || !errors.Is(b.err, qlog.ErrCapacity) {
		t.Fatalf("overlapping reservations: %+v %+v", a, b)
	}
	c.releaseSlot(a.slot)
	if slot, _, err := c.reserveSlot(ValueHash{}, 16<<10); slot != a.slot || err != nil {
		t.Fatalf("released slot=%d err=%v", slot, err)
	}
}

func TestDiskWALRetainsLargerRecorderValue(t *testing.T) {
	cores, transport := newTestCluster(t)
	dir := t.TempDir()
	open := func() *Core {
		t.Helper()
		wal, err := qlog.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wal.Close() })
		if err := wal.SetMaxBytes(128 << 10); err != nil {
			t.Fatal(err)
		}
		c, err := New(Config{NodeID: "n1", Cluster: cores["n1"].CurrentCluster(), WAL: wal, Transport: transport, ProtectDiskWAL: true})
		if err != nil {
			t.Fatal(err)
		}
		transport.setCore("n1", c)
		return c
	}
	c := open()
	req := RecordRequest{Slot: 1, Step: 4, ConfigID: 1, Proposal: newProposal(highestPriority, "n2", bytes.Repeat([]byte("a"), 16<<10))}
	if _, err := c.Record(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	before := c.diskWAL.pending[1].decision
	req.Proposal = newProposal(Priority{}, "n3", []byte("b"))
	for range 20 {
		if _, err := c.Record(t.Context(), req); err != nil {
			t.Fatal(err)
		}
		if got := c.diskWAL.pending[1].decision; got != before {
			t.Fatalf("decision reserve changed from %d to %d", before, got)
		}
	}
	if err := c.wal.Close(); err != nil {
		t.Fatal(err)
	}
	c = open()
	if c.diskWAL.pending[1].decision != before {
		t.Fatal("recovered reserve differs from live")
	}
	if err := c.RecoverThrough(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	if err := c.EnsureDurableThrough(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.CertifiedValue(1); !ok {
		t.Fatal("missing recovered certificate")
	}
}

func TestDiskWALConcurrentPeerRecords(t *testing.T) {
	cores, _ := newTestCluster(t)
	c := cores["n1"]
	if err := c.wal.SetMaxBytes(56 << 10); err != nil {
		t.Fatal(err)
	}
	if err := c.initDiskWAL(); err != nil {
		t.Fatal(err)
	}
	type result struct {
		request RecordRequest
		err     error
	}
	results := make(chan result, 2)
	start := make(chan struct{})
	for slot := Slot(1); slot <= 2; slot++ {
		go func() {
			value := bytes.Repeat([]byte{byte(slot)}, 16<<10)
			req := RecordRequest{Slot: slot, Step: 4, ConfigID: 1, Proposal: newProposal(highestPriority, "n2", value)}
			<-start
			_, err := c.Record(t.Context(), req)
			results <- result{req, err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	if first.err != nil {
		first, second = second, first
	}
	if first.err != nil || !errors.Is(second.err, qlog.ErrCapacity) {
		t.Fatalf("wanted one durable peer vote and one capacity rejection, got %v and %v", first.err, second.err)
	}
	if _, ok := c.stagedValue(second.request.Proposal.Hash); ok {
		t.Fatal("rejected peer value consumed WAL")
	}
	if err := c.StageValue(second.request.Proposal.Hash, second.request.Proposal.Value); !errors.Is(err, qlog.ErrCapacity) {
		t.Fatalf("staged peer value consumed decision reserve: %v", err)
	}
	if err := c.initDiskWAL(); err != nil {
		t.Fatal(err)
	}
	if c.diskWAL.pending[first.request.Slot].decision == 0 {
		t.Fatal("lost recorder debt on reconstruction")
	}
}

func TestDiskWALDurablePrefix(t *testing.T) {
	cores, _ := newTestCluster(t)
	for _, c := range cores {
		if err := c.wal.SetMaxBytes(56 << 10); err != nil {
			t.Fatal(err)
		}
		if err := c.initDiskWAL(); err != nil {
			t.Fatal(err)
		}
	}
	c := cores["n1"]
	slot, _, err := c.ProposeCertified(t.Context(), bytes.Repeat([]byte("a"), 16<<10))
	if err != nil {
		t.Fatal(err)
	}
	if next, _, err := c.Propose(t.Context(), bytes.Repeat([]byte("b"), 16<<10)); next != 0 || !errors.Is(err, qlog.ErrCapacity) {
		t.Fatalf("admitted proposal over pending certificate: slot=%d err=%v", next, err)
	}
	if err := c.EnsureDurableThrough(t.Context(), slot); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.CertifiedValue(slot); !ok {
		t.Fatal("lost certified decision")
	}
}
