package network

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestApplyDecisionsDoesNotLoadPastThrough(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	wal, err := qlog.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	core, err := quepaxa.New(quepaxa.Config{
		NodeID: "n1", Cluster: quepaxa.Cluster{Members: []quepaxa.Member{{ID: "n1"}}},
		WAL: wal, MaxRetainedDecisionSlots: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := materializer.Open(filepath.Join(t.TempDir(), "db.sqlite"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	for i := 1; i <= 260; i++ {
		query := fmt.Sprintf("INSERT INTO items VALUES (%d)", i)
		if i == 1 {
			query = "CREATE TABLE items (id INTEGER)"
		}
		if _, _, err := core.Propose(ctx, policySQL(t, query)); err != nil {
			t.Fatal(err)
		}
	}

	// Corrupt the first excluded cold decision in the disposable WAL.
	// The second page must read just slot 257, not the remaining prefix.
	var loc qlog.EntryLocation
	if err := wal.ScanWithLocation(func(e qlog.Entry, l qlog.EntryLocation) error {
		if e.Type == qlog.EntryDecide && e.Slot == 258 {
			loc = l
		}
		return nil
	}); err != nil || loc.Length == 0 {
		t.Fatalf("locate decision 258: %+v err=%v", loc, err)
	}
	f, err := os.OpenFile(filepath.Join(dir, fmt.Sprintf("seg_%03d.log", loc.Segment)), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var b [1]byte
	offset := loc.Offset + int64(loc.Length) - 1
	if _, err := f.ReadAt(b[:], offset); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 1
	if _, err := f.WriteAt(b[:], offset); err != nil {
		t.Fatal(err)
	}
	server := NewServer(core, m, "cluster", true, nil)
	defer server.Close()
	if err := server.applyDecisions(ctx, 257); err != nil || m.Tip() != 257 {
		t.Fatalf("apply through 257: tip=%d err=%v", m.Tip(), err)
	}
	if err := server.applyDecisions(ctx, 258); err == nil || !strings.Contains(err.Error(), "read cold decision slot 258") || m.Tip() != 257 {
		t.Fatalf("apply through corrupt slot: tip=%d err=%v", m.Tip(), err)
	}
}
