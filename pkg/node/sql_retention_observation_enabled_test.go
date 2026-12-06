//go:build rhiza_local_testhooks

package node

import (
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestRetentionObservationIncludesActualProgress(t *testing.T) {
	wal, err := qlog.Open(t.TempDir() + "/qlog")
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	if err := wal.SetMaxBytes(4 << 20); err != nil {
		t.Fatal(err)
	}
	core, err := quepaxa.New(quepaxa.Config{NodeID: "node", Cluster: quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{{ID: "node"}}}, WAL: wal, LocalMode: true})
	if err != nil {
		t.Fatal(err)
	}
	material, err := materializer.Open(t.TempDir()+"/db.sqlite", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Close()
	value := types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{})
	if _, _, err := core.Propose(context.Background(), value); err != nil {
		t.Fatal(err)
	}
	n := &Node{core: core, material: material}
	n.sqlRetentionBarrierTarget.Store(1030)
	want := errors.New("actual observation error")
	var got localtesthooks.RetentionObservation
	defer localtesthooks.SetRetentionObservation(func(event localtesthooks.RetentionObservation) { got = event })()
	n.observeSQLRetention("proposal-return", want)
	if got.Stage != "proposal-return" || got.Err != want || got.Target != 1030 || got.Applied != 0 || got.Certified != 1 || got.Recorder != 1 {
		t.Fatalf("observation=%+v", got)
	}
}
