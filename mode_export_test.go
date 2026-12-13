package rhiza_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/node"
)

func TestCloseForTransitionLocalAsync(t *testing.T) {
	ctx := t.Context()
	db, err := rhiza.Open(ctx, rhiza.Config{
		Local: true, NodeID: "source", DataDir: t.TempDir(),
		ObjStoreProvider: "filesystem", ObjStoreDir: t.TempDir(),
		ObjStoreDurability: rhiza.ObjectStoreDurabilityAsync, ObjStoreSyncInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	dir := filepath.Join(t.TempDir(), "export")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := rhiza.CloseForTransition(canceled, dir, db); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled export: %v", err)
	}
	if err := rhiza.CloseForTransition(ctx, dir, db, db); err == nil {
		t.Fatal("accepted duplicate source")
	}
	// Invalid preflight calls must leave the source writable and destination unused.
	ack, err := db.KVPut(ctx, rhiza.KVMutationRequest{RequestID: "last", Key: "key", Value: []byte("final")})
	if err != nil {
		t.Fatal(err)
	}
	if err := rhiza.CloseForTransition(ctx, dir, db); err != nil {
		t.Fatal(err)
	}
	local, files, cut, err := node.ReadModeCheckpoint(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	if !local || len(files) != 2 || cut.Tip != ack.Slot || cut.Prefix == [32]byte{} {
		t.Fatalf("local=%t files=%d tip=%d last ACK=%d", local, len(files), cut.Tip, ack.Slot)
	}
	if db.Ready() {
		t.Fatal("source still ready after export")
	}
}

func TestCloseForTransitionRejectsEmptyOrClosed(t *testing.T) {
	for _, tc := range []string{"empty", "already-closed"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			db, err := rhiza.Open(ctx, rhiza.Config{Local: true, NodeID: "source", DataDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if tc == "already-closed" {
				if _, err := db.KVPut(ctx, rhiza.KVMutationRequest{RequestID: "last", Key: "key", Value: []byte("final")}); err != nil {
					t.Fatal(err)
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
			}
			root := t.TempDir()
			if err := rhiza.CloseForTransition(ctx, filepath.Join(root, "export"), db); err == nil {
				t.Fatal("accepted invalid source")
			}
			if files, err := os.ReadDir(root); err != nil || len(files) != 0 {
				t.Fatalf("failed export left files %v: %v", files, err)
			}
		})
	}
}
