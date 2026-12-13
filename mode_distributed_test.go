package rhiza_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/node"
)

func TestCloseTransitionVoter(t *testing.T) {
	for _, local := range []bool{true, false} {
		t.Run(fmt.Sprintf("local=%t", local), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			configs := []rhiza.Config{{Local: true, ClusterID: "cluster", NodeID: "local", DataDir: t.TempDir()}}
			if !local {
				configs = modeVoterConfigs(t)
			}
			members := make([]string, len(configs))
			for i, cfg := range configs {
				members[i] = cfg.NodeID
			}
			slices.Sort(members)
			root := t.TempDir()
			withModeDBs(t, ctx, configs, "", func(dbs []*rhiza.DB) {
				if !local {
					if err := rhiza.CloseForTransition(ctx, filepath.Join(root, "partial"), dbs[0]); err == nil {
						t.Fatal("ordinary export accepted an incomplete voter set")
					}
				}
				if _, err := dbs[0].Execute(ctx, rhiza.ExecuteRequest{RequestID: "schema", SQL: "CREATE TABLE items (name TEXT PRIMARY KEY)"}); err != nil {
					t.Fatal(err)
				}
				last := writeModeData(t, ctx, dbs[0], "distributed")
				checkModeData(t, ctx, dbs, last)
				var first node.ModeCut
				for i, db := range dbs {
					cfg := configs[i]
					pod := fmt.Sprintf("pod-%d", i)
					dir := filepath.Join(root, pod)
					if err := rhiza.CloseTransitionVoter(ctx, db, "switch", pod, dir); err != nil {
						t.Fatal(err)
					}
					checkpoint := filepath.Join(dir, "checkpoint")
					mode, _, cut, err := node.ReadModeCheckpoint(ctx, checkpoint)
					if err != nil {
						t.Fatal(err)
					}
					if mode != local || cut.Tip < last.graph.Slot || (i != 0 && cut != first) {
						t.Fatalf("unexpected cut on %s: %+v", pod, cut)
					}
					first = cut
					manifest, err := os.ReadFile(filepath.Join(checkpoint, "manifest"))
					if err != nil {
						t.Fatal(err)
					}
					receipt, err := os.ReadFile(filepath.Join(dir, "receipt.json"))
					if err != nil {
						t.Fatal(err)
					}
					var got map[string]any
					if err := json.Unmarshal(receipt, &got); err != nil {
						t.Fatal(err)
					}
					ids := make([]any, len(members))
					for j, id := range members {
						ids[j] = id
					}
					want := map[string]any{
						"operation": "switch", "podUID": pod, "nodeID": cfg.NodeID, "clusterID": cfg.ClusterID,
						"local": local, "members": ids, "tip": float64(cut.Tip), "prefix": fmt.Sprintf("%x", cut.Prefix),
						"manifestSHA256": fmt.Sprintf("%x", sha256.Sum256(manifest)),
					}
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("receipt=%v want=%v", got, want)
					}
				}
			})
		})
	}
}

func TestCloseTransitionVoterNoPublication(t *testing.T) {
	ctx := t.Context()
	db, err := rhiza.Open(ctx, rhiza.Config{Local: true, NodeID: "local", DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	root := t.TempDir()
	dir := filepath.Join(root, "result")
	for _, ids := range [][2]string{{"", "pod"}, {"op", " "}} {
		if err := rhiza.CloseTransitionVoter(ctx, db, ids[0], ids[1], dir); err == nil || !db.Ready() {
			t.Fatal("invalid identity did not fail before close")
		}
	}
	if err := rhiza.CloseTransitionVoter(ctx, db, "op", "pod", dir); err == nil || db.Ready() {
		t.Fatal("empty voter should close without publishing")
	}
	if files, err := os.ReadDir(root); err != nil || len(files) != 0 {
		t.Fatalf("files after failure: %v err=%v", files, err)
	}
}
