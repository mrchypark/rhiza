package rhiza

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/node"
)

// RestoreModeCheckpoint installs a trusted CloseForTransition export offline.
// Supply either a new Local directory or every freshly prepared persistent
// voter of one fixed cluster. No process may start until this call succeeds.
// On failure discard all destination directories, not the source or export.
// This is not leader election, fencing, or disaster recovery.
func RestoreModeCheckpoint(ctx context.Context, dir string, targets ...Config) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	local, files, cut, err := node.ReadModeCheckpoint(ctx, dir)
	if err != nil {
		return fmt.Errorf("read mode checkpoint: %w", err)
	}
	if err := checkModeTargets(local, targets); err != nil {
		return err
	}
	for i, c := range targets {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := installModeTarget(ctx, c, files, cut); err != nil {
			return fmt.Errorf("target %d: %w", i, err)
		}
	}
	return nil
}

func installModeTarget(ctx context.Context, c Config, files []materializer.CheckpointFile, cut node.ModeCut) error {
	cfg, err := executionConfig(c)
	if err != nil {
		return err
	}
	if c.Local {
		if err := os.Mkdir(c.DataDir, 0700); err != nil {
			return fmt.Errorf("create fresh Local target: %w", err)
		}
	}
	if err := node.InstallModeCheckpoint(ctx, cfg, files, cut.Tip, cut.Prefix); err != nil {
		return fmt.Errorf("install mode checkpoint: %w", err)
	}
	parent, err := os.Open(filepath.Dir(c.DataDir))
	if err != nil {
		return err
	}
	if err := errors.Join(parent.Sync(), parent.Close()); err != nil {
		return fmt.Errorf("sync target parent: %w", err)
	}
	return nil
}

func checkModeTargets(sourceLocal bool, targets []Config) error {
	if len(targets) == 0 {
		return errors.New("mode transition requires a target")
	}
	first := targets[0]
	if first.Local == sourceLocal {
		return errors.New("mode transition requires the opposite mode")
	}
	if first.Local {
		if len(targets) != 1 || len(first.Members) != 0 {
			return errors.New("expected a single Local target")
		}
	} else if len(targets) < 3 || len(first.Members) != len(targets) {
		return errors.New("expected every voter of a fresh fixed HA roster of at least three")
	}
	ids := make([]NodeID, len(targets))
	for i, c := range targets {
		if c.Local != first.Local || c.ClusterID != first.ClusterID || !slices.Equal(c.Members, first.Members) ||
			c.DataDir == "" || c.NodeID == "" || c.PreparedStartup != nil || c.Learner != nil || c.EnableReconfiguration ||
			c.ObjStoreProvider != "" || c.ObjStoreBucket != "" || c.ObjStoreDir != "" || c.ObjStoreEndpoint != "" ||
			c.ObjStorePrefix != "" || c.ObjStoreAzureConnectionString != "" {
			return fmt.Errorf("target %d requires matching, unmanaged disk-only configuration", i)
		}
		ids[i] = NodeID(c.NodeID)
	}
	if first.Local {
		return nil
	}
	cluster, err := node.PersistentClusterID(ids)
	if err != nil || cluster != first.ClusterID {
		return errors.New("persistent cluster ID does not match target voter set")
	}
	for _, m := range first.Members {
		if !slices.Contains(ids, m.ID) || m.WALIdentity != string(m.ID) {
			return errors.New("target membership does not match prepared voters")
		}
	}
	return nil
}
