package rhiza

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/mrchypark/rhiza/pkg/node"
)

// CloseForTransition closes one Local DB or every fixed voter of one HA
// cluster and exports their common final state to a new private directory.
// Drain application work first and keep every source offline through import.
// The directory's parent must exist and be exclusively controlled by the
// caller. The export contains application data, not source-cluster authority.
//
// Once shutdown starts, cancellation or an export failure still closes all
// supplied DBs. Do not use a checkpoint unless this call returns nil.
func CloseForTransition(ctx context.Context, dir string, dbs ...*DB) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	nodes := make([]*node.Node, len(dbs))
	for i, db := range dbs {
		if db == nil || db.node == nil {
			return errors.New("nil mode export handle")
		}
		nodes[i] = db.node
	}
	plan, err := node.PrepareModeExport(nodes)
	if err != nil {
		return err
	}
	return closeModeExport(ctx, dir, plan, dbs)
}

func closeModeExport(ctx context.Context, dir string, plan *node.ModeExport, dbs []*DB) (resultErr error) {
	dir = filepath.Clean(dir)
	if _, err := os.Lstat(dir); err == nil {
		return errors.New("mode export destination already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	parent := filepath.Dir(dir)
	stage, err := os.MkdirTemp(parent, ".rhiza-mode-")
	if err != nil {
		return err
	}
	defer func() {
		if stage != "" {
			resultErr = errors.Join(resultErr, os.RemoveAll(stage))
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	var wg sync.WaitGroup
	results := make([]error, len(dbs))
	for i, db := range dbs {
		wg.Go(func() {
			results[i] = errors.New("mode export handle already closed")
			db.closeOnce.Do(func() {
				db.closeErr = plan.Shutdown(ctx, i, stage)
				db.cancel()
				results[i] = db.closeErr
			})
		})
	}
	wg.Wait()
	if err := errors.Join(results...); err != nil {
		return fmt.Errorf("close mode export voters: %w", err)
	}
	if err := plan.Seal(ctx, stage); err != nil {
		return fmt.Errorf("seal mode export: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(stage, dir); err != nil {
		return err
	}
	stage = ""
	f, err := os.Open(parent)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}
