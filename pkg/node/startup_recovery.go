package node

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

const (
	startupRecoveryLease          = 2 * time.Minute
	startupRecoveryAdmissionGrace = 5 * time.Second
)

// startupRecoveryGuard keeps the archive head and checkpoint root selected at
// startup alive until recovery has consumed them.
type startupRecoveryGuard struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	owner  string

	mu       sync.Mutex
	err      error
	snapshot *recovery.RecoverySnapshot
	root     *checkpoint.RecoveryPin
	close    sync.Once
}

func newStartupRecoveryGuard(ctx context.Context, archive *recovery.Manager, owner string) (*startupRecoveryGuard, error) {
	ctx = localtesthooks.WithRecoveryPinCategory(ctx, localtesthooks.RecoveryPinOwnerStartup)
	workCtx, cancel := context.WithCancel(ctx)
	g := &startupRecoveryGuard{ctx: workCtx, cancel: cancel, done: make(chan struct{}), owner: owner}
	// Snapshot even an empty head. BeginRecoverySnapshot reloads under the
	// archive GC lock, closing the race where another voter publishes the first
	// suffix after this node's initial archive Load. Local filesystem archives
	// without CAS are single-voter only and cannot offer this shared fence.
	if archive != nil && archive.CASSupported() {
		snapshot, err := archive.BeginRecoverySnapshot(workCtx, owner, startupRecoveryLease)
		if err != nil {
			cancel()
			return nil, err
		}
		g.snapshot = snapshot
	}
	go g.renew()
	return g, nil
}

func startupRecoveryOwner(nodeID string) (string, error) {
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", err
	}
	return fmt.Sprintf("startup-%s-%x", nodeID, nonce), nil
}

func (g *startupRecoveryGuard) Context() context.Context { return g.ctx }

func (g *startupRecoveryGuard) Owner() string { return g.owner }

func (g *startupRecoveryGuard) Snapshot() *recovery.RecoverySnapshot {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.snapshot
}

func (g *startupRecoveryGuard) PinRoot(ctx context.Context, manager *checkpoint.Manager, root *checkpoint.Checkpoint, owner string) (*checkpoint.Checkpoint, error) {
	return g.pinRootWithBudget(ctx, manager, root, owner, startupRecoveryLease, startupRecoveryLease+startupRecoveryAdmissionGrace)
}

func (g *startupRecoveryGuard) pinRootWithBudget(ctx context.Context, manager *checkpoint.Manager, root *checkpoint.Checkpoint, owner string, lease, admissionBudget time.Duration) (*checkpoint.Checkpoint, error) {
	admissionCtx, cancel := context.WithTimeout(ctx, admissionBudget)
	defer cancel()
	stop := context.AfterFunc(g.ctx, func() {
		g.mu.Lock()
		err := g.err
		g.mu.Unlock()
		if err != nil {
			cancel()
		}
	})
	defer stop()
	var pin *checkpoint.RecoveryPin
	for {
		if err := g.Check(admissionCtx.Err()); err != nil {
			return nil, err
		}
		var err error
		pin, err = manager.PinRecoveryRoot(admissionCtx, root, owner, lease)
		if err == nil {
			break
		}
		if !errors.Is(err, checkpoint.ErrRecoveryAdmissionBusy) {
			return nil, g.Check(err)
		}
		if err := g.Check(nil); err != nil {
			return nil, err
		}
		// Only a verified pre-write refusal may wait; every admitted pin error
		// remains immediate and foreign ownership is never changed here.
		timer := time.NewTimer(time.Second)
		select {
		case <-admissionCtx.Done():
			timer.Stop()
			return nil, g.Check(fmt.Errorf("checkpoint recovery admission: %w", errors.Join(err, admissionCtx.Err())))
		case <-timer.C:
		}
	}
	g.mu.Lock()
	g.root = pin
	g.mu.Unlock()
	if err := g.Check(nil); err != nil {
		return nil, err
	}
	return pin.Root()
}

func (g *startupRecoveryGuard) Check(err error) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.err != nil {
		return g.err
	}
	return err
}

func (g *startupRecoveryGuard) renew() {
	defer close(g.done)
	ticker := time.NewTicker(startupRecoveryLease / 3)
	defer ticker.Stop()
	for {
		select {
		case <-g.ctx.Done():
			return
		case <-ticker.C:
			g.mu.Lock()
			var err error
			if g.snapshot != nil {
				err = g.snapshot.Renew(g.ctx, startupRecoveryLease)
			}
			if err == nil && g.root != nil {
				err = g.root.Renew(g.ctx, startupRecoveryLease)
			}
			if err != nil {
				g.err = err
				g.cancel()
			}
			g.mu.Unlock()
		}
	}
}

func (g *startupRecoveryGuard) Close() {
	g.close.Do(func() {
		g.cancel()
		<-g.done
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		// Carry only the recovery pin observer onto the fresh close context. The
		// background semantics, deadline, cancellation, and discarded error are
		// unchanged.
		closeCtx = localtesthooks.CarryRecoveryPinObserver(closeCtx, g.ctx)
		g.mu.Lock()
		root, snapshot := g.root, g.snapshot
		g.mu.Unlock()
		if root != nil {
			_ = root.Close(closeCtx)
		}
		if snapshot != nil {
			_ = snapshot.Close(closeCtx)
		}
	})
}
