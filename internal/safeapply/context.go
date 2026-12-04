// Package safeapply creates cancellation contexts whose methods cannot invoke
// caller-supplied code while a materializer transaction holds its locks.
package safeapply

import (
	"context"
	"time"
)

// Root owns a cancellation tree rooted only in the standard background context.
type Root struct {
	ctx    context.Context
	cancel context.CancelFunc
}

func NewRoot() *Root {
	ctx, cancel := context.WithCancel(context.Background())
	return &Root{ctx: ctx, cancel: cancel}
}

func (r *Root) Context() context.Context { return r.ctx }
func (r *Root) Cancel()                  { r.cancel() }

type trusted struct{ context.Context }

func (r *Root) WithCancel() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(r.ctx)
	return trusted{ctx}, cancel
}

func (r *Root) WithDeadline(deadline time.Time) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithDeadline(r.ctx, deadline)
	return trusted{ctx}, cancel
}

// IsTrusted never accepts a caller-provided wrapper or parent context.
func IsTrusted(ctx context.Context) bool { _, ok := ctx.(trusted); return ok }
