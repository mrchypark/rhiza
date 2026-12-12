//go:build rhiza_local_testhooks

package localtesthooks

import "context"

type managedControlLoopKey struct{}

// WithManagedControlLoop marks only the independent membership-control task.
// It does not mark the Host lifetime or application request contexts.
func WithManagedControlLoop(ctx context.Context) context.Context {
	return context.WithValue(ctx, managedControlLoopKey{}, true)
}

func IsManagedControlLoop(ctx context.Context) bool {
	marked, _ := ctx.Value(managedControlLoopKey{}).(bool)
	return marked
}
