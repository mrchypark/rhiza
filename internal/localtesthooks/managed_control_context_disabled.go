//go:build !rhiza_local_testhooks

package localtesthooks

import "context"

func WithManagedControlLoop(ctx context.Context) context.Context { return ctx }
func IsManagedControlLoop(context.Context) bool                  { return false }
