// Package partitionread carries a voter-configured snapshot budget through
// the regular managed read path. No budget is accepted from the wire.
package partitionread

import (
	"context"
	"errors"
)

type Limits struct {
	Rows, Bytes int
}

func (l Limits) Validate() error {
	if l.Rows < 1 || l.Rows > 1_000_000 || l.Bytes < 1 || l.Bytes > 64<<20 {
		return errors.New("invalid partition source limits")
	}
	return nil
}

type key struct{}

type read struct {
	sql, partition string
	limits         Limits
}

func WithLimits(ctx context.Context, sql, partition string, limits Limits) context.Context {
	return context.WithValue(ctx, key{}, read{sql, partition, limits})
}

// ForQuery excludes incidental queries made under the same context.
func ForQuery(ctx context.Context, sql string, args []any) (Limits, bool) {
	r, ok := ctx.Value(key{}).(read)
	if !ok || sql != r.sql || len(args) != 1 || args[0] != r.partition || r.limits.Validate() != nil {
		return Limits{}, false
	}
	return r.limits, true
}
