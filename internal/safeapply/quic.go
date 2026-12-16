package safeapply

import (
	"context"
	"time"

	"github.com/quic-go/quic-go"
)

// QUICStream is for accepted learner streams without a ConnContext hook.
// In quic-go v0.66.0 newSendStream owns a context.WithCancelCause child:
// Done and Err are local to that child. Never forward Value or Deadline to
// a potential ancestor under a graph lock. Snapshot the deadline before entry.
// Stream.SetDeadline remains an I/O deadline, not a context deadline.
func QUICStream(stream *quic.Stream) context.Context {
	ctx := stream.Context()
	deadline, ok := ctx.Deadline()
	return trusted{&streamContext{source: ctx, deadline: deadline, hasDeadline: ok}}
}

type streamContext struct {
	source      context.Context
	deadline    time.Time
	hasDeadline bool
}

func (s *streamContext) Deadline() (time.Time, bool) { return s.deadline, s.hasDeadline }
func (s *streamContext) Done() <-chan struct{}       { return s.source.Done() }
func (s *streamContext) Err() error                  { return s.source.Err() }
func (s *streamContext) Value(any) any               { return nil }
