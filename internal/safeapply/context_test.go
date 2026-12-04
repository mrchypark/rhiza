package safeapply

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRootCancellationAndTrust(t *testing.T) {
	r := NewRoot()
	ctx, cancel := r.WithCancel()
	defer cancel()
	if !IsTrusted(ctx) || IsTrusted(context.WithValue(ctx, struct{}{}, "x")) {
		t.Fatal("incorrect trust boundary")
	}
	r.Cancel()
	<-ctx.Done()
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatalf("error=%v", ctx.Err())
	}
}

func TestDeadlineAndChildCancellation(t *testing.T) {
	r := NewRoot()
	defer r.Cancel()
	ctx, cancel := r.WithDeadline(time.Now().Add(-time.Second))
	defer cancel()
	<-ctx.Done()
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("error=%v", ctx.Err())
	}
	child, stop := r.WithCancel()
	stop()
	if !errors.Is(child.Err(), context.Canceled) || r.Context().Err() != nil {
		t.Fatal("child cancellation affected root")
	}
}
