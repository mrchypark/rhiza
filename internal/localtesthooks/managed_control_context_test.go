//go:build rhiza_local_testhooks

package localtesthooks

import (
	"context"
	"testing"
)

func TestManagedControlLoopMarkerDoesNotLeakToRequests(t *testing.T) {
	lifetime, cancel := context.WithCancel(context.Background())
	defer cancel()
	control := WithManagedControlLoop(lifetime)
	request, finish := context.WithCancel(lifetime)
	defer finish()
	if !IsManagedControlLoop(control) || IsManagedControlLoop(request) || IsManagedControlLoop(lifetime) {
		t.Fatal("control marker escaped its task context")
	}
	cancel()
	if control.Err() != context.Canceled || request.Err() != context.Canceled {
		t.Fatal("task contexts lost lifetime cancellation")
	}
}
