package operator

import (
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"
)

func TestV1Alpha2RequeueScheduling(t *testing.T) {
	v1alpha2NextRequeueNS.Store(0)
	t.Cleanup(func() { v1alpha2NextRequeueNS.Store(0) })

	interval := 10 * time.Second
	now := time.Now()
	if got := nextV1Alpha2PollDelay(interval, now); got != interval {
		t.Fatalf("empty requeue delay = %v, want %v", got, interval)
	}

	// Later hint must not extend past the configured poll interval.
	scheduleV1Alpha2Requeue(30 * time.Second)
	if got := nextV1Alpha2PollDelay(interval, time.Now()); got != interval {
		t.Fatalf("capped requeue delay = %v, want %v", got, interval)
	}

	// Very small/expired hint clamps to v1alpha2MinRequeueDelay.
	scheduleV1Alpha2Requeue(-5 * time.Second)
	if got := nextV1Alpha2PollDelay(interval, time.Now()); got < v1alpha2MinRequeueDelay || got > interval {
		t.Fatalf("clamped requeue delay = %v, want [%v, %v]", got, v1alpha2MinRequeueDelay, interval)
	}

	// Concurrent callers: earliest wake time must win.
	var wg sync.WaitGroup
	delays := []time.Duration{8 * time.Second, 2 * time.Second, 5 * time.Second, 7 * time.Second}
	for _, d := range delays {
		wg.Add(1)
		go func(delay time.Duration) {
			defer wg.Done()
			scheduleV1Alpha2Requeue(delay)
		}(d)
	}
	wg.Wait()
	got := nextV1Alpha2PollDelay(interval, time.Now())
	if got > 2500*time.Millisecond || got < 1500*time.Millisecond {
		t.Fatalf("earliest concurrent requeue delay = %v, want ~2s", got)
	}

	// Consumed hint resets to default interval on the next iteration.
	if got := nextV1Alpha2PollDelay(interval, time.Now()); got != interval {
		t.Fatalf("post-consume requeue delay = %v, want %v", got, interval)
	}
}

func TestIsAPIConflict(t *testing.T) {
	if !isAPIConflict(&APIError{StatusCode: http.StatusConflict}) {
		t.Fatal("expected 409 APIError to be detected as conflict")
	}
	if !isAPIConflict(fmt.Errorf("wrapped: %w", &APIError{StatusCode: http.StatusConflict})) {
		t.Fatal("expected wrapped 409 APIError to be detected as conflict")
	}
	if isAPIConflict(&APIError{StatusCode: http.StatusUnprocessableEntity}) {
		t.Fatal("did not expect 422 APIError to be detected as conflict")
	}
	if isAPIConflict(nil) {
		t.Fatal("did not expect nil error to be detected as conflict")
	}
}
