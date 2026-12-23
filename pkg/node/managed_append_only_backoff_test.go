package node

import (
	"testing"
	"time"
)

func TestCheckpointPublisherRetryDelay(t *testing.T) {
	base := time.Minute
	interval := 15 * time.Minute

	cases := []struct {
		name     string
		base     time.Duration
		interval time.Duration
		failures int
		want     time.Duration
	}{
		{"no failures", base, interval, 0, time.Minute},
		{"negative failures", base, interval, -1, time.Minute},
		{"1 failure", base, interval, 1, 2 * time.Minute},
		{"2 failures", base, interval, 2, 4 * time.Minute},
		{"3 failures capped at 5m", base, interval, 3, 5 * time.Minute},
		{"large failures capped without overflow", base, interval, 100, 5 * time.Minute},
		{"initial root retry base", 10 * time.Second, interval, 2, 40 * time.Second},
		{"interval smaller than 5m", 10 * time.Second, 2 * time.Minute, 10, 2 * time.Minute},
		{"interval smaller than base keeps base", time.Minute, 30 * time.Second, 3, time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := checkpointPublisherRetryDelay(tc.base, tc.interval, tc.failures); got != tc.want {
				t.Fatalf("checkpointPublisherRetryDelay(%s, %s, %d) = %s, want %s", tc.base, tc.interval, tc.failures, got, tc.want)
			}
		})
	}
}
