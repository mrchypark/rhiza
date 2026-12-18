package types

import (
	"testing"
	"time"
)

func TestExecutionConfigTuningDefaultsAndBounds(t *testing.T) {
	if err := (ExecutionConfig{}).ValidateTuning(); err != nil {
		t.Fatalf("empty ExecutionConfig failed ValidateTuning: %v", err)
	}
	if err := DefaultExecutionTuning().ValidateTuning(); err != nil {
		t.Fatalf("DefaultExecutionTuning failed ValidateTuning: %v", err)
	}
	eff := (ExecutionConfig{}).TuningOrDefault()
	if eff.HTTPReadTimeout != 30*time.Second || eff.MaxRetainedDecisionSlots != 4096 || eff.MaxSQLBytes != 256<<10 {
		t.Fatalf("unexpected defaults: %+v", eff)
	}
	invalid := []struct {
		name   string
		mutate func(*ExecutionConfig)
	}{
		{"negative-http-read", func(c *ExecutionConfig) { c.HTTPReadTimeout = -time.Second }},
		{"renew-ge-lease", func(c *ExecutionConfig) { c.RecoveryLeaseDuration = time.Minute; c.RecoveryRenewInterval = time.Minute }},
		{"small-wal-segment", func(c *ExecutionConfig) { c.WALSegmentMaxBytes = 100 }},
		{"negative-slots", func(c *ExecutionConfig) { c.MaxRetainedDecisionSlots = -1 }},
		{"small-sql-bytes", func(c *ExecutionConfig) { c.MaxSQLBytes = 10 }},
		{"negative-batch-timeout", func(c *ExecutionConfig) { c.ExperimentalQueryBatchTimeout = -time.Millisecond }},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			var c ExecutionConfig
			tc.mutate(&c)
			if err := c.ValidateTuning(); err == nil {
				t.Fatalf("%s unexpectedly accepted", tc.name)
			}
		})
	}
}
