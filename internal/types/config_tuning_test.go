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
	if eff.WALSyncInterval != time.Second ||
		eff.WALGroupCommitDelay != 0 ||
		eff.WALAsyncPeriodicSync ||
		eff.GenerationGuardLeaseTTL != 250*time.Millisecond ||
		eff.AdmissionLeaseTTL != 250*time.Millisecond ||
		eff.ObjStoreFlushMaxSlots != 512 ||
		eff.ObjStoreFlushMaxBytes != 4<<20 ||
		eff.MaxUnflushedWALBytes != 0 {
		t.Fatalf("unexpected new tuning defaults: %+v", eff)
	}
	disabled := (ExecutionConfig{
		GenerationGuardLeaseTTL: -1,
		AdmissionLeaseTTL:       -time.Millisecond,
		ObjStoreFlushMaxSlots:   -1,
		ObjStoreFlushMaxBytes:   -1,
	})
	if err := disabled.ValidateTuning(); err != nil {
		t.Fatalf("negative disable settings rejected: %v", err)
	}
	if got := disabled.TuningOrDefault(); got.GenerationGuardLeaseTTL != -1 ||
		got.AdmissionLeaseTTL != -time.Millisecond ||
		got.ObjStoreFlushMaxSlots != -1 ||
		got.ObjStoreFlushMaxBytes != -1 {
		t.Fatalf("TuningOrDefault overwrote negative disable settings: %+v", got)
	}
	validBounds := []struct {
		name   string
		mutate func(*ExecutionConfig)
	}{
		{"wal-sync-min", func(c *ExecutionConfig) { c.WALSyncInterval = 10 * time.Millisecond }},
		{"wal-sync-max", func(c *ExecutionConfig) { c.WALSyncInterval = time.Minute }},
		{"group-commit-zero", func(c *ExecutionConfig) { c.WALGroupCommitDelay = 0 }},
		{"group-commit-max", func(c *ExecutionConfig) { c.WALGroupCommitDelay = 10 * time.Millisecond }},
		{"wal-async-periodic", func(c *ExecutionConfig) { c.WALAsyncPeriodicSync = true }},
		{"gen-lease-min", func(c *ExecutionConfig) { c.GenerationGuardLeaseTTL = 10 * time.Millisecond }},
		{"gen-lease-max", func(c *ExecutionConfig) { c.GenerationGuardLeaseTTL = 30 * time.Second }},
		{"adm-lease-min", func(c *ExecutionConfig) { c.AdmissionLeaseTTL = 10 * time.Millisecond }},
		{"adm-lease-max", func(c *ExecutionConfig) { c.AdmissionLeaseTTL = 30 * time.Second }},
		{"flush-slots-min", func(c *ExecutionConfig) { c.ObjStoreFlushMaxSlots = 1 }},
		{"flush-slots-max", func(c *ExecutionConfig) { c.ObjStoreFlushMaxSlots = 65536 }},
		{"flush-bytes-min", func(c *ExecutionConfig) { c.ObjStoreFlushMaxBytes = 64 << 10 }},
		{"flush-bytes-max", func(c *ExecutionConfig) { c.ObjStoreFlushMaxBytes = 64 << 20 }},
		{"max-unflushed-min", func(c *ExecutionConfig) { c.MaxUnflushedWALBytes = 64 << 10 }},
	}
	for _, tc := range validBounds {
		t.Run("valid-"+tc.name, func(t *testing.T) {
			var c ExecutionConfig
			tc.mutate(&c)
			if err := c.ValidateTuning(); err != nil {
				t.Fatalf("%s unexpectedly rejected: %v", tc.name, err)
			}
		})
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
		{"negative-wal-sync", func(c *ExecutionConfig) { c.WALSyncInterval = -time.Millisecond }},
		{"small-wal-sync", func(c *ExecutionConfig) { c.WALSyncInterval = 9 * time.Millisecond }},
		{"large-wal-sync", func(c *ExecutionConfig) { c.WALSyncInterval = time.Minute + time.Millisecond }},
		{"negative-group-commit", func(c *ExecutionConfig) { c.WALGroupCommitDelay = -time.Microsecond }},
		{"large-group-commit", func(c *ExecutionConfig) { c.WALGroupCommitDelay = 11 * time.Millisecond }},
		{"small-gen-lease", func(c *ExecutionConfig) { c.GenerationGuardLeaseTTL = 9 * time.Millisecond }},
		{"large-gen-lease", func(c *ExecutionConfig) { c.GenerationGuardLeaseTTL = 31 * time.Second }},
		{"small-adm-lease", func(c *ExecutionConfig) { c.AdmissionLeaseTTL = 9 * time.Millisecond }},
		{"large-adm-lease", func(c *ExecutionConfig) { c.AdmissionLeaseTTL = 31 * time.Second }},
		{"large-flush-slots", func(c *ExecutionConfig) { c.ObjStoreFlushMaxSlots = 65537 }},
		{"small-flush-bytes", func(c *ExecutionConfig) { c.ObjStoreFlushMaxBytes = (64 << 10) - 1 }},
		{"large-flush-bytes", func(c *ExecutionConfig) { c.ObjStoreFlushMaxBytes = (64 << 20) + 1 }},
		{"negative-max-unflushed", func(c *ExecutionConfig) { c.MaxUnflushedWALBytes = -1 }},
		{"small-max-unflushed", func(c *ExecutionConfig) { c.MaxUnflushedWALBytes = (64 << 10) - 1 }},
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
