package recovery

import (
	"fmt"
	"time"
)

// Tuning configures archive sync and fork lease durations.
type Tuning struct {
	ArchiveSyncTimeout time.Duration
	ForkLeaseDuration  time.Duration
}

// ConfigureTuning validates and applies recovery tuning overrides.
func ConfigureTuning(t Tuning) error {
	if t.ArchiveSyncTimeout < 0 || (t.ArchiveSyncTimeout > 0 && (t.ArchiveSyncTimeout < time.Second || t.ArchiveSyncTimeout > 2*time.Hour)) {
		return fmt.Errorf("archive_sync_timeout %s out of range [1s, 2h]", t.ArchiveSyncTimeout)
	}
	if t.ForkLeaseDuration < 0 || (t.ForkLeaseDuration > 0 && (t.ForkLeaseDuration < 10*time.Second || t.ForkLeaseDuration > 2*time.Hour)) {
		return fmt.Errorf("fork_lease_duration %s out of range [10s, 2h]", t.ForkLeaseDuration)
	}
	if t.ArchiveSyncTimeout > 0 {
		archiveSyncTimeout = t.ArchiveSyncTimeout
	}
	if t.ForkLeaseDuration > 0 {
		forkLease = t.ForkLeaseDuration
	}
	return nil
}
