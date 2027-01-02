package recovery

import (
	"fmt"
	"sync/atomic"
	"time"
)

const (
	defaultArchiveSyncTimeout = 5 * time.Minute
	defaultForkLease          = 10 * time.Minute
)

var (
	activeArchiveSyncTimeout atomic.Int64
	activeForkLease          atomic.Int64
)

func init() {
	activeArchiveSyncTimeout.Store(int64(defaultArchiveSyncTimeout))
	activeForkLease.Store(int64(defaultForkLease))
}

func archiveSyncTimeoutDuration() time.Duration {
	if v := activeArchiveSyncTimeout.Load(); v > 0 {
		return time.Duration(v)
	}
	return defaultArchiveSyncTimeout
}

func forkLeaseDuration() time.Duration {
	if v := activeForkLease.Load(); v > 0 {
		return time.Duration(v)
	}
	return defaultForkLease
}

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
		activeArchiveSyncTimeout.Store(int64(t.ArchiveSyncTimeout))
	}
	if t.ForkLeaseDuration > 0 {
		activeForkLease.Store(int64(t.ForkLeaseDuration))
	}
	return nil
}
