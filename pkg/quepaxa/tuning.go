package quepaxa

import (
	"fmt"
	"sync/atomic"
	"time"
)

const defaultFrozenRecoveryTimeout = 500 * time.Millisecond

var (
	activeMaxRetainedDecisionSlots atomic.Int64
	activeFrozenRecoveryTimeout    atomic.Int64
)

func init() {
	activeFrozenRecoveryTimeout.Store(int64(defaultFrozenRecoveryTimeout))
}

func maxRetainedDecisionSlots() int {
	if v := int(activeMaxRetainedDecisionSlots.Load()); v > 0 {
		return v
	}
	return DefaultMaxRetainedDecisionSlots
}

func frozenRecoveryTimeoutDuration() time.Duration {
	if v := activeFrozenRecoveryTimeout.Load(); v > 0 {
		return time.Duration(v)
	}
	return defaultFrozenRecoveryTimeout
}

// Tuning configures consensus memory bounds and recovery timeouts.
type Tuning struct {
	MaxRetainedDecisionSlots int
	FrozenRecoveryTimeout    time.Duration
}

// ConfigureTuning validates and applies consensus tuning overrides.
func ConfigureTuning(t Tuning) error {
	if t.MaxRetainedDecisionSlots < 0 || (t.MaxRetainedDecisionSlots > 0 && (t.MaxRetainedDecisionSlots < 64 || t.MaxRetainedDecisionSlots > 1_000_000)) {
		return fmt.Errorf("max_retained_decision_slots %d out of range [64, 1000000]", t.MaxRetainedDecisionSlots)
	}
	if t.FrozenRecoveryTimeout < 0 || (t.FrozenRecoveryTimeout > 0 && (t.FrozenRecoveryTimeout < 10*time.Millisecond || t.FrozenRecoveryTimeout > time.Minute)) {
		return fmt.Errorf("frozen_recovery_timeout %s out of range [10ms, 1m]", t.FrozenRecoveryTimeout)
	}
	if t.MaxRetainedDecisionSlots > 0 {
		activeMaxRetainedDecisionSlots.Store(int64(t.MaxRetainedDecisionSlots))
	}
	if t.FrozenRecoveryTimeout > 0 {
		activeFrozenRecoveryTimeout.Store(int64(t.FrozenRecoveryTimeout))
	}
	return nil
}
