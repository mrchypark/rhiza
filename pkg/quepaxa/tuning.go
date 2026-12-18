package quepaxa

import (
	"fmt"
	"time"
)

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
		DefaultMaxRetainedDecisionSlots = t.MaxRetainedDecisionSlots
	}
	if t.FrozenRecoveryTimeout > 0 {
		frozenRecoveryTimeout = t.FrozenRecoveryTimeout
	}
	return nil
}
