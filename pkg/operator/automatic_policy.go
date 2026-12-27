package operator

import (
	"encoding/json"
	"fmt"
	"math"
	"time"
)

const (
	maxPolicySeconds           = int64(math.MaxInt64 / int64(time.Second))
	DefaultFailureGraceSeconds = int64(30)
	DefaultCooldownSeconds     = int64(60)
	DefaultMaxRecoveriesPerDay = 64
)

// AutoDecision is a string enum for automatic recovery decisions.
type AutoDecision string

const (
	AutoHealthy  AutoDecision = "Healthy"
	AutoDegraded AutoDecision = "Degraded"
	AutoSuspect  AutoDecision = "Suspect"
	AutoBlocked  AutoDecision = "Blocked"
	AutoRecover  AutoDecision = "Recover"
)

// AutoPolicy configures automatic recovery thresholds.
// MaxRecoveriesPerDay defaults to DefaultMaxRecoveriesPerDay (64) when omitted
// from JSON; an explicit 0 disables the daily limit (unlimited).
type AutoPolicy struct {
	FailureGraceSeconds int64 `json:"failureGraceSeconds"`
	CooldownSeconds     int64 `json:"cooldownSeconds"`
	MaxRecoveriesPerDay int   `json:"maxRecoveriesPerDay"`
	AllowDataLoss       bool  `json:"allowDataLoss"`
}

// UnmarshalJSON defaults omitted policy fields (FailureGraceSeconds=30,
// CooldownSeconds=60, MaxRecoveriesPerDay=64), while preserving explicit 0s
// (so explicit 0 blocks grace/cooldown and disables the daily cap).
func (p *AutoPolicy) UnmarshalJSON(data []byte) error {
	type autoPolicyAlias AutoPolicy
	var raw struct {
		autoPolicyAlias
		FailureGraceSeconds *int64 `json:"failureGraceSeconds"`
		CooldownSeconds     *int64 `json:"cooldownSeconds"`
		MaxRecoveriesPerDay *int   `json:"maxRecoveriesPerDay"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*p = AutoPolicy(raw.autoPolicyAlias)
	if raw.FailureGraceSeconds == nil {
		p.FailureGraceSeconds = DefaultFailureGraceSeconds
	} else {
		p.FailureGraceSeconds = *raw.FailureGraceSeconds
	}
	if raw.CooldownSeconds == nil {
		p.CooldownSeconds = DefaultCooldownSeconds
	} else {
		p.CooldownSeconds = *raw.CooldownSeconds
	}
	if raw.MaxRecoveriesPerDay == nil {
		p.MaxRecoveriesPerDay = DefaultMaxRecoveriesPerDay
	} else {
		p.MaxRecoveriesPerDay = *raw.MaxRecoveriesPerDay
	}
	return nil
}

// AutoObservation describes the current observable cluster state.
type AutoObservation struct {
	Known          bool
	Voters         int
	Reachable      int
	QuorumVerified bool
	StoreAvailable bool
	Durability     string
}

// DecideAutoRecovery is a pure function that decides whether automatic
// recovery should proceed given policy, observation, and time context.
// completed lists UTC timestamps of recoveries completed within the
// sliding 24-hour window. suspectedSince is the persisted timestamp of
// when the node first became suspect (zero value means unknown).
func DecideAutoRecovery(
	policy AutoPolicy,
	obs AutoObservation,
	now time.Time,
	suspectedSince time.Time,
	completed []time.Time,
) (AutoDecision, string) {
	// Validate policy fields.
	if policy.FailureGraceSeconds < 0 || policy.CooldownSeconds <= 0 || policy.MaxRecoveriesPerDay < 0 {
		return AutoBlocked, "policy fields FailureGraceSeconds must be non-negative, CooldownSeconds must be positive, and MaxRecoveriesPerDay must be non-negative"
	}
	if policy.FailureGraceSeconds > maxPolicySeconds || policy.CooldownSeconds > maxPolicySeconds {
		return AutoBlocked, "policy duration exceeds time.Duration"
	}

	// Unknown observation — cannot decide.
	if !obs.Known {
		return AutoBlocked, "observation unknown"
	}

	// Store unavailable or invalid durability mode — blocked.
	if !obs.StoreAvailable {
		return AutoBlocked, "object store unavailable"
	}
	if obs.Durability != "async" && obs.Durability != "before-ack" {
		return AutoBlocked, "invalid durability mode: must be async or before-ack"
	}

	// Full quorum with all voters reachable — healthy.
	if obs.QuorumVerified && obs.Reachable >= obs.Voters && obs.Voters > 0 {
		return AutoHealthy, "quorum verified and all voters reachable"
	}

	// Quorum verified but some voters unreachable — degraded.
	if obs.QuorumVerified {
		return AutoDegraded, "quorum verified but some voters unreachable"
	}

	// Policy gates (allowDataLoss, 24h recovery limit, cooldown) block
	// automatic recovery regardless of grace timer state. Checking them before
	// FailureGraceSeconds prevents starting and immediately resetting
	// quorum-lost-since annotations in a tight loop while blocked.
	if obs.Durability == "async" && !policy.AllowDataLoss {
		return AutoBlocked, "async source requires allowDataLoss for recovery"
	}

	if policy.MaxRecoveriesPerDay > 0 {
		// Sliding 24-hour cooldown: count completions in the last 24h.
		cutoff := now.Add(-24 * time.Hour)
		recoveriesToday := 0
		for _, t := range completed {
			if t.After(cutoff) {
				recoveriesToday++
			}
		}
		if recoveriesToday >= policy.MaxRecoveriesPerDay {
			return AutoBlocked, fmt.Sprintf("recovery limit %d/%d per 24h reached", recoveriesToday, policy.MaxRecoveriesPerDay)
		}
	}

	// Rate limit: must wait CooldownSeconds since last completion.
	var lastCompletion time.Time
	for _, t := range completed {
		if t.After(lastCompletion) {
			lastCompletion = t
		}
	}
	if !lastCompletion.IsZero() && now.Sub(lastCompletion) < time.Duration(policy.CooldownSeconds)*time.Second {
		return AutoBlocked, "cooldown period not elapsed"
	}

	// No verified quorum — require persisted suspect timestamp unless grace is 0.
	if policy.FailureGraceSeconds > 0 {
		if suspectedSince.IsZero() {
			return AutoSuspect, "no verified quorum and suspect timestamp not persisted"
		}

		// Not yet past the grace period — still suspect.
		elapsed := now.Sub(suspectedSince)
		if elapsed < time.Duration(policy.FailureGraceSeconds)*time.Second {
			return AutoSuspect, "within failure grace period"
		}
	}

	return AutoRecover, "recovery authorized"
}
