package operator

import (
	"fmt"
	"sync/atomic"
	"time"
)

// OperatorTimeouts configures operator HTTP, probe, leader-election, fencing,
// and controller polling timeouts/intervals. Zero values default to their
// standard operational values; negative or out-of-range values are rejected.
type OperatorTimeouts struct {
	HTTPTimeout                      time.Duration `json:"httpTimeout,omitempty"`
	ProbeTimeout                     time.Duration `json:"probeTimeout,omitempty"`
	MembershipTimeout                time.Duration `json:"membershipTimeout,omitempty"`
	MaxFenceTimeout                  time.Duration `json:"maxFenceTimeout,omitempty"`
	LeaseDuration                    time.Duration `json:"leaseDuration,omitempty"`
	RenewDeadline                    time.Duration `json:"renewDeadline,omitempty"`
	RetryPeriod                      time.Duration `json:"retryPeriod,omitempty"`
	ReplicaCheckWait                 time.Duration `json:"replicaCheckWait,omitempty"`
	ReplicaCheckTTL                  time.Duration `json:"replicaCheckTTL,omitempty"`
	ModePollInterval                 time.Duration `json:"modePollInterval,omitempty"`
	IndependentQuietWindowMinSeconds int64         `json:"independentQuietWindowMinSeconds,omitempty"`
	AttestationClockSkew             time.Duration `json:"attestationClockSkew,omitempty"`
}

// DefaultOperatorTimeouts returns the default operator timeout configuration.
func DefaultOperatorTimeouts() OperatorTimeouts {
	return OperatorTimeouts{
		HTTPTimeout:                      30 * time.Second,
		ProbeTimeout:                     3 * time.Second,
		MembershipTimeout:                10 * time.Second,
		MaxFenceTimeout:                  10 * time.Second,
		LeaseDuration:                    15 * time.Second,
		RenewDeadline:                    10 * time.Second,
		RetryPeriod:                      2 * time.Second,
		ReplicaCheckWait:                 6 * time.Second,
		ReplicaCheckTTL:                  10 * time.Second,
		ModePollInterval:                 time.Second,
		IndependentQuietWindowMinSeconds: 30,
		AttestationClockSkew:             2 * time.Minute,
	}
}

// WithDefaults returns a copy of t with any zero fields populated by defaults.
func (t OperatorTimeouts) WithDefaults() OperatorTimeouts {
	d := DefaultOperatorTimeouts()
	if t.HTTPTimeout == 0 {
		t.HTTPTimeout = d.HTTPTimeout
	}
	if t.ProbeTimeout == 0 {
		t.ProbeTimeout = d.ProbeTimeout
	}
	if t.MembershipTimeout == 0 {
		t.MembershipTimeout = d.MembershipTimeout
	}
	if t.MaxFenceTimeout == 0 {
		t.MaxFenceTimeout = d.MaxFenceTimeout
	}
	if t.LeaseDuration == 0 {
		t.LeaseDuration = d.LeaseDuration
	}
	if t.RenewDeadline == 0 {
		t.RenewDeadline = d.RenewDeadline
	}
	if t.RetryPeriod == 0 {
		t.RetryPeriod = d.RetryPeriod
	}
	if t.ReplicaCheckWait == 0 {
		t.ReplicaCheckWait = d.ReplicaCheckWait
	}
	if t.ReplicaCheckTTL == 0 {
		t.ReplicaCheckTTL = d.ReplicaCheckTTL
	}
	if t.ModePollInterval == 0 {
		t.ModePollInterval = d.ModePollInterval
	}
	if t.IndependentQuietWindowMinSeconds == 0 {
		t.IndependentQuietWindowMinSeconds = d.IndependentQuietWindowMinSeconds
	}
	if t.AttestationClockSkew == 0 {
		t.AttestationClockSkew = d.AttestationClockSkew
	}
	return t
}

// Validate checks that all operator timeout fields are within safe operational bounds.
func (t OperatorTimeouts) Validate() error {
	c := t.WithDefaults()
	if c.HTTPTimeout < time.Second || c.HTTPTimeout > 10*time.Minute {
		return fmt.Errorf("httpTimeout %s out of range [1s, 10m]", c.HTTPTimeout)
	}
	if c.ProbeTimeout < 100*time.Millisecond || c.ProbeTimeout > time.Minute {
		return fmt.Errorf("probeTimeout %s out of range [100ms, 1m]", c.ProbeTimeout)
	}
	if c.MembershipTimeout < time.Second || c.MembershipTimeout > 5*time.Minute {
		return fmt.Errorf("membershipTimeout %s out of range [1s, 5m]", c.MembershipTimeout)
	}
	if c.MaxFenceTimeout < time.Second || c.MaxFenceTimeout > 5*time.Minute {
		return fmt.Errorf("maxFenceTimeout %s out of range [1s, 5m]", c.MaxFenceTimeout)
	}
	if c.LeaseDuration < 2*time.Second || c.LeaseDuration > 10*time.Minute {
		return fmt.Errorf("leaseDuration %s out of range [2s, 10m]", c.LeaseDuration)
	}
	if c.RenewDeadline <= 0 || c.RenewDeadline >= c.LeaseDuration {
		return fmt.Errorf("renewDeadline %s must be in (0, leaseDuration %s)", c.RenewDeadline, c.LeaseDuration)
	}
	if c.RetryPeriod < 100*time.Millisecond || c.RetryPeriod >= c.RenewDeadline {
		return fmt.Errorf("retryPeriod %s must be in [100ms, renewDeadline %s)", c.RetryPeriod, c.RenewDeadline)
	}
	if c.ReplicaCheckWait < time.Second || c.ReplicaCheckWait > 5*time.Minute {
		return fmt.Errorf("replicaCheckWait %s out of range [1s, 5m]", c.ReplicaCheckWait)
	}
	if c.ReplicaCheckTTL < c.ReplicaCheckWait || c.ReplicaCheckTTL > 10*time.Minute {
		return fmt.Errorf("replicaCheckTTL %s must be in [replicaCheckWait %s, 10m]", c.ReplicaCheckTTL, c.ReplicaCheckWait)
	}
	if c.ModePollInterval < 100*time.Millisecond || c.ModePollInterval > time.Minute {
		return fmt.Errorf("modePollInterval %s out of range [100ms, 1m]", c.ModePollInterval)
	}
	if c.IndependentQuietWindowMinSeconds < 1 || c.IndependentQuietWindowMinSeconds > 86400 {
		return fmt.Errorf("independentQuietWindowMinSeconds %d out of range [1, 86400]", c.IndependentQuietWindowMinSeconds)
	}
	if t.AttestationClockSkew < 0 || c.AttestationClockSkew > time.Hour {
		return fmt.Errorf("attestationClockSkew %s out of range [0, 1h]", t.AttestationClockSkew)
	}
	return nil
}

var activeOperatorTimeouts atomic.Pointer[OperatorTimeouts]

func init() {
	d := DefaultOperatorTimeouts()
	activeOperatorTimeouts.Store(&d)
}

// ConfigureOperatorTimeouts validates and installs operator timeouts process-wide.
func ConfigureOperatorTimeouts(t OperatorTimeouts) error {
	if err := t.Validate(); err != nil {
		return err
	}
	c := t.WithDefaults()
	activeOperatorTimeouts.Store(&c)
	v1alpha2ReplicaCheckWait = c.ReplicaCheckWait
	v1alpha2ReplicaCheckTTL = c.ReplicaCheckTTL
	return nil
}

func operatorTimeouts() OperatorTimeouts {
	if p := activeOperatorTimeouts.Load(); p != nil {
		return *p
	}
	return DefaultOperatorTimeouts()
}
