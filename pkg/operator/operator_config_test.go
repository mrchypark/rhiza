package operator

import (
	"testing"
	"time"
)

func TestOperatorTimeoutsDefaultsAndBounds(t *testing.T) {
	t.Cleanup(func() {
		_ = ConfigureOperatorTimeouts(DefaultOperatorTimeouts())
	})
	d := DefaultOperatorTimeouts()
	if d.ProbeTimeout != 5*time.Second {
		t.Fatalf("default ProbeTimeout = %s, want 5s", d.ProbeTimeout)
	}
	if err := d.Validate(); err != nil {
		t.Fatalf("default timeouts invalid: %v", err)
	}
	if err := (OperatorTimeouts{}).Validate(); err != nil {
		t.Fatalf("zero timeouts should default cleanly: %v", err)
	}
	custom := OperatorTimeouts{
		HTTPTimeout:                      45 * time.Second,
		ProbeTimeout:                     7 * time.Second,
		MembershipTimeout:                15 * time.Second,
		MaxFenceTimeout:                  20 * time.Second,
		LeaseDuration:                    20 * time.Second,
		RenewDeadline:                    12 * time.Second,
		RetryPeriod:                      3 * time.Second,
		ReplicaCheckWait:                 8 * time.Second,
		ReplicaCheckTTL:                  16 * time.Second,
		ModePollInterval:                 2 * time.Second,
		IndependentQuietWindowMinSeconds: 45,
		AttestationClockSkew:             3 * time.Minute,
	}
	if err := ConfigureOperatorTimeouts(custom); err != nil {
		t.Fatalf("custom timeouts rejected: %v", err)
	}
	if got := operatorTimeouts(); got != custom {
		t.Fatalf("operatorTimeouts() = %+v, want %+v", got, custom)
	}
	invalid := []struct {
		name   string
		mutate func(*OperatorTimeouts)
	}{
		{"http-too-small", func(o *OperatorTimeouts) { o.HTTPTimeout = 100 * time.Millisecond }},
		{"probe-too-large", func(o *OperatorTimeouts) { o.ProbeTimeout = 2 * time.Minute }},
		{"renew-ge-lease", func(o *OperatorTimeouts) { o.LeaseDuration = 10 * time.Second; o.RenewDeadline = 10 * time.Second }},
		{"retry-ge-renew", func(o *OperatorTimeouts) { o.RenewDeadline = 5 * time.Second; o.RetryPeriod = 5 * time.Second }},
		{"ttl-lt-wait", func(o *OperatorTimeouts) { o.ReplicaCheckWait = 10 * time.Second; o.ReplicaCheckTTL = 5 * time.Second }},
		{"quiet-negative", func(o *OperatorTimeouts) { o.IndependentQuietWindowMinSeconds = -1 }},
		{"skew-negative", func(o *OperatorTimeouts) { o.AttestationClockSkew = -time.Second }},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			o := DefaultOperatorTimeouts()
			tc.mutate(&o)
			if err := o.Validate(); err == nil {
				t.Fatalf("%s unexpectedly accepted", tc.name)
			}
		})
	}
}
