package managedbootstrap

import (
	"context"
	"errors"
	"testing"
)

func TestProbeBootstrapToleratesOperatorSpecFieldsAcrossRestarts(t *testing.T) {
	f, _ := newGuardBootstrapStatusFixture(t)
	ctx := context.Background()

	// 1. Committed cluster: simulate repeated Pod restarts while patching
	// spec.podDisruptionBudget (omitted -> disabled -> re-enabled) and adding
	// future operator-only spec fields.
	spec := f.obj["spec"].(map[string]any)
	for _, tc := range []struct {
		name string
		set  func(map[string]any)
	}{
		{"pdb omitted", func(s map[string]any) { delete(s, "podDisruptionBudget"); delete(s, "futureOperatorField") }},
		{"pdb disabled restart", func(s map[string]any) { s["podDisruptionBudget"] = map[string]any{"enabled": false} }},
		{"pdb re-enabled restart", func(s map[string]any) { s["podDisruptionBudget"] = map[string]any{"enabled": true} }},
		{"future operator field restart", func(s map[string]any) {
			s["podDisruptionBudget"] = map[string]any{"enabled": true}
			s["futureOperatorField"] = map[string]any{"enabled": true, "mode": "canary"}
		}},
	} {
		t.Run("committed_"+tc.name, func(t *testing.T) {
			tc.set(spec)
			if err := ProbeBootstrap(ctx, f.store.Kube, f.ref); err != nil {
				t.Fatalf("ProbeBootstrap committed (%s): %v", tc.name, err)
			}
		})
	}

	// 2. Pending cluster (empty status): ProbeBootstrap returns
	// ErrBootstrapPending whether spec.podDisruptionBudget is omitted, true,
	// false, or accompanied by future operator-only spec fields.
	savedStatus := f.obj["status"]
	f.obj["status"] = map[string]any{}
	for _, tc := range []struct {
		name string
		set  func(map[string]any)
	}{
		{"pdb omitted", func(s map[string]any) { delete(s, "podDisruptionBudget"); delete(s, "futureOperatorField") }},
		{"pdb enabled true", func(s map[string]any) { s["podDisruptionBudget"] = map[string]any{"enabled": true} }},
		{"pdb enabled false", func(s map[string]any) { s["podDisruptionBudget"] = map[string]any{"enabled": false} }},
		{"future operator field", func(s map[string]any) {
			s["podDisruptionBudget"] = map[string]any{"enabled": false}
			s["futureOperatorField"] = map[string]any{"policy": "canary"}
		}},
	} {
		t.Run("pending_"+tc.name, func(t *testing.T) {
			tc.set(spec)
			err := ProbeBootstrap(ctx, f.store.Kube, f.ref)
			if !errors.Is(err, ErrBootstrapPending) {
				t.Fatalf("ProbeBootstrap pending (%s): got %v, want ErrBootstrapPending", tc.name, err)
			}
		})
	}
	f.obj["status"] = savedStatus

	// 3. Retired alpha1 spec fields and tampered identity still fail closed.
	spec["membership"] = map[string]any{}
	if err := ProbeBootstrap(ctx, f.store.Kube, f.ref); err == nil {
		t.Fatal("ProbeBootstrap must reject retired alpha1 spec.membership")
	}
	delete(spec, "membership")

	meta := f.obj["metadata"].(map[string]any)
	meta["deletionTimestamp"] = "2027-01-02T00:00:00Z"
	if err := ProbeBootstrap(ctx, f.store.Kube, f.ref); err == nil {
		t.Fatal("ProbeBootstrap must reject deleting cluster")
	}
}
