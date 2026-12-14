package main

import "testing"

func TestModeControllerRequiresExplicitScopeAndCredentials(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "")
	if err := runModeController(t.Context(), nil); err == nil {
		t.Fatal("allowed empty scope")
	}
	t.Setenv("POD_NAMESPACE", "test")
	t.Setenv("RHIZA_TRANSITION_SIGNING_KEY", "")
	for _, args := range [][]string{nil, {""}, {"one", "two"}, {"one"}} {
		if err := runModeController(t.Context(), args); err == nil {
			t.Fatalf("allowed invalid scope or missing credentials: %q", args)
		}
	}
}
