package node

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestManagedCheckpointRecorderWait(t *testing.T) {
	proposalFailure := errors.New("record storage failure")
	for _, tc := range []struct {
		name          string
		gateDelay     time.Duration
		deadline      time.Duration
		proposalDelay time.Duration
		proposalError error
		wantError     error
		wantMessage   string
	}{
		{name: "gate-before-old-timer", gateDelay: time.Second, deadline: 20 * time.Second},
		{name: "gate-after-old-timer", gateDelay: 3 * time.Second, deadline: 20 * time.Second},
		{name: "caller-deadline-first", gateDelay: 3 * time.Second, deadline: time.Second, wantError: context.DeadlineExceeded},
		{name: "gate-before-caller-deadline", gateDelay: time.Second, deadline: 1500 * time.Millisecond},
		{name: "proposal-failure", gateDelay: 3 * time.Second, deadline: 20 * time.Second, proposalDelay: time.Second, proposalError: proposalFailure, wantError: proposalFailure},
		{name: "proposal-completed-before-gate", gateDelay: 3 * time.Second, deadline: 20 * time.Second, proposalDelay: time.Second, wantMessage: "completed before held recorder: slot=9"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), tc.deadline)
				defer cancel()
				entered := make(chan struct{})
				gateDone := make(chan struct{})
				defer func() { <-gateDone }()
				go func() {
					defer close(gateDone)
					time.Sleep(tc.gateDelay)
					close(entered)
				}()
				proposal := make(chan managedCheckpointProposalResult, 1)
				if tc.proposalDelay != 0 {
					proposalDone := make(chan struct{})
					defer func() { <-proposalDone }()
					go func() {
						defer close(proposalDone)
						time.Sleep(tc.proposalDelay)
						proposal <- managedCheckpointProposalResult{slot: 9, err: tc.proposalError}
					}()
				}
				err := waitManagedCheckpointRecorder(ctx, entered, proposal)
				if tc.wantMessage != "" {
					if err == nil || !strings.Contains(err.Error(), tc.wantMessage) {
						t.Fatalf("got=%v want message %q", err, tc.wantMessage)
					}
				} else if !errors.Is(err, tc.wantError) {
					t.Fatalf("got=%v want=%v", err, tc.wantError)
				}
			})
		})
	}
}
