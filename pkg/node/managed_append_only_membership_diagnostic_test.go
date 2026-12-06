package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestManagedAppendOnlyMembershipDiagnostic(t *testing.T) {
	newRecord := func() quepaxa.MembershipRecord {
		return quepaxa.MembershipRecord{
			Genesis:     quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{{ID: "PRIVATE-node", URL: "https://PRIVATE-endpoint?token=PRIVATE-token", WALIdentity: "PRIVATE-wal", PublicKey: quepaxa.PublicKey{1}}}},
			Transitions: []quepaxa.ConfigTransition{{Freeze: quepaxa.DecidedValue{Slot: 3, Hash: [32]byte{1}, Value: []byte("PRIVATE-value"), Certificate: json.RawMessage(`{"private":"PRIVATE-certificate"}`)}, Terminal: quepaxa.DecidedValue{Slot: 19, Hash: [32]byte{2}}}},
			Anchor:      &quepaxa.MembershipAnchor{Through: 2, Digest: [32]byte{3}, Cluster: quepaxa.Cluster{ConfigID: 2, Members: []quepaxa.Member{{ID: "PRIVATE-anchor", WALIdentity: "PRIVATE-anchor-wal"}}}},
			Abort:       &quepaxa.ConfigTransition{Terminal: quepaxa.DecidedValue{Slot: 25}},
		}
	}
	for _, test := range []struct {
		name   string
		change func(*quepaxa.MembershipRecord)
		want   string
	}{
		{"bootstrap", func(r *quepaxa.MembershipRecord) { r.Genesis.ConfigID++ }, "bootstrap_diff=true bootstrap_identity_diff=false"},
		{"id", func(r *quepaxa.MembershipRecord) { r.Genesis.Members[0].ID += "-other" }, "bootstrap_identity_diff=true"},
		{"key", func(r *quepaxa.MembershipRecord) { r.Genesis.Members[0].PublicKey[0]++ }, "bootstrap_identity_diff=true"},
		{"wal", func(r *quepaxa.MembershipRecord) { r.Genesis.Members[0].WALIdentity += "-other" }, "bootstrap_identity_diff=true"},
		{"endpoint", func(r *quepaxa.MembershipRecord) { r.Genesis.Members[0].URL += "-other" }, "bootstrap_diff=true bootstrap_identity_diff=false"},
		{"transition count", func(r *quepaxa.MembershipRecord) { r.Transitions = nil }, "transitions_diff=true first_transition=-1"},
		{"freeze slot", func(r *quepaxa.MembershipRecord) { r.Transitions[0].Freeze.Slot++ }, "first_transition=0 transition_field=freeze_slot"},
		{"freeze hash", func(r *quepaxa.MembershipRecord) { r.Transitions[0].Freeze.Hash[0]++ }, "transition_field=freeze_hash"},
		{"freeze value", func(r *quepaxa.MembershipRecord) { r.Transitions[0].Freeze.Value = []byte("PRIVATE-new-value") }, "transition_field=freeze_value"},
		{"freeze certificate", func(r *quepaxa.MembershipRecord) {
			r.Transitions[0].Freeze.Certificate = json.RawMessage(`{"private":"PRIVATE-other"}`)
		}, "transition_field=freeze_certificate"},
		{"terminal slot", func(r *quepaxa.MembershipRecord) { r.Transitions[0].Terminal.Slot++ }, "transition_field=terminal_slot"},
		{"terminal hash", func(r *quepaxa.MembershipRecord) { r.Transitions[0].Terminal.Hash[0]++ }, "transition_field=terminal_hash"},
		{"terminal value", func(r *quepaxa.MembershipRecord) { r.Transitions[0].Terminal.Value = []byte("PRIVATE-new-value") }, "transition_field=terminal_value"},
		{"terminal certificate", func(r *quepaxa.MembershipRecord) { r.Transitions[0].Terminal.Certificate = json.RawMessage(`{}`) }, "transition_field=terminal_certificate"},
		{"anchor", func(r *quepaxa.MembershipRecord) { r.Anchor.Through++ }, "anchor_diff=true"},
		{"anchor identity", func(r *quepaxa.MembershipRecord) { r.Anchor.Cluster.Members[0].WALIdentity += "-other" }, "anchor_identity_diff=true"},
		{"anchor representation", func(r *quepaxa.MembershipRecord) { r.Anchor.RetiredIDs = []quepaxa.NodeID{} }, "anchor_retired_nil=false"},
		{"abort", func(r *quepaxa.MembershipRecord) { r.Abort.Terminal.Slot++ }, "abort_diff=true"},
		{"invalid certificate JSON", func(r *quepaxa.MembershipRecord) {
			r.Transitions[0].Freeze.Certificate = json.RawMessage(`PRIVATE-invalid`)
		}, "hash_valid=false"},
		{"large private value", func(r *quepaxa.MembershipRecord) {
			r.Transitions[0].Freeze.Value = bytes.Repeat([]byte("PRIVATE"), 1<<16)
		}, "transition_field=freeze_value"},
	} {
		t.Run(test.name, func(t *testing.T) {
			expected, actual := newRecord(), newRecord()
			test.change(&actual)
			line := managedAppendOnlyMembershipFailureDiagnostic(quepaxa.CheckpointSeal{Index: 31, ConfigID: 4, Membership: &expected}, 40, 2, 4, actual, nil)
			for _, want := range []string{"reason=record_mismatch candidate_index=31 candidate_decision_slot=40 expected_config=4 actual_config=4 archive_base=2", test.want} {
				if !strings.Contains(line, want) {
					t.Fatalf("missing %q in %s", want, line)
				}
			}
			if strings.Contains(line, "PRIVATE") || len(line) > 1800 {
				t.Fatalf("diagnostic leaked contents or exceeded fixed bound: %s", line)
			}
		})
	}
	expected, actual := newRecord(), newRecord()
	seal := quepaxa.CheckpointSeal{Index: 31, ConfigID: 4, Membership: &expected}
	if line := managedAppendOnlyMembershipFailureDiagnostic(seal, 40, 2, 4, actual, nil); line != "" {
		t.Fatal("equal records emitted a failure:", line)
	}
	for _, historyErr := range []error{nil, errors.New("PRIVATE-error")} {
		seal.Membership = nil
		line := managedAppendOnlyMembershipFailureDiagnostic(seal, 40, 2, 4, actual, historyErr)
		want := "reason=membership_missing"
		if historyErr != nil {
			want = "reason=history_error"
		}
		if !strings.Contains(line, want) || !strings.Contains(line, "expected={present=false}") || strings.Contains(line, "PRIVATE") {
			t.Fatal(line)
		}
	}
	expected, actual = quepaxa.MembershipRecord{}, quepaxa.MembershipRecord{Transitions: []quepaxa.ConfigTransition{}}
	seal.Membership = &expected
	line := managedAppendOnlyMembershipFailureDiagnostic(seal, 40, 2, 4, actual, nil)
	if !strings.Contains(line, "transitions_nil=true") || !strings.Contains(line, "transitions_nil=false") || !strings.Contains(line, "transitions_diff=true") {
		t.Fatal(line)
	}
}

func TestManagedAppendOnlyCheckpointMembershipTerminalBoundaries(t *testing.T) {
	for _, add := range []bool{false, true} {
		t.Run(map[bool]string{false: "remove", true: "add"}[add], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			peers := managedAppendOnlyMembershipCores(t)
			core := peers["n1"]
			initial := core.CurrentCluster()
			target := quepaxa.Cluster{ConfigID: 2, Members: initial.Members[:2]}
			if add {
				wal, err := qlog.Open(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = wal.Close() })
				learner, err := quepaxa.NewLearner(quepaxa.Config{NodeID: "n4", Cluster: initial, WAL: wal, Transport: peers, EnableReconfiguration: true})
				if err != nil {
					t.Fatal(err)
				}
				peers["n4"] = learner
				target.Members = append(append([]quepaxa.Member(nil), initial.Members...), quepaxa.Member{ID: "n4", WALIdentity: learner.WALIdentity()})
			}
			if _, err := core.BeginReconfiguration(ctx, target); err != nil {
				t.Fatal(err)
			}
			if err := core.FinishReconfiguration(ctx); err != nil {
				t.Fatal(err)
			}
			terminal := core.Tip()
			for _, cut := range []quepaxa.Slot{terminal - 1, terminal} {
				if _, err := core.CheckpointMembership(cut); err == nil {
					t.Fatalf("membership accepted terminal boundary: cut=%d terminal=%d", cut, terminal)
				}
			}
			if core.ConfigIDForSlot(terminal) != 1 || core.ConfigIDForSlot(terminal+1) != 2 {
				t.Fatal("certified epoch boundary differs")
			}
			if _, _, err := core.Propose(ctx, types.EncodeReadBarrier([types.ReadBarrierNonceSize]byte{1})); err != nil {
				t.Fatal(err)
			}
			if _, err := core.CheckpointMembership(terminal + 1); err != nil {
				t.Fatal("stable successor cut rejected:", err)
			}
		})
	}
}

func TestManagedAppendOnlyArchiveMembershipDiagnosticPreservesRefusal(t *testing.T) {
	var output bytes.Buffer
	prior := log.Writer()
	log.SetOutput(&output)
	defer log.SetOutput(prior)
	ctx := context.Background()
	n, core, archive, _ := newManagedAppendOnlySelectorFixture(t)
	n.config.DataDir = t.TempDir()
	n.config.Members = core.CurrentCluster().Members
	n.config.EnableReconfiguration = true
	if err := archive.SyncThrough(ctx, core, core.Tip()); err != nil {
		t.Fatal(err)
	}
	sealed, ok, err := core.LatestManagedCheckpointSeal()
	if err != nil || !ok {
		t.Fatalf("seal missing: %v", err)
	}
	// The archive was certified in fixed-membership mode, while this verifier
	// requires a proof. It must retain its original membership-missing refusal.
	err = n.verifyManagedAppendOnlyArchiveHistory(ctx, sealed.CheckpointSeal, sealed.DecisionSlot)
	if err == nil || err.Error() != "managed append-only certified archive membership differs" {
		t.Fatalf("refusal changed: %v", err)
	}
	if !strings.Contains(output.String(), "reason=membership_missing") || !strings.Contains(output.String(), "candidate_decision_slot=2") {
		t.Fatal(output.String())
	}
}
