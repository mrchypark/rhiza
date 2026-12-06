//go:build rhiza_local_testhooks

package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestManagedAdmissionLateOriginalAfterNoOpRecoveryKeepsExactTarget(t *testing.T) {
	for _, operation := range []string{"read", "write"} {
		t.Run(operation, func(t *testing.T) {
			n, _, f := newKVWrapperFixture(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := n.ExecuteManagedSQL(ctx, network.ExecuteRequest{RequestID: "late-source-create", SQL: "CREATE TABLE late_source(id INTEGER)"}); err != nil {
				t.Fatal(err)
			}
			base := n.core.Tip()
			first, err := types.EncodeManagedKVCommand(types.KVCommand{RequestID: "late-first", Operation: "put", Key: "first", Value: []byte("first-value")})
			if err != nil {
				t.Fatal(err)
			}
			last, err := types.EncodeManagedKVCommand(types.KVCommand{RequestID: "late-last", Operation: "put", Key: "last", Value: []byte("last-value")})
			if err != nil {
				t.Fatal(err)
			}
			states, snapshots := 0, 0
			injected := false
			var owner *managedGraphControlOperation
			var proposed []byte
			var ownerProposals int
			restoreProposal := localtesthooks.SetProposalEntry(func(value []byte) {
				n.managedGraphControlMu.Lock()
				defer n.managedGraphControlMu.Unlock()
				if op := n.managedGraphControl; op != nil && bytes.Equal(op.value, value) {
					owner, proposed = op, bytes.Clone(value)
					ownerProposals++
				}
			})
			defer restoreProposal()
			restore := localtesthooks.Set(func(event string) {
				switch event {
				case "node:managed-runtime-state:after-certified-tip":
					states++
					if states == 3 { // CheckManagedLocalRead also observes once for public query.
						if operation == "read" {
							recordFreshAdmissionControl(t, ctx, f, base+1, first, true)
						}
					}
					if states == 2 && operation == "write" {
						recordFreshAdmissionControl(t, ctx, f, base+1, first, true)
					}
				case "node:managed-control:before-recorder-snapshot":
					snapshots++
					if snapshots == 2 {
						if err := n.core.RecoverThrough(ctx, base+1); err != nil {
							t.Fatal(err)
						}
					}
				case "node:managed-admission:before-final-runtime-observation":
					if !injected {
						injected = true
						recordFreshAdmissionControl(t, ctx, f, base+2, last, true)
						if n.core.Tip() != base+1 || n.material.Tip() != uint64(base+1) {
							t.Fatal("missing exact C=A=ReadIndex target before late R")
						}
					}
				}
			})
			defer restore()
			if operation == "read" {
				var response network.QueryResponse
				response, err = n.QueryManagedSQL(ctx, network.QueryRequest{SQL: "SELECT COUNT(*) FROM late_source", Consistency: "linearizable"})
				if err == nil && (fmt.Sprint(response.Rows) != "[[0]]" || response.AppliedSlot < uint64(base+3)) {
					t.Fatal("linearizable read lacks exact value and recovered cut")
				}
			} else {
				var response network.ExecuteResponse
				response, err = n.ExecuteManagedSQL(ctx, network.ExecuteRequest{RequestID: "late-source-insert", SQL: "INSERT INTO late_source VALUES (1)"})
				if err == nil && (response.Status != types.MutationCommitted || response.RowsAffected != 1 || response.Slot <= uint64(base+3)) {
					t.Fatal("write lacks a real committed receipt beyond own proof")
				}
			}
			if !injected {
				t.Fatalf("required late-original boundary missing: states=%d snapshots=%d err=%v", states, snapshots, err)
			}
			if err != nil {
				t.Fatalf("late original invalidated exact completed target=%d: %v", base+1, err)
			}
			for slot, value := range map[quepaxa.Slot][]byte{base + 1: first, base + 2: last} {
				decision, exists := n.core.CertifiedValue(slot)
				if !exists || !bytes.Equal(decision.Value, value) || len(decision.Certificate) == 0 || n.core.ValidateCertifiedValue(ctx, decision) != nil {
					t.Fatal("original lacks exact original-slot certificate")
				}
			}
			requireFreshAdmissionOwnCertificate(t, f, base+2, last, owner, proposed)
			if owner.slot != base+3 || ownerProposals != 1 {
				t.Fatalf("late recovery did not use one distinct own barrier: slot=%d proposals=%d", owner.slot, ownerProposals)
			}
			original, found, err := n.RetainedRequest(ctx, "kv", "late-last")
			if err != nil || !found || original.Slot != uint64(base+2) || original.Receipt.Status != types.MutationCommitted {
				t.Fatal("original request lost its original-slot committed receipt", err)
			}
			tip := n.core.Tip()
			duplicate, err := n.ExecuteManagedKV(ctx, "put", network.KVMutationRequest{RequestID: "late-last", Key: "last", Value: []byte("last-value")})
			if err != nil || !reflect.DeepEqual(duplicate.MutationReceipt, original.Receipt) || n.core.Tip() != tip {
				t.Fatal("duplicate original changed its receipt or submitted another decision", err)
			}
			decisions, _, err := n.core.DecisionsFrom(base+1, 16)
			if err != nil {
				t.Fatal(err)
			}
			for _, value := range [][]byte{first, last} {
				count := 0
				for _, d := range decisions {
					if bytes.Equal(d.Value, value) {
						count++
					}
				}
				if count != 1 {
					t.Fatalf("original appears %d times", count)
				}
			}
		})
	}
}

func TestManagedAdmissionJoinsOlderOwnerBeforeRecoveringCapturedRecorder(t *testing.T) {
	f := newManagedGraphAdmissionRaceFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	durable := make(chan struct{})
	released := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(released) }) }
	t.Cleanup(release)
	f.node.server.SetDurabilityBarrier(func(ctx context.Context, slot quepaxa.Slot) error {
		if slot != 9 {
			return nil
		}
		close(durable)
		select {
		case <-released:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	owner := make(chan error, 1)
	go func() { owner <- f.node.advanceManagedGraphCheckpointCut(ctx) }()
	f.awaitPendingControl(t)
	f.transport.releaseHeld()
	select {
	case <-durable:
	case <-ctx.Done():
		t.Fatal("slot-9 owner did not reach post-certificate durability", ctx.Err())
	}
	original := freshAdmissionControlValue(177)
	recordFreshAdmissionControl(t, ctx, f, 10, original, true)
	progress := f.node.core.RuntimeProgressSnapshot()
	if progress.CertifiedTip != 9 || progress.RecorderTip != 10 {
		t.Fatalf("missing actual newer recorder gap: %+v", progress)
	}
	joined := make(chan struct{})
	var joinedOnce sync.Once
	restore := localtesthooks.Set(func(event string) {
		if event == "node:managed-control:waiter-entered" {
			joinedOnce.Do(func() { close(joined) })
		}
	})
	t.Cleanup(restore)
	result := make(chan error, 1)
	go func() { result <- f.node.admitInternalApplication(ctx) }()
	select {
	case <-joined:
	case err := <-result:
		t.Fatalf("admission returned before joining older owner: %v", err)
	case <-ctx.Done():
		t.Fatal("admission did not join older owner", ctx.Err())
	}
	release()
	select {
	case err := <-owner:
		if err != nil {
			t.Fatal("older owner failed", err)
		}
	case <-ctx.Done():
		t.Fatal("older owner did not finish", ctx.Err())
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("older completed owner invalidated newer captured recorder recovery: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("captured recorder recovery did not finish", ctx.Err())
	}
	decision, ok := f.node.core.CertifiedValue(10)
	if !ok || !bytes.Equal(decision.Value, original) || len(decision.Certificate) == 0 {
		t.Fatal("new recorder original was overwritten or not certified at slot 10")
	}
	if err := f.node.core.ValidateCertifiedValue(ctx, decision); err != nil {
		t.Fatal("original-slot proof invalid", err)
	}
	if f.node.material.Tip() < 11 {
		t.Fatal("admission lacked a fresh applied own-nonce barrier past captured original")
	}
	decisions, _, err := f.node.core.DecisionsFrom(10, 10)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, d := range decisions {
		if bytes.Equal(d.Value, original) {
			count++
			if d.Slot != 10 {
				t.Fatal("captured original was resubmitted at a different slot")
			}
		}
	}
	if count != 1 {
		t.Fatalf("original occurs at %d slots", count)
	}
}

func TestManagedAdmissionNewOwnerRecoversVacantSlotBeforeCapturedTarget(t *testing.T) {
	for _, target := range []quepaxa.Slot{11, 13} {
		t.Run(fmt.Sprintf("target%d", target), func(t *testing.T) {
			f := newManagedGraphAdmissionRaceFixture(t)
			f.transport.releaseHeld()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if slot, _, err := f.node.core.Propose(ctx, freshAdmissionControlValue(31)); err != nil || slot != 9 {
				t.Fatalf("setup slot=%d err=%v", slot, err)
			}
			if err := f.node.replayLocalDecisions(ctx); err != nil {
				t.Fatal(err)
			}
			prefix, _, err := f.node.core.DecisionsFrom(1, 9)
			if err != nil {
				t.Fatal(err)
			}
			original := freshAdmissionControlValue(193)
			recordFreshAdmissionControl(t, ctx, f, target, original, true)
			progress := f.node.core.RuntimeProgressSnapshot()
			if progress.CertifiedTip != 9 || progress.RecorderTip != target || f.node.material.Tip() != 9 {
				t.Fatalf("missing captured recorder gap: %+v", progress)
			}
			if _, exists := f.node.core.CertifiedValue(10); exists || f.node.managedGraphControl != nil {
				t.Fatal("fixture needs vacant slot 10 and no existing owner")
			}
			var owner *managedGraphControlOperation
			var proposed []byte
			var proposals int
			restore := localtesthooks.SetProposalEntry(func(value []byte) {
				f.node.managedGraphControlMu.Lock()
				defer f.node.managedGraphControlMu.Unlock()
				owner = f.node.managedGraphControl
				proposed = bytes.Clone(value)
				proposals++
			})
			defer restore()
			proof, err := f.node.waitManagedAppendOnlyControlProof(ctx, f.node.internalApplication.Load())
			if err != nil {
				t.Fatalf("new owner failed captured target=%d: proof=%d err=%v", target, proof, err)
			}
			requireFreshAdmissionOwnCertificate(t, f, target, original, owner, proposed)
			if proof != owner.slot || proposals != 1 {
				t.Fatalf("proof=%d owner=%d own proposal count=%d; want one proposal", proof, owner.slot, proposals)
			}
			decision, _ := f.node.core.CertifiedValue(target)
			if err := f.node.core.ValidateCertifiedValue(ctx, decision); err != nil {
				t.Fatal("original-slot certificate invalid", err)
			}
			after, _, err := f.node.core.DecisionsFrom(1, int(proof))
			if err != nil || len(after) < 9 || !reflect.DeepEqual(prefix, after[:9]) {
				t.Fatal("recovery changed the prior certified prefix", err)
			}
			originalCount := 0
			for _, d := range after {
				if bytes.Equal(d.Value, original) {
					originalCount++
					if d.Slot != target {
						t.Fatal("original resubmitted outside its captured slot")
					}
				}
			}
			if originalCount != 1 {
				t.Fatalf("original occurrence count=%d", originalCount)
			}
		})
	}
}

func TestManagedAdmissionSQLRefusalDiagnosticIsFixedAndRedacted(t *testing.T) {
	f := newManagedGraphAdmissionRaceFixture(t)
	// Only the logger input uses SQL policy; do not relabel the fixture's Core binding.
	n := &Node{material: f.node.material, managedStartup: &ManagedStartupConfig{
		Identity: ManagedStartupIdentity{ApplicationProtocol: sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol},
	}}
	var output managedGraphAdmissionLogBuffer
	old := log.Writer()
	log.SetOutput(&output)
	defer log.SetOutput(old)
	progress := quepaxa.RuntimeProgress{RecorderTip: 13, CertifiedTip: 9}
	for _, reason := range []string{"observed_control_barrier_failed_or_short", "observed_control_certificate_mismatch", "private-token request-body raw-error"} {
		err := n.refuseManagedGraphAdmissionAtReason(reason, 11, progress)
		if err == nil || !strings.Contains(err.Error(), "target=11 recorded=13 certified=9 applied=8") {
			t.Fatal("diagnostic changed refusal semantics", err)
		}
	}
	for _, reason := range []string{"observed_control_barrier_failed_or_short", "observed_control_certificate_mismatch", "unclassified"} {
		want := "MANAGED_SQL_ADMISSION_REFUSED reason=" + reason + " target=11 recorded=13 certified=9 applied=8"
		if !strings.Contains(output.String(), want) {
			t.Fatalf("missing fixed SQL diagnostic: %s", output.String())
		}
	}
	if strings.Contains(output.String(), "private-token") || strings.Contains(output.String(), "request-body") || strings.Contains(output.String(), "raw-error") || strings.Contains(output.String(), "MANAGED_GRAPH_ADMISSION_REFUSED") {
		t.Fatal("SQL diagnostic leaked private reason or used Graph tag")
	}
}

func TestManagedAdmissionNewOwnerWideGapWithoutQuorumRemainsClosed(t *testing.T) {
	f := newManagedGraphAdmissionRaceFixture(t)
	f.transport.releaseHeld()
	setup, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	if slot, _, err := f.node.core.Propose(setup, freshAdmissionControlValue(31)); err != nil || slot != 9 {
		t.Fatalf("setup slot=%d err=%v", slot, err)
	}
	if err := f.node.replayLocalDecisions(setup); err != nil {
		t.Fatal(err)
	}
	original := freshAdmissionControlValue(193)
	recordFreshAdmissionControl(t, setup, f, 11, original, true)
	f.transport.unavailable.Store(quepaxa.NodeID("n2"), true)
	f.transport.unavailable.Store(quepaxa.NodeID("n3"), true)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	proof, err := f.node.waitManagedAppendOnlyControlProof(ctx, f.node.internalApplication.Load())
	if err == nil || proof != 0 || f.node.core.Tip() != 9 || f.node.material.Tip() != 9 {
		t.Fatalf("missing quorum acquired authority: proof=%d err=%v C=%d A=%d", proof, err, f.node.core.Tip(), f.node.material.Tip())
	}
	if _, certified := f.node.core.CertifiedValue(11); certified {
		t.Fatal("missing quorum manufactured the original-slot certificate")
	}
	stored, exists := f.node.core.Value(sha256.Sum256(original))
	if !exists || !bytes.Equal(stored, original) {
		t.Fatal("quorum refusal lost the captured original bytes")
	}
}

func TestManagedAdmissionOriginalRecoveryRequiresActualCertificate(t *testing.T) {
	for _, minority := range []bool{false, true} {
		t.Run(fmt.Sprintf("minority%t", minority), func(t *testing.T) {
			f := newManagedGraphAdmissionRaceFixture(t)
			f.transport.releaseHeldUncertified()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			value, err := types.EncodeManagedGraphExecution(types.GraphCommand{RequestID: "original-certificate-evidence", Cypher: "CREATE (:OriginalCertificateEvidence {id:'same-slot'})"})
			if err != nil {
				t.Fatal(err)
			}
			recordFreshAdmissionControl(t, ctx, f, 9, value, false)
			if minority {
				f.transport.unavailable.Store(quepaxa.NodeID("n2"), true)
				f.transport.unavailable.Store(quepaxa.NodeID("n3"), true)
			}
			err = f.node.core.RecoverThrough(ctx, 9)
			decision, certified := f.node.core.CertifiedValue(9)
			if minority {
				if err == nil || certified || f.node.core.Tip() != 8 || f.node.material.Tip() != 8 {
					t.Fatalf("minority recovery created authority: err=%v certified=%t", err, certified)
				}
				t.Logf("minority recovery refused; certificate_present=false C=%d A=%d", f.node.core.Tip(), f.node.material.Tip())
				return
			}
			if err != nil || !certified || decision.Slot != 9 || !bytes.Equal(decision.Value, value) || decision.Hash != sha256.Sum256(value) {
				t.Fatalf("normal original-slot consensus missing: err=%v certified=%t", err, certified)
			}
			if err := f.node.core.ValidateCertifiedValue(ctx, decision); err != nil {
				t.Fatal("original certificate invalid", err)
			}
			var proof quepaxa.Decision
			if err := json.Unmarshal(decision.Certificate, &proof); err != nil {
				t.Fatal(err)
			}
			recorders := map[quepaxa.NodeID]bool{}
			for _, summary := range proof.Summaries {
				peer := f.transport.graphReviewTransport[summary.RecorderID]
				if peer == nil || peer.RecorderTip() < 9 {
					t.Fatal("certificate names recorder without actual slot-9 state")
				}
				stored, found := peer.Value(decision.Hash)
				if !found || !bytes.Equal(stored, value) {
					t.Fatal("certificate recorder lacks actual original bytes")
				}
				recorders[summary.RecorderID] = true
			}
			if proof.Slot != 9 || proof.Proposal.Hash != decision.Hash || len(recorders) < 2 {
				t.Fatal("certificate lacks exact slot/hash and actual recorder quorum")
			}
			t.Logf("normal recovery slot=%d hash=%x certificate_valid=true actual_recorders=%v", decision.Slot, decision.Hash, recorders)
		})
	}
}

func TestManagedAdmissionOlderOwnerInvalidProofRemainsTerminal(t *testing.T) {
	for _, failure := range []string{"short_target", "certificate_mismatch", "binding", "lifetime"} {
		t.Run(failure, func(t *testing.T) {
			f := newManagedGraphAdmissionRaceFixture(t)
			f.transport.releaseHeld()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			value := freshAdmissionControlValue(65)
			slot, _, err := f.node.core.Propose(ctx, value)
			if err != nil {
				t.Fatal(err)
			}
			if err := f.node.replayLocalDecisions(ctx); err != nil {
				t.Fatal(err)
			}
			before, tip, err := f.node.core.DecisionsFrom(1, 32)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan struct{})
			close(done)
			binding := f.node.internalApplication.Load()
			op := &managedGraphControlOperation{value: value, hash: sha256.Sum256(value), binding: binding, slot: slot, done: done}
			target := slot
			switch failure {
			case "short_target":
				target++
			case "certificate_mismatch":
				op.value = freshAdmissionControlValue(90)
				op.hash = sha256.Sum256(op.value)
			case "binding":
				f.node.internalApplication.Store(nil)
				defer f.node.internalApplication.Store(binding)
			case "lifetime":
				binding.cancel()
			}
			var proposals atomic.Int32
			restore := localtesthooks.SetProposalEntry(func([]byte) { proposals.Add(1) })
			defer restore()
			var output managedGraphAdmissionLogBuffer
			old := log.Writer()
			log.SetOutput(&output)
			defer log.SetOutput(old)
			proof, err := f.node.waitManagedAppendOnlyBarrierProof(ctx, target, op, done)
			if err == nil || proof != 0 || proposals.Load() != 0 {
				t.Fatalf("invalid owner generated proof/retry: proof=%d err=%v proposals=%d", proof, err, proposals.Load())
			}
			if (failure == "short_target" || failure == "certificate_mismatch") && (!strings.Contains(output.String(), "MANAGED_CONTROL_WAIT_DETAIL leaf=waiter_slot reason="+failure) || !strings.Contains(output.String(), "MANAGED_CONTROL_WAIT_FAILURE leaf=waiter_slot")) {
				t.Fatalf("ambiguous waiter diagnostic: %s", output.String())
			}
			after, afterTip, err := f.node.core.DecisionsFrom(1, 32)
			if err != nil || afterTip != tip || !reflect.DeepEqual(before, after) || f.node.material.Tip() != uint64(tip) {
				t.Fatal("invalid proof changed certified/applied history", err)
			}
		})
	}
}

func TestManagedAdmissionFixedReplayCapturesProofBeforeLaterRecorder(t *testing.T) {
	f := newManagedGraphAdmissionRaceFixture(t)
	f.transport.releaseHeld()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var samples int
	var lateSlot quepaxa.Slot
	late := freshAdmissionControlValue(121)
	restore := localtesthooks.Set(func(event string) {
		if event != "node:managed-runtime-state:after-certified-tip" {
			return
		}
		samples++
		if samples == 2 {
			// ReadIndex/replay completed at 8. A real peer certifies 9
			// before the post-runtime observation, without applying locally.
			slot, _, err := f.transport.graphReviewTransport["n2"].Propose(ctx, freshAdmissionControlValue(97))
			if err != nil || slot != 9 {
				t.Fatalf("late certificate slot=%d err=%v", slot, err)
			}
		}
		if samples == 4 {
			if f.node.material.Tip() != uint64(f.node.core.Tip()) {
				t.Fatal("late ISR preceded captured replay completion")
			}
			lateSlot = f.node.core.Tip() + 1
			recordFreshAdmissionControl(t, ctx, f, lateSlot, late, false)
		}
	})
	t.Cleanup(restore)
	err := f.node.admitInternalApplication(ctx)
	if lateSlot == 0 {
		t.Fatalf("required final recorder boundary not observed: samples=%d err=%v", samples, err)
	}
	progress := f.node.core.RuntimeProgressSnapshot()
	if progress.RecorderTip != lateSlot || progress.CertifiedTip != lateSlot-1 || f.node.material.Tip() != uint64(lateSlot-1) || progress.RecorderHash != sha256.Sum256(late) {
		t.Fatalf("late original or captured prefix changed: %+v", progress)
	}
	if _, ok := f.node.core.CertifiedValue(lateSlot); ok {
		t.Fatal("unresolved late ISR became a certificate")
	}
	if err != nil {
		t.Fatalf("new recorder invalidated completed fixed replay boundary: %v", err)
	}
	if lateSlot <= 10 {
		t.Fatal("successful admission lacks a new own-nonce certificate covering fixed replay")
	}
}
