package quepaxa

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/qlog"
)

func checkpointMembershipSource(t *testing.T) (*Core, string, Cluster, CheckpointSeal, DecidedValue) {
	t.Helper()
	initial := Cluster{ConfigID: 1, Members: []Member{{ID: "a"}, {ID: "b"}, {ID: "c"}}}
	dir := t.TempDir()
	transport := &clusterTransport{cores: map[NodeID]*Core{}, down: map[NodeID]bool{}, dropDecision: map[NodeID]bool{}}
	cores := make(map[NodeID]*Core, len(initial.Members))
	for _, member := range initial.Members {
		wal, err := qlog.Open(filepath.Join(dir, string(member.ID)))
		if err != nil {
			t.Fatal(err)
		}
		core := newCore(member.ID, &initial, wal, transport)
		core.reconfigEnabled = true
		core.reconfigAdmission = func(context.Context, Cluster, Slot, [32]byte) error { return nil }
		cores[member.ID] = core
		transport.cores[member.ID] = core
	}
	core := cores["a"]
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	if _, err := core.BeginReconfiguration(ctx, Cluster{ConfigID: 2, Members: []Member{{ID: "a"}, {ID: "b"}}}); err != nil {
		t.Fatal(err)
	}
	if err := core.FinishReconfiguration(ctx); err != nil {
		t.Fatal(err)
	}
	transport.fail("c")
	if _, err := core.BeginReconfiguration(ctx, Cluster{ConfigID: 3, Members: []Member{{ID: "a"}}}); err != nil {
		t.Fatal(err)
	}
	if err := core.FinishReconfiguration(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := core.Propose(ctx, []byte("after-two-transitions")); err != nil {
		t.Fatal(err)
	}
	index := core.Tip()
	membership, err := core.CheckpointMembership(index)
	if err != nil {
		t.Fatal(err)
	}
	prefix, _ := core.PrefixHash(index)
	next, following, err := core.CheckpointLeaderOrders(index)
	if err != nil {
		t.Fatal(err)
	}
	seal := CheckpointSeal{ConfigID: core.ConfigID(), Index: index, RootHash: sha256.Sum256([]byte("membership-root")), StateHash: sha256.Sum256([]byte("membership-state")), PrefixHash: prefix, NextLeaderOrder: next, FollowingLeaderOrder: following, Membership: &membership}
	core.SetCheckpointValidator(func(context.Context, CheckpointSeal) error { return nil })
	if err := core.PrepareCheckpoint(ctx, seal); err != nil {
		t.Fatal(err)
	}
	encoded, err := EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := core.Propose(ctx, encoded); err != nil {
		t.Fatal(err)
	}
	decision, ok := core.CertifiedValue(core.Tip())
	if !ok {
		t.Fatal("missing checkpoint decision")
	}
	return core, filepath.Join(dir, "a"), initial, seal, decision
}

type alternateTerminalReplyGate struct {
	*clusterTransport
	held     NodeID
	done     chan struct{}
	doneOnce sync.Once
}

func (gate *alternateTerminalReplyGate) SendRecord(ctx context.Context, to NodeID, request RecordRequest) (Summary, error) {
	if to == gate.held {
		defer gate.doneOnce.Do(func() { close(gate.done) })
		<-ctx.Done()
		return Summary{}, ctx.Err()
	}
	return gate.clusterTransport.SendRecord(ctx, to, request)
}

func TestManagedCheckpointRootWithAlternateValidTerminalProof(t *testing.T) {
	for _, mode := range []string{"order", "normal-quorum"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			source, _, initial, seal, rootDecision := checkpointMembershipSource(t)
			for _, peer := range source.transport.(*clusterTransport).cores {
				t.Cleanup(func() { _ = peer.wal.Close() })
			}
			last := len(seal.Membership.Transitions) - 1
			if mode == "normal-quorum" {
				last = 0
			}
			terminal := seal.Membership.Transitions[last].Terminal
			configID, proof, err := decodeCertificate(terminal.Certificate)
			if err != nil {
				t.Fatal(err)
			}
			canonical, err := encodeCertificate(configID, proof)
			if err != nil || !bytes.Equal(canonical, terminal.Certificate) {
				t.Fatal("recorded proof is not the existing typed encoding:", err)
			}
			if len(proof.Summaries) < 2 {
				t.Fatal("real Terminal quorum has fewer than two recorders")
			}
			for i, j := 0, len(proof.Summaries)-1; i < j; i, j = i+1, j-1 {
				proof.Summaries[i], proof.Summaries[j] = proof.Summaries[j], proof.Summaries[i]
			}
			alternate := cloneDecidedValue(terminal)
			alternate.Certificate, err = encodeCertificate(configID, proof)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "normal-quorum" {
				transport := source.transport.(*clusterTransport)
				transport.mu.Lock()
				transport.down["c"] = false
				transport.mu.Unlock()
				prefix, _, err := source.DecisionsFrom(1, 128)
				if err != nil {
					t.Fatal(err)
				}
				var held []NodeID
				for _, member := range initial.Members {
					if member.ID != proof.Proposal.ProposerID {
						held = append(held, member.ID)
					}
				}
				if len(held) != 2 {
					t.Fatal("expected two remote recorders")
				}
				var generated []DecidedValue
				var recorderSets [][]NodeID
				for _, delayed := range held {
					wal, err := qlog.Open(t.TempDir())
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = wal.Close() })
					gate := &alternateTerminalReplyGate{clusterTransport: transport, held: delayed, done: make(chan struct{})}
					proposer, err := New(Config{NodeID: proof.Proposal.ProposerID, Cluster: initial, WAL: wal, Transport: gate, EnableReconfiguration: true})
					if err != nil {
						t.Fatal(err)
					}
					if err := proposer.AcceptCertifiedValues(prefix[:int(terminal.Slot)-1]); err != nil {
						t.Fatal(err)
					}
					decided, err := proposer.runSlot(ctx, terminal.Slot, terminal.Value, true)
					if err != nil {
						t.Fatal("normal runSlot:", err)
					}
					select {
					case <-gate.done:
					case <-ctx.Done():
						t.Fatal("late reply did not stop:", ctx.Err())
					}
					certificate, err := encodeCertificate(configID, decided)
					if err != nil {
						t.Fatal(err)
					}
					if decided.Slot != terminal.Slot || decided.Proposal.Hash != terminal.Hash || !bytes.Equal(decided.Proposal.Value, terminal.Value) {
						t.Fatal("normal generator changed the decision")
					}
					if err := proposer.AcceptDecision(decided); err != nil {
						t.Fatal(err)
					}
					stored, ok := proposer.CertifiedValue(terminal.Slot)
					if !ok || !bytes.Equal(stored.Certificate, certificate) {
						t.Fatal("generator did not preserve its own certificate")
					}
					generated = append(generated, stored)
					var recorders []NodeID
					for _, summary := range decided.Summaries {
						recorders = append(recorders, summary.RecorderID)
					}
					recorderSets = append(recorderSets, recorders)
					t.Logf("normal_generator=true delayed=%s terminal=%d recorders=%v step=%d", delayed, stored.Slot, recorders, decided.Step)
				}
				if reflect.DeepEqual(recorderSets[0], recorderSets[1]) {
					t.Fatal("normal response gates did not change the quorum set")
				}
				terminal, alternate = generated[0], generated[1]
				// Certify a QCKP that binds the first normally generated history. The
				// second receiver below keeps the other valid proof of the same slot.
				wal, err := qlog.Open(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = wal.Close() })
				publisher, err := New(Config{NodeID: "a", Cluster: initial, WAL: wal, Transport: transport, EnableReconfiguration: true})
				if err != nil {
					t.Fatal(err)
				}
				publisher.SetCheckpointValidator(source.checkpointValidator)
				for i := range prefix {
					if prefix[i].Slot == terminal.Slot {
						prefix[i] = terminal
					}
				}
				if err := publisher.AcceptCertifiedValues(prefix[:int(seal.Index)]); err != nil {
					t.Fatal(err)
				}
				history, err := publisher.CheckpointMembership(seal.Index)
				if err != nil {
					t.Fatal(err)
				}
				seal.Membership = &history
				if err := publisher.PrepareCheckpoint(ctx, seal); err != nil {
					t.Fatal(err)
				}
				value, err := EncodeCheckpointSeal(seal)
				if err != nil {
					t.Fatal(err)
				}
				slot, _, err := publisher.Propose(ctx, value)
				if err != nil {
					t.Fatal(err)
				}
				rootDecision, _ = publisher.CertifiedValue(slot)
				source = publisher
			}
			if bytes.Equal(terminal.Certificate, alternate.Certificate) || terminal.Slot != alternate.Slot || terminal.Hash != alternate.Hash || !bytes.Equal(terminal.Value, alternate.Value) {
				t.Fatal("typed permutation changed the decision or preserved proof bytes")
			}
			for _, decision := range []DecidedValue{terminal, alternate} {
				if err := source.ValidateCertifiedValue(ctx, decision); err != nil {
					t.Fatal("independent Terminal validation:", err)
				}
			}
			alternateHistory := cloneMembershipRecord(*seal.Membership)
			alternateHistory.Transitions[last].Terminal = alternate
			originalVerifier, err := validateMembershipHistory(initial, *seal.Membership)
			if err != nil {
				t.Fatal("original history:", err)
			}
			alternateVerifier, err := validateMembershipHistory(initial, alternateHistory)
			if err != nil {
				t.Fatal("alternate history:", err)
			}
			if !sameCluster(originalVerifier.clusterForSlot(seal.Index+1), alternateVerifier.clusterForSlot(seal.Index+1)) || !reflect.DeepEqual(originalVerifier.retiredIDs, alternateVerifier.retiredIDs) {
				t.Fatal("independently valid histories changed cluster or retired IDs")
			}
			check := cloneMembershipRecord(alternateHistory)
			check.Transitions[last].Terminal.Certificate = terminal.Certificate
			if !reflect.DeepEqual(check, *seal.Membership) {
				t.Fatal("history changed beyond Terminal certificate")
			}
			if sameMembershipRecord(*seal.Membership, alternateHistory) {
				t.Fatal("byte-strict history comparator unexpectedly equated proofs")
			}
			page, _, err := source.DecisionsFrom(1, 128)
			if err != nil {
				t.Fatal(err)
			}
			for _, useAlternate := range []bool{false, true} {
				verifierCalls := 0
				config, wal := managedAppendOnlyTestConfig(t, managedRequestAppendOnlyApplicationProtocol, func(ctx context.Context, candidate ManagedCheckpointCandidate) error {
					verifierCalls++
					return source.ValidateCheckpointBase(ctx, candidate.Seal, rootDecision)
				})
				t.Cleanup(func() { _ = wal.Close() })
				config.NodeID, config.Cluster, config.Transport, config.EnableReconfiguration = "proof-reader", initial, source.transport, true
				receiver, err := NewLearner(config)
				if err != nil {
					t.Fatal(err)
				}
				receiver.SetCheckpointValidator(func(ctx context.Context, candidate CheckpointSeal) error {
					return source.ValidateCheckpointBase(ctx, candidate, rootDecision)
				})
				replayed := make([]DecidedValue, len(page))
				copy(replayed, page)
				if useAlternate {
					found := false
					for i := range replayed {
						if replayed[i].Slot == alternate.Slot {
							replayed[i] = alternate
							found = true
						}
					}
					if !found {
						t.Fatal("actual Terminal missing from replay page")
					}
				}
				if err := receiver.AcceptCertifiedValues(replayed); err != nil {
					t.Fatalf("receiver replay alternate=%t: %v", useAlternate, err)
				}
				if receiver.IsVoter() {
					t.Fatal("receiver unexpectedly became a voter")
				}
				prefix, ok := receiver.PrefixHash(seal.Index)
				if !ok || prefix != seal.PrefixHash || receiver.ConfigIDForSlot(seal.Index+1) != seal.ConfigID {
					t.Fatal("replay changed cut prefix/config")
				}
				if err := receiver.ValidateCertifiedValue(ctx, rootDecision); err != nil {
					t.Fatal("unchanged QCKP certificate:", err)
				}
				if err := receiver.ValidateCheckpointBase(ctx, seal, rootDecision); err != nil {
					t.Fatal("independently valid original seal:", err)
				}
				verifierCalls = 0
				candidate := ManagedCheckpointCandidate{Value: rootDecision.Value, Hash: rootDecision.Hash, Seal: seal, DecisionSlot: rootDecision.Slot, ConfigID: receiver.ConfigIDForSlot(rootDecision.Slot)}
				rootErr := receiver.ValidateManagedCheckpointRoot(ctx, candidate)
				if rootErr != nil || verifierCalls != 1 {
					t.Fatalf("valid root alternate=%t: calls=%d err=%v", useAlternate, verifierCalls, rootErr)
				}
				t.Logf("alternate=%t terminal_slot=%d cut=%d root_decision=%d cut_config=%d certificate_config=%d same_decision=true both_histories_valid=true root_error=%v external_verifier_calls=%d", useAlternate, terminal.Slot, seal.Index, rootDecision.Slot, seal.ConfigID, candidate.ConfigID, rootErr, verifierCalls)
				if useAlternate {
					receiver.managedAppendOnly.Verify = func(ctx context.Context, candidate ManagedCheckpointCandidate) error {
						if err := source.ValidateCheckpointBase(ctx, candidate.Seal, rootDecision); err != nil {
							return err
						}
						receiver.mu.Lock()
						receiver.decided[terminal.Slot] = cloneDecidedValue(terminal)
						receiver.mu.Unlock()
						return nil
					}
					if err := receiver.ValidateManagedCheckpointRoot(ctx, candidate); err == nil || err.Error() != "managed checkpoint membership changed during root verification" {
						t.Fatalf("root accepted history changed during external verification: %v", err)
					}
				}
			}
		})
	}
}

func TestManagedCheckpointMembershipRejectsInvalidHistory(t *testing.T) {
	core, _, _, seal, _ := checkpointMembershipSource(t)
	for _, peer := range core.transport.(*clusterTransport).cores {
		t.Cleanup(func() { _ = peer.wal.Close() })
	}
	ctx := context.Background()
	if err := core.ValidateManagedCheckpointMembership(ctx, seal); err != nil {
		t.Fatal("valid neighboring history:", err)
	}
	t.Run("canceled-context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(ctx)
		cancel()
		if err := core.ValidateManagedCheckpointMembership(ctx, seal); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancellation identity lost: %v", err)
		}
	})
	for _, test := range []struct {
		name string
		edit func(*CheckpointSeal)
	}{
		{"missing", func(s *CheckpointSeal) { s.Membership = nil }},
		{"bootstrap", func(s *CheckpointSeal) { s.Membership.Genesis.Members[0].ID = "other" }},
		{"config", func(s *CheckpointSeal) { s.ConfigID++ }},
		{"cut", func(s *CheckpointSeal) { s.Index = s.Membership.Transitions[1].Terminal.Slot }},
		{"order", func(s *CheckpointSeal) {
			s.Membership.Transitions[0], s.Membership.Transitions[1] = s.Membership.Transitions[1], s.Membership.Transitions[0]
		}},
		{"leader-order", func(s *CheckpointSeal) { s.NextLeaderOrder[0] = "other" }},
		{"freeze-certificate", func(s *CheckpointSeal) { s.Membership.Transitions[0].Freeze.Certificate = nil }},
		{"terminal-certificate", func(s *CheckpointSeal) { s.Membership.Transitions[1].Terminal.Certificate = nil }},
		{"hash", func(s *CheckpointSeal) { s.Membership.Transitions[0].Terminal.Hash[0] ^= 1 }},
		{"value", func(s *CheckpointSeal) { s.Membership.Transitions[0].Terminal.Value[0] ^= 1 }},
		{"slot", func(s *CheckpointSeal) { s.Membership.Transitions[0].Terminal.Slot++ }},
	} {
		t.Run(test.name, func(t *testing.T) {
			candidate := cloneManagedCheckpointSeal(seal)
			test.edit(&candidate)
			if err := core.ValidateManagedCheckpointMembership(ctx, candidate); err == nil {
				t.Fatal("accepted invalid history")
			}
		})
	}
	t.Run("invalid-local-proof", func(t *testing.T) {
		slot := seal.Membership.Transitions[0].Freeze.Slot
		core.mu.Lock()
		original := core.decided[slot]
		invalid := cloneDecidedValue(original)
		invalid.Certificate = nil
		core.decided[slot] = invalid
		core.mu.Unlock()
		defer func() { core.mu.Lock(); core.decided[slot] = original; core.mu.Unlock() }()
		if err := core.ValidateManagedCheckpointMembership(ctx, seal); err == nil {
			t.Fatal("accepted invalid local proof")
		}
	})
	t.Run("abort", func(t *testing.T) {
		target := core.CurrentCluster()
		target.ConfigID++
		target.Members = append(target.Members, Member{ID: "lost", WALIdentity: "0000000000000000000000000000000000000000000000000000000000000000"})
		if _, err := core.BeginReconfiguration(ctx, target); err != nil {
			t.Fatal(err)
		}
		if err := core.AbortReconfiguration(ctx); err != nil {
			t.Fatal(err)
		}
		cut := core.Tip()
		history, err := core.CheckpointMembership(cut)
		if err != nil {
			t.Fatal(err)
		}
		candidate := cloneManagedCheckpointSeal(seal)
		candidate.Index, candidate.Membership = cut, &history
		candidate.NextLeaderOrder, candidate.FollowingLeaderOrder, err = core.CheckpointLeaderOrders(cut)
		if err != nil {
			t.Fatal(err)
		}
		if err := core.ValidateManagedCheckpointMembership(ctx, candidate); err != nil {
			t.Fatal("real abort at exact cut:", err)
		}
		missing := cloneManagedCheckpointSeal(candidate)
		missing.Membership.Abort = nil
		if err := core.ValidateManagedCheckpointMembership(ctx, missing); err == nil {
			t.Fatal("accepted missing abort state")
		}
		anchor := &MembershipAnchor{Through: cut, Digest: membershipRecordDigest(history), Cluster: core.CurrentCluster()}
		for id := range core.retiredIDs {
			anchor.RetiredIDs = append(anchor.RetiredIDs, id)
		}
		base := MembershipRecord{Genesis: history.Genesis, Anchor: anchor, Abort: history.Abort}
		core.baseMembership = &base
		candidate.Membership = &base
		core.verifyMembershipAnchor = func(ctx context.Context, initial Cluster, anchor MembershipAnchor) error {
			return VerifyMembershipAnchorProof(ctx, initial, anchor, func(context.Context, [32]byte) (MembershipRecord, error) {
				return cloneMembershipRecord(history), nil
			})
		}
		if err := core.ValidateManagedCheckpointMembership(ctx, candidate); err != nil {
			t.Fatal("real pre-anchor abort:", err)
		}
		altered := cloneManagedCheckpointSeal(candidate)
		altered.Membership.Abort.Terminal.Certificate = nil
		if err := core.ValidateManagedCheckpointMembership(ctx, altered); err == nil {
			t.Fatal("accepted altered pre-anchor abort certificate")
		}
	})
}

func TestManagedCheckpointMembershipAnchoredBoundary(t *testing.T) {
	core, _, initial, seal, _ := checkpointMembershipSource(t)
	for _, peer := range core.transport.(*clusterTransport).cores {
		t.Cleanup(func() { _ = peer.wal.Close() })
	}
	proof := cloneMembershipRecord(*seal.Membership)
	proof.Transitions = proof.Transitions[:1]
	verifier, err := validateMembershipHistory(initial, proof)
	if err != nil {
		t.Fatal(err)
	}
	through := proof.Transitions[0].Terminal.Slot
	anchor := MembershipAnchor{Through: through, Digest: membershipRecordDigest(proof), Cluster: verifier.clusterForSlot(through + 1)}
	for id := range verifier.retiredIDs {
		anchor.RetiredIDs = append(anchor.RetiredIDs, id)
	}
	anchored := cloneMembershipRecord(*seal.Membership)
	anchored.Anchor = &anchor
	anchored.Transitions = anchored.Transitions[1:]
	core.baseMembership = &MembershipRecord{Genesis: initial, Anchor: &anchor}
	seal.Membership = &anchored
	load := func(_ context.Context, digest [32]byte) (MembershipRecord, error) {
		if digest != membershipRecordDigest(proof) {
			return MembershipRecord{}, fmt.Errorf("missing existing proof")
		}
		return cloneMembershipRecord(proof), nil
	}
	verify := func(ctx context.Context, initial Cluster, anchor MembershipAnchor) error {
		return VerifyMembershipAnchorProof(ctx, initial, anchor, load)
	}
	ctx := context.Background()
	if err := core.ValidateManagedCheckpointMembership(ctx, seal); err == nil {
		t.Fatal("accepted common anchor without evidence verifier")
	}
	core.verifyMembershipAnchor = verify
	if err := core.ValidateManagedCheckpointMembership(ctx, seal); err != nil {
		t.Fatal("existing verified common anchor:", err)
	}
	// Reuse the recorded proof with a different, independently valid ordering.
	last := &seal.Membership.Transitions[0].Terminal
	id, decision, err := decodeCertificate(last.Certificate)
	if err != nil {
		t.Fatal(err)
	}
	for i, j := 0, len(decision.Summaries)-1; i < j; i, j = i+1, j-1 {
		decision.Summaries[i], decision.Summaries[j] = decision.Summaries[j], decision.Summaries[i]
	}
	last.Certificate, err = encodeCertificate(id, decision)
	if err != nil {
		t.Fatal(err)
	}
	if err := core.ValidateManagedCheckpointMembership(ctx, seal); err != nil {
		t.Fatal("valid common-anchor alternate proof:", err)
	}
	for _, test := range []struct {
		name string
		edit func(*MembershipAnchor)
	}{
		{"through", func(a *MembershipAnchor) { a.Through-- }},
		{"digest", func(a *MembershipAnchor) { a.Digest[0] ^= 1 }},
		{"cluster", func(a *MembershipAnchor) { a.Cluster.Members[0].ID = "other" }},
		{"retired", func(a *MembershipAnchor) { a.RetiredIDs = append(a.RetiredIDs, "other") }},
	} {
		t.Run(test.name, func(t *testing.T) {
			candidate := cloneManagedCheckpointSeal(seal)
			test.edit(candidate.Membership.Anchor)
			if err := core.ValidateManagedCheckpointMembership(ctx, candidate); err == nil {
				t.Fatal("accepted different anchor identity")
			}
		})
	}
	t.Run("tampered-proof", func(t *testing.T) {
		original := cloneMembershipRecord(proof)
		proof.Transitions[0].Terminal.Certificate = nil
		defer func() { proof = original }()
		if err := core.ValidateManagedCheckpointMembership(ctx, seal); err == nil {
			t.Fatal("accepted altered anchor evidence")
		}
	})
	t.Run("anchor-callback-cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		defer func() { core.verifyMembershipAnchor = verify }()
		core.verifyMembershipAnchor = func(context.Context, Cluster, MembershipAnchor) error {
			core.mu.Lock()
			core.mu.Unlock()
			cancel()
			return ctx.Err()
		}
		if err := core.ValidateManagedCheckpointMembership(ctx, seal); !errors.Is(err, context.Canceled) {
			t.Fatalf("anchor callback cancellation identity lost: %v", err)
		}
	})
	t.Run("snapshot-change", func(t *testing.T) {
		slot := last.Slot
		original := cloneDecidedValue(core.decided[slot])
		defer func() { core.mu.Lock(); core.decided[slot] = original; core.mu.Unlock() }()
		core.verifyMembershipAnchor = func(ctx context.Context, initial Cluster, anchor MembershipAnchor) error {
			if err := verify(ctx, initial, anchor); err != nil {
				return err
			}
			core.mu.Lock()
			core.decided[slot] = cloneDecidedValue(*last)
			core.mu.Unlock()
			return nil
		}
		if err := core.ValidateManagedCheckpointMembership(ctx, seal); err == nil || err.Error() != "managed checkpoint membership changed during verification" {
			t.Fatalf("snapshot mutation result: %v", err)
		}
	})
}

func TestCheckpointMembershipCompactionRestartsAfterTransitions(t *testing.T) {
	core, walDir, initial, seal, _ := checkpointMembershipSource(t)
	if err := core.CompactThrough(seal.Index, seal.RootHash); err != nil {
		t.Fatal(err)
	}
	if got, err := core.CheckpointMembership(seal.Index); err != nil || !sameMembershipRecord(got, *seal.Membership) {
		t.Fatalf("compacted membership=%+v err=%v", got, err)
	}
	entries, err := core.wal.Read()
	if err != nil {
		t.Fatal(err)
	}
	base, err := decodeConsensusBase(entries[0].Payload)
	if err != nil || base.Membership == nil || !sameMembershipRecord(*base.Membership, *seal.Membership) {
		t.Fatalf("base membership=%+v err=%v", base.Membership, err)
	}
	if core.ConfigID() != 3 || core.ClusterForSlot(seal.Index+1).ConfigID != 3 || len(initial.Members) != 3 {
		t.Fatal("compaction lost current membership")
	}
	if err := core.wal.Close(); err != nil {
		t.Fatal(err)
	}
	reopenedWAL, err := qlog.Open(walDir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedWAL.Close()
	restarted := newCore("a", &initial, reopenedWAL, nil)
	restarted.reconfigEnabled = true
	if err := restarted.recover(); err != nil {
		t.Fatal(err)
	}
	if restarted.ConfigID() != 3 || restarted.CompactionFloor() != seal.Index {
		t.Fatalf("restart config=%d floor=%d", restarted.ConfigID(), restarted.CompactionFloor())
	}
}

func TestCheckpointMembershipColdObserverRestoreAndRejectsTampering(t *testing.T) {
	source, _, initial, seal, decision := checkpointMembershipSource(t)
	observerWAL, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer observerWAL.Close()
	observer, err := NewObserver(Config{NodeID: "observer", Cluster: initial, WAL: observerWAL, EnableReconfiguration: true})
	if err != nil {
		t.Fatal(err)
	}
	observer.SetCheckpointValidator(func(context.Context, CheckpointSeal) error { return nil })
	if err := observer.RestoreCheckpointBase(context.Background(), seal, decision); err != nil {
		t.Fatal(err)
	}
	if observer.IsVoter() || observer.ConfigID() != 3 {
		t.Fatalf("observer voter=%v config=%d", observer.IsVoter(), observer.ConfigID())
	}
	if prefix, ok := observer.PrefixHash(seal.Index); !ok || prefix != seal.PrefixHash || observer.Tip() != seal.Index {
		t.Fatalf("restored observer prefix=%x ok=%v tip=%d", prefix, ok, observer.Tip())
	}
	if _, retired := observer.retiredIDs["c"]; !retired {
		t.Fatal("restore lost retired member")
	}
	tampered := seal
	membership := cloneMembershipRecord(*seal.Membership)
	membership.Genesis.Members[0].PublicKey = PublicKey{9}
	tampered.Membership = &membership
	if err := observer.ValidateCheckpointBase(context.Background(), tampered, decision); err == nil {
		t.Fatal("accepted tampered membership history")
	}
	membership = cloneMembershipRecord(*seal.Membership)
	membership.Genesis.Members[0].PeerURL = "quic://tampered"
	tampered.Membership = &membership
	if err := observer.ValidateCheckpointBase(context.Background(), tampered, decision); err == nil {
		t.Fatal("accepted tampered bootstrap peer URL")
	}
	if source.ConfigID() != 3 {
		t.Fatal("source changed during observer restore")
	}
}

func TestCheckpointMembershipModeMismatchFailsClosed(t *testing.T) {
	_, _, initial, seal, decision := checkpointMembershipSource(t)
	for _, enabled := range []bool{false, true} {
		wal, err := qlog.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		observer, err := NewObserver(Config{NodeID: NodeID(fmt.Sprintf("observer-%t", enabled)), Cluster: initial, WAL: wal, EnableReconfiguration: enabled})
		if err != nil {
			t.Fatal(err)
		}
		observer.SetCheckpointValidator(func(context.Context, CheckpointSeal) error { return nil })
		candidate := seal
		if enabled {
			candidate.Membership = nil
		}
		if err := observer.ValidateCheckpointBase(context.Background(), candidate, decision); err == nil {
			t.Fatalf("mode enabled=%t accepted incompatible checkpoint", enabled)
		}
		if err := wal.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReadOnlyObserverWithReconfigurationNeverWritesMarker(t *testing.T) {
	cluster := Cluster{ConfigID: 1, Members: []Member{{ID: "voter"}}}

	legacyDir := t.TempDir()
	legacy, err := qlog.Open(legacyDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	legacy, err = qlog.OpenReadOnly(legacyDir)
	if err != nil {
		t.Fatal(err)
	}
	if !legacy.ReadOnly() {
		t.Fatal("OpenReadOnly WAL did not report its mode")
	}
	observer, err := NewObserver(Config{NodeID: "observer", Cluster: cluster, WAL: legacy, EnableReconfiguration: true})
	if err != nil {
		t.Fatalf("open read-only observer on legacy WAL: %v", err)
	}
	if observer.reconfigWAL {
		t.Fatal("legacy WAL unexpectedly reports an absent marker")
	}
	entries, err := legacy.Read()
	if err != nil || len(entries) != 0 {
		t.Fatalf("read-only observer changed legacy WAL: entries=%d err=%v", len(entries), err)
	}
	if _, err := New(Config{NodeID: "voter", Cluster: cluster, WAL: legacy, EnableReconfiguration: true}); err == nil {
		t.Fatal("accepted read-only WAL for a voter")
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}

	markedDir := t.TempDir()
	marked, err := qlog.Open(markedDir)
	if err != nil {
		t.Fatal(err)
	}
	identity := bytes.Repeat([]byte{0x5a}, 32)
	if err := marked.BindIdentity(identity); err != nil {
		t.Fatal(err)
	}
	if _, err := New(Config{NodeID: "voter", Cluster: cluster, WAL: marked, EnableReconfiguration: true}); err != nil {
		t.Fatalf("writable voter did not initialize reconfiguration marker: %v", err)
	}
	if err := marked.Close(); err != nil {
		t.Fatal(err)
	}
	marked, err = qlog.OpenReadOnly(markedDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := New(Config{NodeID: "voter", Cluster: cluster, WAL: marked, EnableReconfiguration: true}); err == nil {
		t.Fatal("accepted identity-bound read-only WAL for a voter")
	}
	if _, err := NewLearner(Config{NodeID: "learner", Cluster: cluster, WAL: marked, EnableReconfiguration: true}); err == nil {
		t.Fatal("accepted identity-bound read-only WAL for a learner")
	}
	if _, err := NewObserver(Config{NodeID: "observer", Cluster: cluster, WAL: marked}); err == nil {
		t.Fatal("disabled read-only observer accepted a reconfiguration marker")
	}
	defer marked.Close()
	observer, err = NewObserver(Config{NodeID: "observer", Cluster: cluster, WAL: marked, EnableReconfiguration: true})
	if err != nil || !observer.reconfigWAL {
		t.Fatalf("read-only observer rejected marker/history: reconfigWAL=%v err=%v", observer != nil && observer.reconfigWAL, err)
	}
	entries, err = marked.Read()
	if err != nil || len(entries) != 1 {
		t.Fatalf("read-only observer changed marked WAL: entries=%d err=%v", len(entries), err)
	}

	initial := Cluster{ConfigID: 1, Members: []Member{{ID: "a"}, {ID: "b"}, {ID: "c"}}}
	transport := &clusterTransport{cores: map[NodeID]*Core{}, down: map[NodeID]bool{}, dropDecision: map[NodeID]bool{}}
	historyDirs := make(map[NodeID]string, len(initial.Members))
	for _, member := range initial.Members {
		dir := filepath.Join(t.TempDir(), string(member.ID))
		wal, err := qlog.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		core := newCore(member.ID, &initial, wal, transport)
		core.reconfigEnabled = true
		core.reconfigAdmission = func(context.Context, Cluster, Slot, [32]byte) error { return nil }
		transport.cores[member.ID] = core
		historyDirs[member.ID] = dir
	}
	targetCluster := Cluster{ConfigID: 2, Members: []Member{{ID: "a"}, {ID: "b"}}}
	if _, err := transport.cores["a"].BeginReconfiguration(context.Background(), targetCluster); err != nil {
		t.Fatal(err)
	}
	if err := transport.cores["a"].FinishReconfiguration(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, core := range transport.cores {
		if err := core.wal.Close(); err != nil {
			t.Fatal(err)
		}
	}
	history, err := qlog.OpenReadOnly(historyDirs["a"])
	if err != nil {
		t.Fatal(err)
	}
	defer history.Close()
	observer, err = NewObserver(Config{NodeID: "history-observer", Cluster: initial, WAL: history, EnableReconfiguration: true})
	if err != nil {
		t.Fatalf("read-only observer rejected genuine reconfiguration history: %v", err)
	}
	if got := observer.ConfigID(); got != 2 {
		t.Fatalf("read-only observer recovered config=%d, want genuine history config=2", got)
	}
	if _, err := observer.MembershipHistory(); err != nil {
		t.Fatalf("read-only observer lost membership history: %v", err)
	}
}

func TestWritableCoreRolesInstallReconfigurationMarkerOnce(t *testing.T) {
	cluster := Cluster{ConfigID: 1, Members: []Member{{ID: "voter"}}}
	for _, role := range []string{"voter", "learner", "observer"} {
		t.Run(role, func(t *testing.T) {
			dir := t.TempDir()
			openCore := func(wal *qlog.WAL) (*Core, error) {
				config := Config{NodeID: "voter", Cluster: cluster, WAL: wal, EnableReconfiguration: true}
				switch role {
				case "learner":
					config.NodeID = "learner"
					return NewLearner(config)
				case "observer":
					config.NodeID = "observer"
					return NewObserver(config)
				default:
					return New(config)
				}
			}
			wal, err := qlog.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := openCore(wal); err != nil {
				t.Fatalf("initial writable %s: %v", role, err)
			}
			if got := reconfigurationMarkerCount(t, wal); got != 1 {
				t.Fatalf("initial marker count=%d, want 1", got)
			}
			if err := wal.Close(); err != nil {
				t.Fatal(err)
			}
			wal, err = qlog.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer wal.Close()
			if _, err := openCore(wal); err != nil {
				t.Fatalf("writable %s restart: %v", role, err)
			}
			if got := reconfigurationMarkerCount(t, wal); got != 1 {
				t.Fatalf("restart marker count=%d, want exactly 1", got)
			}
		})
	}
}

func TestReconfigurationMarkerInstallPropagatesAppendAndSyncErrors(t *testing.T) {
	appendErr := errors.New("marker append failed")
	syncErr := errors.New("marker sync failed")
	synced := false
	if err := installReconfigurationMarker(func() error { return appendErr }, func() error {
		synced = true
		return nil
	}); !errors.Is(err, appendErr) || synced {
		t.Fatalf("append failure result=%v syncCalled=%v", err, synced)
	}
	appended := false
	if err := installReconfigurationMarker(func() error { appended = true; return nil }, func() error { return syncErr }); !errors.Is(err, syncErr) || !appended {
		t.Fatalf("sync failure result=%v appendCalled=%v", err, appended)
	}
}

func reconfigurationMarkerCount(t *testing.T, wal *qlog.WAL) int {
	t.Helper()
	entries, err := wal.Read()
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, entry := range entries {
		if entry.Type == qlog.EntryReceipt && bytes.Equal(entry.Payload, isrEntryV2Magic) {
			count++
		}
	}
	return count
}

func TestRestoreCheckpointCompactsMarkerForReadOnlyObserver(t *testing.T) {
	source, _, initial, seal, decision := checkpointMembershipSource(t)
	sourceTransport := source.transport.(*clusterTransport)
	for _, core := range sourceTransport.cores {
		if err := core.wal.Close(); err != nil {
			t.Fatal(err)
		}
	}

	dir := t.TempDir()
	wal, err := qlog.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	nonce := bytes.Repeat([]byte{0x83}, 32)
	if err := wal.BindIdentity(nonce); err != nil {
		t.Fatal(err)
	}
	observer, err := NewObserver(Config{NodeID: "restore-observer", Cluster: initial, WAL: wal, EnableReconfiguration: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := reconfigurationMarkerCount(t, wal); got != 1 {
		t.Fatalf("pre-restore marker count=%d, want 1", got)
	}
	observer.SetCheckpointValidator(func(_ context.Context, candidate CheckpointSeal) error {
		if !reflect.DeepEqual(candidate, seal) {
			return errors.New("checkpoint differs from fixture")
		}
		return nil
	})
	if err := observer.RestoreCheckpointBase(context.Background(), seal, decision); err != nil {
		t.Fatalf("restore verified checkpoint base: %v", err)
	}
	if observer.Tip() != seal.Index {
		t.Fatalf("restored tip=%d, want %d", observer.Tip(), seal.Index)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}

	segments, err := filepath.Glob(filepath.Join(dir, "seg_*.log"))
	if err != nil || len(segments) == 0 {
		t.Fatalf("WAL segments=%v err=%v", segments, err)
	}
	active, err := os.OpenFile(segments[len(segments)-1], os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := active.Write([]byte{0xde, 0xad}); err != nil {
		_ = active.Close()
		t.Fatal(err)
	}
	if err := active.Close(); err != nil {
		t.Fatal(err)
	}

	snapshot := func() map[string][32]byte {
		t.Helper()
		files, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		result := make(map[string][32]byte, len(files))
		for _, file := range files {
			if file.IsDir() {
				continue
			}
			data, err := os.ReadFile(filepath.Join(dir, file.Name()))
			if err != nil {
				t.Fatal(err)
			}
			result[file.Name()] = sha256.Sum256(data)
		}
		return result
	}
	before := snapshot()
	readonly, err := qlog.OpenReadOnly(dir)
	if err != nil {
		t.Fatalf("open compacted WAL read-only with torn active tail: %v", err)
	}
	if !readonly.ReadOnly() {
		t.Fatal("compacted WAL lost its read-only mode")
	}
	if got, ok := readonly.Identity(); !ok || !bytes.Equal(got, nonce) {
		t.Fatalf("compacted WAL nonce=%x present=%v", got, ok)
	}
	restarted, err := NewObserver(Config{NodeID: "restore-observer", Cluster: initial, WAL: readonly, EnableReconfiguration: true})
	if err != nil {
		t.Fatalf("open read-only observer after checkpoint compaction: %v", err)
	}
	if restarted.WALIdentity() != hex.EncodeToString(nonce) {
		t.Fatalf("observer WAL identity=%q, want nonce %x", restarted.WALIdentity(), nonce)
	}
	if got := reconfigurationMarkerCount(t, readonly); got != 0 {
		t.Fatalf("restore compaction left %d marker entries, want none", got)
	}
	if restarted.reconfigWAL {
		t.Fatal("observer inferred a marker from checkpoint membership")
	}
	if restarted.Tip() != seal.Index || restarted.ConfigID() != seal.ConfigID {
		t.Fatalf("restored observer tip/config=%d/%d, want %d/%d", restarted.Tip(), restarted.ConfigID(), seal.Index, seal.ConfigID)
	}
	if prefix, ok := restarted.PrefixHash(seal.Index); !ok || prefix != seal.PrefixHash {
		t.Fatalf("restored observer prefix=%x present=%v, want %x", prefix, ok, seal.PrefixHash)
	}
	membership, err := restarted.MembershipHistory()
	if err != nil || !sameMembershipRecord(membership, *seal.Membership) {
		t.Fatalf("restored membership=%+v err=%v", membership, err)
	}
	if _, err := NewObserver(Config{NodeID: "disabled-observer", Cluster: initial, WAL: readonly}); err == nil {
		t.Fatal("disabled observer accepted compacted reconfiguration history")
	}
	if err := readonly.Close(); err != nil {
		t.Fatal(err)
	}
	after := snapshot()
	if len(after) != len(before) {
		t.Fatalf("read-only observers changed WAL file set: before=%v after=%v", before, after)
	}
	for name, hash := range before {
		if after[name] != hash {
			t.Fatalf("read-only observer changed WAL file %s: before=%x after=%x", name, hash, after[name])
		}
	}
}

func TestCheckpointMembershipRejectsUnboundFreeze(t *testing.T) {
	_, _, initial, seal, _ := checkpointMembershipSource(t)
	history := cloneMembershipRecord(*seal.Membership)
	freeze := &history.Transitions[1].Freeze
	id, decision, err := decodeCertificate(freeze.Certificate)
	if err != nil {
		t.Fatal(err)
	}
	decision.Summaries[0].ReconfigurationID = ValueHash{9}
	freeze.Certificate, err = encodeCertificate(id, decision)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := validateMembershipHistory(initial, history); err == nil {
		t.Fatal("accepted a freeze not bound to its own proposal")
	}
}

func TestCheckpointMembershipRejectsPendingTerminal(t *testing.T) {
	cores, _ := reconfigCluster(t)
	core := cores["a"]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := core.BeginReconfiguration(ctx, Cluster{ConfigID: 2, Members: []Member{{ID: "a"}, {ID: "b"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := core.CheckpointMembership(core.Tip()); err == nil {
		t.Fatal("checkpoint membership accepted active freeze")
	}
	pending, ok := core.PendingReconfiguration()
	if !ok || pending.ConfigID != 2 {
		t.Fatalf("pending reconfiguration=%+v ok=%v", pending, ok)
	}
	pending.Members[0].ID = "mutated"
	if fresh, ok := core.PendingReconfiguration(); !ok || fresh.Members[0].ID != "a" {
		t.Fatal("pending reconfiguration exposed core state")
	}
}

func TestCheckpointMembershipProofRespectsValueLimit(t *testing.T) {
	seal := CheckpointSeal{
		ConfigID: 1, Index: 1, RootHash: sha256.Sum256([]byte("root")), StateHash: sha256.Sum256([]byte("state")), PrefixHash: sha256.Sum256([]byte("prefix")), NextLeaderOrder: []NodeID{"a"},
		Membership: &MembershipRecord{Genesis: Cluster{
			ConfigID: 1,
			Members:  []Member{{ID: "a", WALIdentity: string(make([]byte, MaxReplicatedValueBytes))}},
		}},
	}
	if _, err := EncodeCheckpointSeal(seal); err == nil {
		t.Fatal("accepted an oversized checkpoint membership proof")
	}
}

func TestRestoreReplaysAbortAboveCheckpoint(t *testing.T) {
	core, _, initial, seal, sealed := checkpointMembershipSource(t)
	target := core.CurrentCluster()
	target.ConfigID++
	target.Members = append(target.Members, Member{ID: "lost", WALIdentity: "0000000000000000000000000000000000000000000000000000000000000000"})
	freeze, err := core.BeginReconfiguration(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	if err := core.AbortReconfiguration(context.Background()); err != nil {
		t.Fatal(err)
	}
	tip := core.Tip()
	prefix, _ := core.PrefixHash(tip)
	walDir := t.TempDir()
	restoreWAL, err := qlog.Open(walDir)
	if err != nil {
		t.Fatal(err)
	}
	restored := newCore("a", &initial, restoreWAL, nil)
	restored.reconfigEnabled = true
	restored.SetCheckpointValidator(func(context.Context, CheckpointSeal) error { return nil })
	// Retain the certified suffix while the earlier prefix is still absent.
	for slot := seal.Index + 1; slot <= tip; slot++ {
		value := mustCertified(t, core, slot)
		restored.decided[slot] = value
		if err := restored.appendDecision(value); err != nil {
			t.Fatal(err)
		}
	}
	if err := restored.RestoreCheckpointBase(context.Background(), seal, sealed); err != nil {
		t.Fatal(err)
	}
	core = restored
	core.mu.RLock()
	for slot := seal.Index + 1; slot <= tip; slot++ {
		if !core.isDurableLocked(slot) || !core.isLoggedLocked(slot) {
			core.mu.RUnlock()
			t.Fatalf("retained suffix slot %d durable/logged flags were not restored", slot)
		}
	}
	core.mu.RUnlock()
	if got, ok := core.PrefixHash(tip); core.Tip() != tip || !ok || got != prefix {
		t.Fatal("compaction changed checked prefix")
	}
	if slot, _, ok := core.LastReconfigurationAbort(); !ok || slot != freeze+16 {
		t.Fatal("compaction lost suffix abort")
	}
	if err := core.wal.Close(); err != nil {
		t.Fatal(err)
	}
	wal, err := qlog.Open(walDir)
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	restarted := newCore("a", &initial, wal, nil)
	restarted.reconfigEnabled = true
	if err := restarted.recover(); err != nil {
		t.Fatal(err)
	}
	if slot, _, ok := restarted.LastReconfigurationAbort(); !ok || slot != freeze+16 || restarted.Tip() != tip {
		t.Fatal("restart lost suffix state")
	}
}
