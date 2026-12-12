package quepaxa

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/qlog"
)

func TestCheckpointPrepareRejectsCutFromBeforeCompletedReconfiguration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	initial := Cluster{ConfigID: 1, Members: []Member{{ID: "a"}, {ID: "b"}, {ID: "c"}}}
	transport := &clusterTransport{cores: map[NodeID]*Core{}, down: map[NodeID]bool{}, dropDecision: map[NodeID]bool{}}
	for _, member := range initial.Members {
		wal, err := qlog.Open(filepath.Join(t.TempDir(), string(member.ID)))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wal.Close() })
		core := newCore(member.ID, &initial, wal, transport)
		core.reconfigEnabled = true
		core.reconfigAdmission = func(context.Context, Cluster, Slot, [32]byte) error { return nil }
		core.SetCheckpointValidator(func(context.Context, CheckpointSeal) error { return nil })
		transport.cores[member.ID] = core
	}
	core := transport.cores["a"]
	cut, _, err := core.Propose(ctx, []byte("before-remove"))
	if err != nil {
		t.Fatal(err)
	}
	membership, err := core.CheckpointMembership(cut)
	if err != nil {
		t.Fatal(err)
	}
	prefix, _ := core.PrefixHash(cut)
	next, following, err := core.CheckpointLeaderOrders(cut)
	if err != nil {
		t.Fatal(err)
	}
	seal := CheckpointSeal{ConfigID: 1, Index: cut, RootHash: sha256.Sum256([]byte("root")), StateHash: sha256.Sum256([]byte("state")), PrefixHash: prefix, NextLeaderOrder: next, FollowingLeaderOrder: following, Membership: &membership}
	if _, err := core.BeginReconfiguration(ctx, Cluster{ConfigID: 2, Members: initial.Members[:2]}); err != nil {
		t.Fatal(err)
	}
	if err := core.FinishReconfiguration(ctx); err != nil {
		t.Fatal(err)
	}
	if core.ConfigID() != 2 || core.Tip() <= cut {
		t.Fatal("fixture did not cross a certified configuration boundary")
	}
	if err := core.PrepareCheckpoint(ctx, seal); err == nil {
		t.Fatal("accepted old-cut checkpoint prepare after certified configuration advanced")
	}
}

func TestManagedCheckpointRejectsOldCutAfterCompletedReconfiguration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	initial := Cluster{ConfigID: 1, Members: []Member{{ID: "a"}, {ID: "b"}, {ID: "c"}}}
	transport := &clusterTransport{cores: map[NodeID]*Core{}, down: map[NodeID]bool{}, dropDecision: map[NodeID]bool{}}
	for i := range initial.Members {
		config, wal := managedAppendOnlyTestConfig(t, managedRequestAppendOnlyApplicationProtocol, func(context.Context, ManagedCheckpointCandidate) error { return nil })
		t.Cleanup(func() { _ = wal.Close() })
		for j := range initial.Members {
			initial.Members[j].WALIdentity = hex.EncodeToString(config.ManagedAppendOnly.Binding.WALIdentity[:])
		}
		config.NodeID, config.Cluster, config.Transport, config.EnableReconfiguration = initial.Members[i].ID, initial, transport, true
		core, err := New(config)
		if err != nil {
			t.Fatal(err)
		}
		core.reconfigAdmission = func(context.Context, Cluster, Slot, [32]byte) error { return nil }
		core.SetCheckpointValidator(func(context.Context, CheckpointSeal) error { return nil })
		transport.cores[config.NodeID] = core
	}
	core := transport.cores["a"]
	cut, _, err := core.Propose(ctx, []byte("before-remove"))
	if err != nil {
		t.Fatal(err)
	}
	membership, err := core.CheckpointMembership(cut)
	if err != nil {
		t.Fatal(err)
	}
	prefix, _ := core.PrefixHash(cut)
	next, following, err := core.CheckpointLeaderOrders(cut)
	if err != nil {
		t.Fatal(err)
	}
	seal := CheckpointSeal{ConfigID: 1, Index: cut, RootHash: sha256.Sum256([]byte("root")), StateHash: sha256.Sum256([]byte("state")), PrefixHash: prefix, NextLeaderOrder: next, FollowingLeaderOrder: following, Membership: &membership}
	if _, err := core.BeginReconfiguration(ctx, Cluster{ConfigID: 2, Members: initial.Members[:2]}); err != nil {
		t.Fatal(err)
	}
	if err := core.FinishReconfiguration(ctx); err != nil {
		t.Fatal(err)
	}
	value, err := EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}
	// The producer must not certify a checkpoint its self-contained cut proof
	// cannot authenticate when a cold verifier selects this locator.
	slot, _, err := core.Propose(ctx, value)
	if err == nil {
		decision, ok := core.CertifiedValue(slot)
		if !ok {
			t.Fatal("producer returned success without a certificate")
		}
		wal, openErr := qlog.Open(t.TempDir())
		if openErr != nil {
			t.Fatal(openErr)
		}
		defer wal.Close()
		observer, openErr := NewObserver(Config{NodeID: "observer", Cluster: initial, WAL: wal, EnableReconfiguration: true})
		if openErr != nil {
			t.Fatal(openErr)
		}
		observer.SetCheckpointValidator(func(context.Context, CheckpointSeal) error { return nil })
		recoveryErr := observer.ValidateCheckpointBase(ctx, seal, decision)
		if recoveryErr == nil || !strings.Contains(recoveryErr.Error(), "certificate config=2") {
			t.Fatalf("fixture did not reproduce cold verifier epoch mismatch: %v", recoveryErr)
		}
		t.Fatalf("managed producer certified an unrecoverable old-cut seal: %v", recoveryErr)
	}
	// Refusal must not wedge ordinary consensus or the next fresh checkpoint.
	freshCut, _, err := core.Propose(ctx, []byte("after-remove"))
	if err != nil {
		t.Fatalf("ordinary proposal after old-cut refusal: %v", err)
	}
	freshMembership, err := core.CheckpointMembership(freshCut)
	if err != nil {
		t.Fatal(err)
	}
	freshPrefix, _ := core.PrefixHash(freshCut)
	freshNext, freshFollowing, err := core.CheckpointLeaderOrders(freshCut)
	if err != nil {
		t.Fatal(err)
	}
	fresh := CheckpointSeal{ConfigID: 2, Index: freshCut, RootHash: sha256.Sum256([]byte("fresh-root")), StateHash: sha256.Sum256([]byte("fresh-state")), PrefixHash: freshPrefix, NextLeaderOrder: freshNext, FollowingLeaderOrder: freshFollowing, Membership: &freshMembership}
	freshValue, err := EncodeCheckpointSeal(fresh)
	if err != nil {
		t.Fatal(err)
	}
	freshSlot, _, err := core.Propose(ctx, freshValue)
	if err != nil {
		t.Fatalf("fresh checkpoint after old-cut refusal: %v", err)
	}
	freshDecision, ok := core.CertifiedValue(freshSlot)
	if !ok {
		t.Fatal("fresh checkpoint certificate missing")
	}
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	observer, err := NewObserver(Config{NodeID: "cold-observer", Cluster: initial, WAL: wal, EnableReconfiguration: true})
	if err != nil {
		t.Fatal(err)
	}
	observer.SetCheckpointValidator(func(context.Context, CheckpointSeal) error { return nil })
	if err := observer.RestoreCheckpointBase(ctx, fresh, freshDecision); err != nil {
		t.Fatalf("cold restore of fresh checkpoint: %v", err)
	}
	if observer.ConfigID() != 2 || observer.Tip() != freshCut {
		t.Fatal("cold restore did not install exact fresh cut and membership")
	}
	if _, err := core.BeginReconfiguration(ctx, Cluster{ConfigID: 3, Members: initial.Members[:1]}); err != nil {
		t.Fatal(err)
	}
	if err := core.FinishReconfiguration(ctx); err != nil {
		t.Fatal(err)
	}
	candidate := ManagedCheckpointCandidate{Value: freshValue, Hash: freshDecision.Hash, Seal: fresh, DecisionSlot: freshSlot, ConfigID: 2}
	if err := core.ValidateManagedCheckpointRoot(ctx, candidate); err != nil {
		t.Fatalf("historical same-epoch certificate rejected after later membership: %v", err)
	}
}
