package quepaxa

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/qlog"
)

func TestManagedCheckpointBeforeFreezeRemainsRecordableDuringDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cores := newManagedPreFreezeCluster(t)
	leader := cores["a"]
	if _, _, err := leader.Propose(ctx, []byte("pre-freeze-cut")); err != nil {
		t.Fatal(err)
	}

	seal := managedCheckpointSealAt(t, leader, 1)
	freeze, err := leader.BeginReconfiguration(ctx, Cluster{ConfigID: 2, Members: []Member{{ID: "a"}, {ID: "b"}}})
	if err != nil {
		t.Fatal(err)
	}
	freezeDecision, ok := leader.CertifiedValue(freeze)
	if !ok {
		t.Fatalf("freeze decision %d is unavailable", freeze)
	}
	request := managedCheckpointRecordRequest(t, seal, 3, 1, freezeDecision.Hash)
	for id, core := range cores {
		if _, err := core.Record(ctx, request); err != nil {
			t.Fatalf("voter %s rejected a QCKP captured before freeze=%d: %v", id, freeze, err)
		}
	}
}

func TestManagedCheckpointAtFreezeRemainsRejectedDuringDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cores := newManagedPreFreezeCluster(t)
	leader := cores["a"]
	if _, _, err := leader.Propose(ctx, []byte("freeze-cut")); err != nil {
		t.Fatal(err)
	}
	seal := managedCheckpointSealAt(t, leader, 1)
	freeze, err := leader.BeginReconfiguration(ctx, Cluster{ConfigID: 2, Members: []Member{{ID: "a"}, {ID: "b"}}})
	if err != nil {
		t.Fatal(err)
	}
	freezeDecision, ok := leader.CertifiedValue(freeze)
	if !ok {
		t.Fatalf("freeze decision %d is unavailable", freeze)
	}
	seal.Index = freeze
	seal.ConfigID = leader.ConfigIDForSlot(freeze + 1)
	prefix, ok := leader.PrefixHash(freeze)
	if !ok {
		t.Fatalf("prefix at freeze cut %d is unavailable", freeze)
	}
	seal.PrefixHash = prefix
	seal.NextLeaderOrder, seal.FollowingLeaderOrder, err = leader.CheckpointLeaderOrders(freeze)
	if err != nil {
		t.Fatal(err)
	}
	request := managedCheckpointRecordRequest(t, seal, freeze+1, 1, freezeDecision.Hash)
	for id, core := range cores {
		_, err := core.Record(ctx, request)
		if err == nil || !strings.Contains(err.Error(), "managed checkpoint decision is outside stable membership") {
			t.Fatalf("voter %s error=%v, want stable-membership rejection", id, err)
		}
	}
}

func newManagedPreFreezeCluster(t *testing.T) map[NodeID]*Core {
	t.Helper()
	members := []Member{{ID: "a"}, {ID: "b"}, {ID: "c"}}
	cluster := Cluster{ConfigID: 1, Members: members}
	transport := &clusterTransport{cores: make(map[NodeID]*Core), down: make(map[NodeID]bool), dropDecision: make(map[NodeID]bool)}
	cores := make(map[NodeID]*Core, len(members))
	for index, member := range members {
		wal, err := qlog.Open(filepath.Join(t.TempDir(), string(member.ID)))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wal.Close() })
		identity := bytes.Repeat([]byte{byte(index + 1)}, 32)
		if err := wal.BindIdentity(identity); err != nil {
			t.Fatal(err)
		}
		var walIdentity [32]byte
		copy(walIdentity[:], identity)
		core, err := New(Config{
			NodeID: member.ID, Cluster: cluster, WAL: wal, Transport: transport,
			EnableReconfiguration:    true,
			ReconfigurationAdmission: func(context.Context, Cluster, Slot, [32]byte) error { return nil },
			ManagedAppendOnly: &ManagedAppendOnlyConfig{
				Binding: ManagedAppendOnlyBinding{
					ApplicationProtocol: managedRequestAppendOnlyApplicationProtocol,
					BootstrapPlanDigest: hex.EncodeToString(bytes.Repeat([]byte{0x11}, 32)),
					MemberConfigDigest:  hex.EncodeToString(bytes.Repeat([]byte{0x22}, 32)),
					WALIdentity:         walIdentity,
				},
				Verify: func(context.Context, ManagedCheckpointCandidate) error { return nil },
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		cores[member.ID] = core
		transport.cores[member.ID] = core
	}
	return cores
}

func managedCheckpointSealAt(t *testing.T, core *Core, index Slot) CheckpointSeal {
	t.Helper()
	membership, err := core.CheckpointMembership(index)
	if err != nil {
		t.Fatal(err)
	}
	prefix, ok := core.PrefixHash(index)
	if !ok {
		t.Fatalf("prefix at cut %d is unavailable", index)
	}
	next, following, err := core.CheckpointLeaderOrders(index)
	if err != nil {
		t.Fatal(err)
	}
	return CheckpointSeal{
		ConfigID: core.ConfigIDForSlot(index + 1), Index: index,
		RootHash: sha256.Sum256([]byte(fmt.Sprintf("managed-root-%d", index))), StateHash: sha256.Sum256([]byte(fmt.Sprintf("managed-state-%d", index))),
		PrefixHash: prefix, NextLeaderOrder: next, FollowingLeaderOrder: following, Membership: &membership,
	}
}

func managedCheckpointRecordRequest(t *testing.T, seal CheckpointSeal, slot Slot, configID uint, reconfigurationID ValueHash) RecordRequest {
	t.Helper()
	value, err := EncodeCheckpointSeal(seal)
	if err != nil {
		t.Fatal(err)
	}
	return RecordRequest{
		Slot: slot, Step: 4, ConfigID: configID, ReconfigurationID: reconfigurationID,
		Proposal: newProposal(highestPriority, "a", value),
	}
}
