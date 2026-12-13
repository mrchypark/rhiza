package quepaxa

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/mrchypark/rhiza/pkg/qlog"
)

// InstallModeBase seeds an exclusively held, empty WAL from an independently
// verified offline import. It neither issues a certificate nor changes a live
// Core. The publisher must durably bind the target checkpoint before returning.
func InstallModeBase(ctx context.Context, cfg Config, index Slot, prefix [32]byte, publish func(*Core, CheckpointSeal) ([32]byte, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if index == 0 || index >= ^Slot(0)-leaderEpochSize || prefix == ([32]byte{}) || publish == nil ||
		cfg.Cluster.ConfigID != 1 || cfg.EnableReconfiguration || cfg.ManagedAppendOnly != nil ||
		cfg.LocalMode == cfg.ProtectDiskWAL || cfg.WAL == nil || cfg.WAL.Bytes() != 0 {
		return fmt.Errorf("mode import requires a fresh fixed target WAL and valid cut")
	}
	entries, err := cfg.WAL.Read()
	if err != nil {
		return err
	}
	if len(entries) != 0 {
		return fmt.Errorf("mode import requires an empty WAL")
	}
	core, err := New(cfg)
	if err != nil {
		return err
	}
	if core.WALIdentity() == "" {
		return fmt.Errorf("mode import requires a bound WAL")
	}
	// Historical leader decisions belong to the source membership. Restart
	// rotation at the target epoch, including the following epoch if its
	// schedule would otherwise need a control slot behind the imported floor.
	epoch, start, exploration := core.checkpointEpochLocked(index)
	members := cfg.Cluster.Members
	order := func(e uint64) []NodeID { return rotateMembers(members, int(e%uint64(len(members)))) }
	base := consensusBase{ConfigID: cfg.Cluster.ConfigID, ClosedThrough: index, PrefixHash: prefix, LeaderEpoch: epoch, NextLeaderOrder: order(epoch)}
	if epoch+1 >= exploration && start+Slot(epoch)*leaderEpochSize <= index {
		base.FollowingLeaderOrder = order(epoch + 1)
	}
	root, err := publish(core, CheckpointSeal{ConfigID: base.ConfigID, Index: index, PrefixHash: prefix, StateHash: prefix, NextLeaderOrder: base.NextLeaderOrder, FollowingLeaderOrder: base.FollowingLeaderOrder})
	if err != nil {
		return err
	}
	if root == ([32]byte{}) || cfg.WAL.Bytes() != 0 {
		return fmt.Errorf("invalid mode import root or changed WAL")
	}
	base.RecoveryRoot = root
	payload, err := json.Marshal(base)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return cfg.WAL.Compact(qlog.Entry{Slot: uint64(index), Hash: root, Type: qlog.EntryCheckpoint, Payload: payload}, nil)
}
