package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// A fixed disk voter certifies the history, not the physical layout of SQLite
// pages. Its private descriptor binds the file digests to that history and WAL.
func (n *Node) diskSeal(index quepaxa.Slot) (quepaxa.CheckpointSeal, error) {
	prefix, ok := n.core.PrefixHash(index)
	if !ok || index == 0 {
		return quepaxa.CheckpointSeal{}, fmt.Errorf("disk checkpoint prefix %d unavailable", index)
	}
	order, following, err := n.core.CheckpointLeaderOrders(index)
	if err != nil {
		return quepaxa.CheckpointSeal{}, err
	}
	seal := quepaxa.CheckpointSeal{ConfigID: n.core.ConfigIDForSlot(index + 1), Index: index, PrefixHash: prefix, StateHash: prefix, NextLeaderOrder: order, FollowingLeaderOrder: following, GenerationAnchorHash: n.core.GenerationAnchorHash()}
	return n.bindDiskSeal(seal)
}

func (n *Node) bindDiskSeal(seal quepaxa.CheckpointSeal) (quepaxa.CheckpointSeal, error) {
	seal.RootHash = [32]byte{}
	encoded, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		return seal, err
	}
	seal.RootHash = sha256.Sum256(fmt.Appendf(nil, "disk-cut/v1:%q:%s", n.config.ClusterID, encoded))
	return seal, nil
}

func (n *Node) diskStore(seal quepaxa.CheckpointSeal) localCheckpointIdentity {
	digest := hex.EncodeToString(seal.RootHash[:])
	return localCheckpointIdentity{policy: localStorePolicy{Version: localCheckpointVersion, StoreUUID: n.core.WALIdentity(), ConfigDigest: digest}, configDigest: digest, rootDir: filepath.Join(n.config.DataDir, "disk-cut-"+digest)}
}

var errNoDiskSnapshot = errors.New("missing disk checkpoint snapshot")

func (n *Node) diskFiles(seal quepaxa.CheckpointSeal) ([]materializer.CheckpointFile, error) {
	store := n.diskStore(seal)
	entries, err := os.ReadDir(store.rootDir)
	if os.IsNotExist(err) {
		return nil, errNoDiskSnapshot
	}
	if err != nil {
		return nil, err
	}
	var name string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".capture-") && e.IsDir() {
			continue
		}
		if !e.IsDir() || name != "" || len(e.Name()) != 64 {
			return nil, fmt.Errorf("ambiguous disk checkpoint %d", seal.Index)
		}
		name = e.Name()
	}
	if name == "" {
		return nil, errNoDiskSnapshot
	}
	hash, err := hex.DecodeString(name)
	if err != nil {
		return nil, err
	}
	_, files, err := store.OpenExpected(quepaxa.LocalCheckpointRoot{RootHash: [32]byte(hash), Index: seal.Index, ConfigID: seal.ConfigID, PrefixHash: seal.PrefixHash})
	return files, err
}

func (n *Node) validateDiskCheckpoint(ctx context.Context, seal quepaxa.CheckpointSeal) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Only RestoreCheckpointBase can validate a cut ahead of our own
	// history. In that case it checks the quorum certificate, fixed
	// configuration and both leader orders before invoking this validator.
	if seal.Index > n.core.Tip() {
		if err := n.validateIncomingDiskSeal(seal); err != nil {
			return err
		}
		_, err := n.diskFiles(seal)
		return err
	}
	expected, err := n.diskSeal(seal.Index)
	if err != nil {
		return err
	}
	a, err := quepaxa.EncodeCheckpointSeal(expected)
	if err != nil {
		return err
	}
	b, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil || !bytes.Equal(a, b) {
		return fmt.Errorf("disk checkpoint does not match certified history")
	}
	_, err = n.diskFiles(seal)
	return err
}

func (n *Node) restoreDiskBase(ctx context.Context, m *materializer.Materializer) error {
	index, root, ok := n.core.RecoveryRoot()
	if !ok {
		if n.core.CompactionFloor() != 0 {
			return fmt.Errorf("disk WAL floor has no recovery root")
		}
		return nil
	}
	seal, err := n.diskSeal(index)
	if err != nil {
		return err
	}
	if seal.RootHash != root {
		return fmt.Errorf("disk checkpoint root does not match WAL floor")
	}
	files, err := n.diskFiles(seal)
	if err != nil {
		return err
	}
	// A current SQLite tip alone cannot prove that Graph survived the crash.
	// Install the pair before normal certified suffix replay, even on restart.
	if err := m.RestoreCheckpoint(ctx, files); err != nil {
		return err
	}
	if m.Tip() != uint64(index) {
		return fmt.Errorf("restored disk checkpoint has wrong tip")
	}
	return nil
}

func (n *Node) recoverDiskCheckpoint(ctx context.Context) error {
	if quepaxa.Slot(n.material.Tip()) > n.core.Tip() {
		return fmt.Errorf("disk materializer is ahead of certified history")
	}
	if err := n.restoreDiskBase(ctx, n.material); err != nil {
		return err
	}
	if index, root, ok := n.core.LatestPreparedCheckpoint(); ok && index > n.core.CompactionFloor() {
		seal, err := n.diskSeal(index)
		if err != nil {
			return err
		}
		if seal.RootHash != root {
			return fmt.Errorf("prepared disk checkpoint has wrong root")
		}
		if _, err = n.diskFiles(seal); err != nil {
			return err
		}
	}
	if n.core.CompactionFloor() != 0 {
		n.collectOldDiskCuts()
	}
	return nil
}

// A crash can leave a published directory behind before its prepare marker
// or after WAL replacement. Only fully verified roots strictly below the
// durable floor can be retired. Unknown and in-progress directories stay.
func (n *Node) collectOldDiskCuts() {
	floor, current, _ := n.core.RecoveryRoot()
	entries, err := os.ReadDir(n.config.DataDir)
	if err != nil {
		log.Printf("disk checkpoint cleanup deferred: %v", err)
		return
	}
	for _, e := range entries {
		name, ok := strings.CutPrefix(e.Name(), "disk-cut-")
		if !ok || !e.IsDir() || len(name) != 64 {
			continue
		}
		root, err := hex.DecodeString(name)
		if err != nil || [32]byte(root) == current {
			continue
		}
		store := n.diskStore(quepaxa.CheckpointSeal{RootHash: [32]byte(root)})
		if filepath.Base(store.rootDir) != e.Name() {
			continue
		}
		children, err := os.ReadDir(store.rootDir)
		if err != nil || len(children) != 1 || !children[0].IsDir() {
			continue
		}
		hash, err := hex.DecodeString(children[0].Name())
		if err != nil || len(hash) != 32 {
			continue
		}
		d, _, err := store.OpenRoot([32]byte(hash))
		if err != nil || d.Slot >= uint64(floor) {
			continue
		}
		if err := os.RemoveAll(store.rootDir); err != nil {
			log.Printf("disk checkpoint cleanup deferred: %v", err)
		}
	}
}

func (n *Node) snapshotDiskCut(ctx context.Context, seal quepaxa.CheckpointSeal) error {
	store := n.diskStore(seal)
	capture := func(m *materializer.Materializer) (bool, error) {
		files, tip, release, err := m.CheckpointFilesAt(ctx)
		if err != nil {
			return false, err
		}
		defer release()
		if tip != uint64(seal.Index) {
			return false, nil
		}
		_, err = store.publishSnapshot(ctx, files, tip, seal.PrefixHash, seal.ConfigID)
		return true, err
	}
	if n.material.Tip() == uint64(seal.Index) {
		if done, err := capture(n.material); done || err != nil {
			return err
		}
	}
	// Traffic can advance a replica beyond the requested cut. Never roll back
	// its live state; replay the durable suffix into an isolated materializer.
	dir, err := os.MkdirTemp(n.config.DataDir, ".disk-replay-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	m, err := n.openMaterializer(filepath.Join(dir, "sqlite.db"), 1)
	if err != nil {
		return err
	}
	defer m.Close()
	if err := n.restoreDiskBase(ctx, m); err != nil {
		return err
	}
	replay := Node{core: n.core, material: m}
	if err := replay.replayLocalDecisionsThrough(ctx, seal.Index); err != nil {
		return err
	}
	done, err := capture(m)
	if err == nil && !done {
		return fmt.Errorf("disk checkpoint replay missed exact cut")
	}
	return err
}

func (n *Node) prepareDiskCheckpoint(ctx context.Context, sender quepaxa.NodeID, seal quepaxa.CheckpointSeal) error {
	if !n.Ready() {
		return fmt.Errorf("disk checkpoint requires ready voter")
	}
	n.compactionMu.Lock()
	defer n.compactionMu.Unlock()
	cluster := n.core.CurrentCluster()
	if _, ok := cluster.MemberSet()[sender]; !ok {
		return fmt.Errorf("disk checkpoint sender is not a voter")
	}
	if n.core.CompactionFloor() == seal.Index {
		return n.confirmDiskCut(ctx, seal)
	}
	err := n.validateDiskCheckpoint(ctx, seal)
	if errors.Is(err, errNoDiskSnapshot) {
		prepared, _, _ := n.core.LatestPreparedCheckpoint()
		if seal.Index <= max(prepared, n.core.CompactionFloor()) {
			return err
		}
		if err := n.core.EnsureDurableThrough(ctx, seal.Index); err != nil {
			return err
		}
		if err := n.snapshotDiskCut(ctx, seal); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	// Also sync reused directories after an interrupted rename or sync error.
	if err := syncLocalDir(n.diskStore(seal).rootDir); err != nil {
		return err
	}
	if err := syncLocalDir(n.config.DataDir); err != nil {
		return err
	}
	if err := n.core.PrepareCheckpoint(ctx, seal); err != nil {
		return err
	}
	// PrepareCheckpoint can short-circuit on a durable or pending marker.
	return n.validateDiskCheckpoint(ctx, seal)
}

func (n *Node) confirmDiskCut(ctx context.Context, seal quepaxa.CheckpointSeal) error {
	floor, root, _ := n.core.RecoveryRoot()
	if floor != seal.Index || root != seal.RootHash {
		if err := n.core.RequirePreparedCheckpoint(seal); err != nil {
			return err
		}
	}
	return n.validateDiskCheckpoint(ctx, seal)
}

func (n *Node) runDiskCheckpoints(ctx context.Context) {
	defer n.wg.Done()
	interval := n.config.CheckpointInterval
	if interval <= 0 {
		interval = 15 * time.Minute
	}
	tail := n.config.CheckpointTailBytes
	if tail <= 0 {
		tail = 512 << 20
	}
	tail = min(tail, n.wal.Capacity().Limit/2)
	// Stagger initiation in roster order. This is only a contention hint:
	// no one voter must be alive for the remaining majority to progress.
	var rank int
	for _, member := range n.core.CurrentCluster().Members {
		if member.ID < n.core.NodeID() {
			rank++
		}
	}
	tick := time.NewTicker(max(100*time.Millisecond, min(interval, time.Second)) + time.Duration(rank)*50*time.Millisecond)
	defer tick.Stop()
	last := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if !n.Ready() {
				continue
			}
			due := time.Since(last) >= interval || n.wal.Bytes() >= tail
			attempt, cancel := context.WithTimeout(ctx, time.Minute)
			err := n.advanceDiskCheckpoint(attempt, due)
			cancel()
			if err != nil && ctx.Err() == nil {
				log.Printf("disk checkpoint deferred: %v", err)
			} else if due {
				last = time.Now()
			}
		}
	}
}

func (n *Node) advanceDiskCheckpoint(ctx context.Context, due bool) error {
	latest, ok, err := n.core.LatestCheckpointSeal()
	if err != nil {
		return err
	}
	floor := n.core.CompactionFloor()
	prepared, _, _ := n.core.LatestPreparedCheckpoint()
	if ok && latest.Index > floor && latest.Index >= prepared {
		if err := n.core.EnsureDurableThrough(ctx, latest.DecisionSlot); err != nil {
			return err
		}
		if n.material.Tip() < uint64(latest.Index) {
			return nil
		}
		// A voter may learn a certified seal without having voted for it.
		// Rebuild its own exact snapshot before truncating anything.
		if err := n.prepareDiskCheckpoint(ctx, n.core.NodeID(), latest.CheckpointSeal); err != nil {
			return err
		}
		n.compactionMu.Lock()
		defer n.compactionMu.Unlock()
		if err := n.confirmDiskCut(ctx, latest.CheckpointSeal); err != nil {
			return err
		}
		if err := n.core.CompactThrough(latest.Index, latest.RootHash); err != nil {
			return err
		}
		n.collectOldDiskCuts()
		return nil
	}
	cut := prepared
	if cut <= floor {
		if !due || n.material.StateTip() <= uint64(floor) {
			return nil
		}
		cut = quepaxa.Slot(n.material.Tip())
	}
	seal, err := n.diskSeal(cut)
	if err != nil {
		return err
	}
	if err := n.prepareDiskCheckpoint(ctx, n.core.NodeID(), seal); err != nil {
		return err
	}
	if err := n.transport.PrepareCheckpointQuorum(ctx, seal); err != nil {
		return err
	}
	// Concurrent initiators are allowed; a newly learned seal already
	// authorizes the next pass, so avoid an unnecessary extra proposal.
	if latest, ok, err := n.core.LatestCheckpointSeal(); err != nil || ok && latest.Index >= cut {
		return err
	}
	if err := n.core.RequirePreparedCheckpoint(seal); err != nil {
		return err
	}
	value, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		return err
	}
	if _, _, err := n.core.Propose(ctx, value); err != nil {
		return err
	}
	return n.replayLocalDecisions(ctx)
}
