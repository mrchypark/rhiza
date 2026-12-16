package node

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// InstallModeCheckpoint installs an already verified SQL+Graph cut in an
// offline staging directory. Files must carry trusted lengths and SHA-256
// digests. Local needs an empty directory; fixed disk HA
// needs a fresh PreparePersistentVoter directory for each voter. Never start
// any voter until all installations succeed. Discard failed staging targets.
// Local certifies its own checkpoint after the imported floor, consuming
// a new target decision so a subsequent Open can initialize fresh backup.
func InstallModeCheckpoint(ctx context.Context, c *types.ExecutionConfig, files []materializer.CheckpointFile, tip uint64, prefix [32]byte) (err error) {
	if err = ctx.Err(); err != nil {
		return err
	}
	if c == nil || c.DataDir == "" || c.NodeID == "" || c.Learner != nil || c.EnableReconfiguration || c.MaxWALBytes < 0 || len(files) != 2 || tip == 0 || prefix == ([32]byte{}) {
		return fmt.Errorf("invalid mode checkpoint target or cut")
	}
	if enabled, e := validateObjectStoreConfig(c); e != nil || enabled || c.ObjStoreArchiveCompression || c.ObjStoreAzureConnectionString != "" || c.ObjStoreDurability != "" && c.ObjStoreDurability != types.ObjectStoreDurabilityAsync {
		return fmt.Errorf("mode checkpoint requires disk-only storage")
	}
	if err = validateReadAdmissionConfig(c); err != nil {
		return err
	}
	if _, err = materializer.ValidateLocalGraphNodePropertyIndexes(c.LocalGraphNodePropertyIndexes); err != nil {
		return err
	}
	info, err := os.Lstat(c.DataDir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("mode checkpoint requires a real directory")
	}
	entries, err := os.ReadDir(c.DataDir)
	if err != nil {
		return err
	}
	dir := filepath.Join(c.DataDir, "qlog")
	if c.Local {
		if len(entries) != 0 || len(c.Members) != 0 || c.BindAddr != "" || c.PeerAddr != "" || c.PeerToken != "" || c.AdminToken != "" {
			return fmt.Errorf("Local import requires an empty standalone target")
		}
		if err = os.Mkdir(dir, 0700); err != nil {
			return err
		}
	} else {
		if len(entries) != 1 || entries[0].Name() != "qlog" || !entries[0].IsDir() || c.PeerToken == "" || c.PeerToken == c.AdminToken {
			return fmt.Errorf("HA import requires a prepared voter and peer credentials")
		}
		if err = validatePersistentRoster(c); err != nil {
			return err
		}
		for _, m := range c.Members {
			if m.PublicKey == (quepaxa.PublicKey{}) || m.ID == c.NodeID && m.PublicKey != quepaxa.PublicKey(network.PeerPublicKey(c.ClusterID, c.NodeID, c.PeerToken)) {
				return fmt.Errorf("invalid HA import peer key")
			}
		}
	}
	clean, lock, err := qlog.Acquire(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, lock.Release()) }()
	if !clean {
		return fmt.Errorf("mode import requires clean staging")
	}
	var store localCheckpointIdentity
	var local localVoterState
	if c.Local {
		store, err = openLocalCheckpointIdentity(c)
	} else {
		local, err = loadVoterIdentity(c)
		if err == nil && (local.identity == nil || !sameVoterIdentity(*local.identity, voterIdentity{Version: voterIdentityVersion, Node: string(c.NodeID), Nonce: string(c.NodeID)})) {
			return fmt.Errorf("HA import requires an unregistered prepared voter")
		}
	}
	if err != nil {
		return err
	}
	wal, err := qlog.Open(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, wal.Close()) }()
	limit := c.MaxWALBytes
	if limit == 0 {
		limit = 4 << 30
	}
	if err = wal.SetMaxBytes(limit); err != nil {
		return err
	}
	n := New(c)
	cfg := quepaxa.Config{NodeID: c.NodeID, Cluster: *n.loadClusterConfig(), WAL: wal, LocalMode: c.Local, ProtectDiskWAL: !c.Local}
	if c.Local {
		var nonce [32]byte
		if _, err = rand.Read(nonce[:]); err != nil {
			return err
		}
		if err = wal.BindIdentity(nonce[:]); err != nil {
			return err
		}
		// As in stageLocalBackupImport, the Local restore journal requires
		// an original SQL+Graph pair even for an empty staging directory.
		empty, openErr := materializer.Open(filepath.Join(c.DataDir, "sqlite.db"), 1)
		if openErr != nil {
			return openErr
		}
		if err = empty.Close(); err != nil {
			return err
		}
	} else {
		transport, e := network.NewTransportForPolicy(c.ClusterID, c.NodeID, &cfg.Cluster, c.PeerToken, n.materializationPolicy())
		if e != nil {
			return e
		}
		defer func() { err = errors.Join(err, transport.Close()) }()
		cfg.Transport = transport
	}
	err = quepaxa.InstallModeBase(ctx, cfg, quepaxa.Slot(tip), prefix, func(core *quepaxa.Core, seal quepaxa.CheckpointSeal) ([32]byte, error) {
		if !c.Local {
			n.core = core
			bound, e := n.bindDiskSeal(seal)
			if e != nil {
				return [32]byte{}, e
			}
			seal = bound
			store = n.diskStore(seal)
		}
		descriptor, e := store.Publish(ctx, files, tip, prefix, seal.ConfigID)
		if e != nil {
			return [32]byte{}, e
		}
		// Publish guarantees two distinct roles. Compare the bytes actually
		// staged, not a second read of the caller's potentially changed paths.
		for _, expected := range files {
			for _, got := range descriptor.Files {
				if got.Role == string(expected.Role) && (got.Length != expected.ExpectedLength || got.SHA256 != expected.ExpectedSHA256) {
					return [32]byte{}, fmt.Errorf("imported %s differs from verified checkpoint", got.Role)
				}
			}
		}
		if c.Local {
			return mustLocalHash(descriptor.RootHash), nil
		}
		return seal.RootHash, bindPersistentRoster(c, wal, local)
	})
	if err != nil || !c.Local {
		return err
	}
	return certifyImportedLocalBase(ctx, cfg, store)
}

func certifyImportedLocalBase(ctx context.Context, cfg quepaxa.Config, store localCheckpointIdentity) error {
	// Reconstruct the Core from the compacted WAL while still holding its
	// exclusive staging lock. Neither a source seal nor its proof is portable.
	core, err := quepaxa.New(cfg)
	if err != nil {
		return err
	}
	index, root, ok := core.RecoveryRoot()
	prefix, present := core.PrefixHash(index)
	if !ok || !present || index != core.Tip() {
		return fmt.Errorf("imported Local WAL has no exact base")
	}
	desc, _, err := store.OpenExpected(quepaxa.LocalCheckpointRoot{RootHash: root, Index: index, PrefixHash: prefix, ConfigID: cfg.Cluster.ConfigID})
	if err != nil {
		return err
	}
	seal, err := sealFromLocalDescriptor(core, desc)
	if err != nil {
		return err
	}
	core.SetCheckpointValidator(func(ctx context.Context, s quepaxa.CheckpointSeal) error {
		_, _, err := store.OpenExpected(quepaxa.LocalCheckpointRoot{RootHash: s.RootHash, Index: s.Index, PrefixHash: s.PrefixHash, StateHash: s.StateHash, ConfigID: s.ConfigID})
		return err
	})
	if err := core.PrepareCheckpoint(ctx, seal); err != nil {
		return err
	}
	value, err := quepaxa.EncodeCheckpointSeal(seal)
	if err != nil {
		return err
	}
	slot, _, err := core.Propose(ctx, value)
	if err != nil {
		return err
	}
	if decision, ok := core.RecoverySealDecision(); !ok || decision.Slot != slot {
		return fmt.Errorf("imported Local checkpoint has no durable seal")
	}
	return nil
}
