package node

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

// PrepareManagedRecoverySource registers the independently pinned target of
// a sealed fork, never an arbitrary existing namespace. Only the owner of a
// still-unused deployment assignment may create its immutable registrations.
func (n *Node) PrepareManagedRecoverySource(ctx context.Context, i ManagedStartupIdentity, pin [32]byte, unused bool) (resultErr error) {
	if pin == ([32]byte{}) || i.Fresh || !isManagedAppendOnlyProtocol(i.ApplicationProtocol) ||
		(n.config.ObjStoreDurability != types.ObjectStoreDurabilityBeforeAck && n.config.ObjStoreDurability != types.ObjectStoreDurabilityAsync) || n.config.Learner != nil {
		return fmt.Errorf("invalid managed recovery source")
	}
	birth, prefix, err := n.managedSQLScope(i)
	if err != nil {
		return err
	}
	bucket, err := n.managedSQLBucket(ctx)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, bucket.Close()) }()
	policy, _, err := types.ManagedApplicationPolicy(i.ApplicationProtocol)
	if err != nil {
		return err
	}
	var validate func([]byte) error
	if policy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		validate = types.ValidateManagedGraphExecutionPolicy
	}
	archive, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, prefix, 1, validate)
	if err != nil {
		return err
	}
	defer archive.Close()
	if err := archive.CheckUnsealed(ctx); err != nil {
		return err
	}
	want := recovery.NewMembershipRecord(string(n.config.ClusterID), n.config.Members, string(n.config.ObjStoreDurability))
	want.ArchiveCodec = archiveCodec(n.config)
	anchor, err := recovery.VerifyGenerationAnchorForPolicy(ctx, bucket, prefix, want, pin, policy, n.config.LocalGraphNodePropertyIndexes...)
	if err != nil {
		return err
	}
	if anchor.ApplicationProtocol != i.ApplicationProtocol || anchor.Reconfiguration != n.config.EnableReconfiguration {
		return fmt.Errorf("managed recovery profile differs from fork")
	}
	if unused && uint64(archive.Tip()) != anchor.SourceTip {
		return fmt.Errorf("unused managed recovery target advanced beyond the authorized cut")
	}
	membership, err := json.Marshal(want)
	if err != nil {
		return err
	}
	for _, record := range []struct {
		name string
		data []byte
	}{{"managed-sql-initialization.json", birth}, {"membership.json", membership}} {
		key := path.Join(prefix, "voters", record.name)
		got, err := readVoterRegistration(ctx, bucket, key)
		if err != nil {
			return err
		}
		if got == nil && !unused {
			return fmt.Errorf("missing managed recovery registration: %s", record.name)
		}
		if err := matchVoterRegistration(ctx, bucket, key, record.data, got); err != nil {
			return err
		}
	}
	return nil
}

// VerifyManagedRecoveryCut checks the exact initial restored position before
// the Host consumes the new assignment. It does not grant write admission.
func (n *Node) VerifyManagedRecoveryCut(ctx context.Context) error {
	_, ctx, release, err := n.borrowInternalApplication(ctx)
	if err != nil {
		return err
	}
	defer release()
	b := n.managedStartup.recoveryBase
	if b.Index == 0 || b.AnchorHash == ([32]byte{}) || n.core.GenerationAnchorHash() != b.AnchorHash ||
		n.core.Tip() != b.Index || n.material.Tip() != uint64(b.Index) || n.core.RecorderTip() > b.Index {
		return fmt.Errorf("target state differs from the recovery cut")
	}
	if err := n.checkManagedGeneration(ctx, b.Index); err != nil {
		return err
	}
	if n.archive.Tip() != b.Index {
		return fmt.Errorf("target archive advanced before initial admission")
	}
	return nil
}

// installGenerationAnchor runs before peer listeners. A generation anchor is
// an explicit administrative trust transition, never an invented certificate.
func (n *Node) installGenerationAnchor(guard *startupRecoveryGuard) (*checkpoint.Checkpoint, error) {
	snapshot := guard.Snapshot()
	local := n.core.GenerationAnchorHash()
	managed := n.managedStartup != nil && n.managedStartup.RecoveryAnchorHash != ([32]byte{})
	var hash [32]byte
	var anchored bool
	if managed {
		// The append-only namespace has no mutable GC pin or legacy snapshot.
		if n.archive == nil || n.checkpoints == nil {
			return nil, fmt.Errorf("managed generation requires shared recovery storage")
		}
		if err := n.archive.CheckUnsealed(guard.Context()); err != nil {
			return nil, err
		}
		hash, anchored = n.archive.GenerationAnchor()
		if !anchored || hash != n.managedStartup.RecoveryAnchorHash {
			return nil, fmt.Errorf("managed generation pin differs from archive lineage")
		}
	} else if snapshot == nil {
		if local != ([32]byte{}) {
			return nil, fmt.Errorf("anchored WAL requires its shared generation evidence")
		}
		return nil, nil
	} else {
		hash, anchored = snapshot.GenerationAnchor()
	}
	if !anchored {
		if local != ([32]byte{}) {
			return nil, fmt.Errorf("archive lost the WAL generation anchor")
		}
		return nil, nil
	}
	if local != ([32]byte{}) && local != hash {
		return nil, fmt.Errorf("archive and WAL generation anchors differ")
	}
	prefix := path.Join(n.config.ObjStorePrefix, string(n.config.ClusterID))
	want := recovery.NewMembershipRecord(string(n.config.ClusterID), n.config.Members, string(n.config.ObjStoreDurability))
	want.ArchiveCodec = archiveCodec(n.config)
	anchor, err := recovery.VerifyGenerationAnchorForPolicy(guard.Context(), n.bucket, prefix, want, hash, n.materializationPolicy(), n.config.LocalGraphNodePropertyIndexes...)
	if err != nil {
		return nil, err
	}
	if managed && (anchor.ApplicationProtocol != n.managedApplicationProtocol() || anchor.Reconfiguration != n.config.EnableReconfiguration) {
		return nil, fmt.Errorf("managed recovery profile changed")
	}
	var rootHash, stateHash, prefixHash [32]byte
	for _, item := range []struct {
		value string
		hash  *[32]byte
	}{{anchor.Checkpoint.RootHash, &rootHash}, {anchor.Checkpoint.StateHash, &stateHash}, {anchor.SourcePrefixHash, &prefixHash}} {
		decoded, err := hex.DecodeString(item.value)
		if err != nil || len(decoded) != 32 {
			return nil, fmt.Errorf("invalid generation hash")
		}
		copy(item.hash[:], decoded)
	}
	var root *checkpoint.Checkpoint
	var seal quepaxa.CheckpointSeal
	var regular bool
	if managed {
		if _, _, replaced := n.archive.RecoveryBase(); replaced {
			return nil, fmt.Errorf("managed archive no longer retains the exact source base")
		}
	} else {
		seal, _, regular = snapshot.RecoveryBase()
	}
	if regular {
		if seal.GenerationAnchorHash != hash || uint64(seal.Index) < anchor.SourceTip {
			return nil, fmt.Errorf("checkpoint has inconsistent generation lineage")
		}
	} else {
		root, err = n.checkpoints.OpenRoot(guard.Context(), anchor.Checkpoint.Index, rootHash)
		if err != nil {
			return nil, err
		}
		if err := n.checkpoints.Verify(guard.Context(), root.Index, rootHash, stateHash); err != nil {
			return nil, err
		}
		if managed {
			graph := n.materializationPolicy() == sqlpolicy.ManagedGraphRequestMaterializationPolicy
			if root.SQLExecutionPolicy != int(n.materializationPolicy()) || root.Index != anchor.SourceTip ||
				(graph && (len(root.Files) != 2 || root.Files[1].Role != checkpoint.RoleGraphData)) ||
				(!graph && len(root.Files) != 1) || root.Files[0].Role != checkpoint.RoleSQLite {
				return nil, fmt.Errorf("managed recovery checkpoint differs from application profile")
			}
			if graph {
				n.managedStartup.graphBaseState = stateHash
			}
		}
	}
	if local == ([32]byte{}) || managed {
		base := quepaxa.FencedGenerationBase{ConfigID: 1, Index: quepaxa.Slot(anchor.SourceTip), PrefixHash: prefixHash, RootHash: rootHash, AnchorHash: hash}
		if err := n.core.InstallFencedGenerationBase(guard.Context(), base); err != nil {
			return nil, err
		}
		if managed {
			n.managedStartup.recoveryBase = base
		}
	}
	return root, nil
}
