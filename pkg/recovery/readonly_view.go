package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/scratchdir"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

const maxReadOnlyDecisions = 1 << 20
const maxReadOnlyPayloadBytes = 256 << 20

// ReadOnlyView is verified candidate data, not an activation or retention proof.
// The source must remain append-only for the lifetime of the view.
type ReadOnlyView struct {
	graphIndexes         []types.GraphNodePropertyIndex
	headHash, prefixHash [32]byte
	headBytes            []byte
	baseSeal             []byte
	baseDecision         []byte
	base, tip            quepaxa.Slot
	decisions            []quepaxa.DecidedValue
	payloadBytes         int
	checkpointManager    *checkpoint.Manager
	root                 *checkpoint.Checkpoint
	verified             bool
	current, frozen      quepaxa.Cluster
	expectedPolicy       sqlpolicy.MaterializationPolicy
	idempotencyWindow    uint64
	applicationProtocol  string
	graphLocator         *checkpoint.ManagedGraphLocator
	fencedBase           *quepaxa.FencedGenerationBase
}

// OpenReadOnlyView captures one stable head and verifies its complete suffix.
func OpenReadOnlyView(ctx context.Context, bucket objstore.Bucket, prefix string, configID uint, bootstrap quepaxa.Cluster) (result *ReadOnlyView, resultErr error) {
	return OpenReadOnlyViewForPolicy(ctx, bucket, prefix, configID, bootstrap, sqlpolicy.LegacyMaterializationPolicy, types.DefaultIdempotencyWindowSlots)
}

func OpenReadOnlyViewForPolicy(ctx context.Context, bucket objstore.Bucket, prefix string, configID uint, bootstrap quepaxa.Cluster, expected sqlpolicy.MaterializationPolicy, window uint64) (*ReadOnlyView, error) {
	return openReadOnlyView(ctx, bucket, prefix, configID, bootstrap, expected, window, nil, nil, "", true, nil)
}

// The membership mode is trusted startup configuration, never inferred from a
// locator, seal, or checkpoint payload. Protocol-free legacy APIs are unchanged.
func OpenReadOnlyViewForPolicyWithReconfiguration(ctx context.Context, bucket objstore.Bucket, prefix string, configID uint, bootstrap quepaxa.Cluster, expected sqlpolicy.MaterializationPolicy, window uint64, reconfiguration bool) (*ReadOnlyView, error) {
	return openReadOnlyView(ctx, bucket, prefix, configID, bootstrap, expected, window, nil, &reconfiguration, "", true, nil)
}

// OpenReadOnlyViewForApplicationProtocol verifies final append-only profiles
// using the protocol selected by trusted startup configuration. Legacy and
// policy-8 callers keep their existing entrypoints and byte-for-byte behavior.
func OpenReadOnlyViewForApplicationProtocol(ctx context.Context, bucket objstore.Bucket, prefix string, configID uint, bootstrap quepaxa.Cluster, expected sqlpolicy.MaterializationPolicy, window uint64, applicationProtocol string, reconfiguration bool, indexes ...types.GraphNodePropertyIndex) (*ReadOnlyView, error) {
	if err := validateReadOnlyProfile(expected, window, applicationProtocol); err != nil {
		return nil, err
	}
	return openReadOnlyView(ctx, bucket, prefix, configID, bootstrap, expected, window, nil, &reconfiguration, applicationProtocol, true, nil, indexes...)
}

// OpenReadOnlyViewAtHead verifies the captured head and its immutable source
// objects, independently of subsequent changes to the live HEAD. The caller
// must establish the captured head's provenance and source binding separately.
func OpenReadOnlyViewAtHead(ctx context.Context, bucket objstore.Bucket, prefix string, configID uint, bootstrap quepaxa.Cluster, capturedHead []byte) (*ReadOnlyView, error) {
	return OpenReadOnlyViewAtHeadForPolicy(ctx, bucket, prefix, configID, bootstrap, capturedHead, sqlpolicy.LegacyMaterializationPolicy, types.DefaultIdempotencyWindowSlots)
}

func OpenReadOnlyViewAtHeadForPolicy(ctx context.Context, bucket objstore.Bucket, prefix string, configID uint, bootstrap quepaxa.Cluster, capturedHead []byte, expected sqlpolicy.MaterializationPolicy, window uint64) (*ReadOnlyView, error) {
	return openReadOnlyViewAtHeadForPolicy(ctx, bucket, prefix, configID, bootstrap, capturedHead, expected, window, nil, nil, "")
}

func OpenReadOnlyViewAtHeadForPolicyWithReconfiguration(ctx context.Context, bucket objstore.Bucket, prefix string, configID uint, bootstrap quepaxa.Cluster, capturedHead []byte, expected sqlpolicy.MaterializationPolicy, window uint64, reconfiguration bool) (*ReadOnlyView, error) {
	return openReadOnlyViewAtHeadForPolicy(ctx, bucket, prefix, configID, bootstrap, capturedHead, expected, window, nil, &reconfiguration, "")
}

// OpenReadOnlyViewAtHeadForApplicationProtocol revalidates an immutable
// captured HEAD against the caller's trusted final application protocol.
func OpenReadOnlyViewAtHeadForApplicationProtocol(ctx context.Context, bucket objstore.Bucket, prefix string, configID uint, bootstrap quepaxa.Cluster, capturedHead []byte, expected sqlpolicy.MaterializationPolicy, window uint64, applicationProtocol string, reconfiguration bool, indexes ...types.GraphNodePropertyIndex) (*ReadOnlyView, error) {
	if err := validateReadOnlyProfile(expected, window, applicationProtocol); err != nil {
		return nil, err
	}
	return openReadOnlyViewAtHeadForPolicy(ctx, bucket, prefix, configID, bootstrap, capturedHead, expected, window, nil, &reconfiguration, applicationProtocol, indexes...)
}

func openReadOnlyViewAtHeadForPolicy(ctx context.Context, bucket objstore.Bucket, prefix string, configID uint, bootstrap quepaxa.Cluster, capturedHead []byte, expected sqlpolicy.MaterializationPolicy, window uint64, selected *checkpoint.ManagedGraphLocator, trustedReconfiguration *bool, applicationProtocol string, indexes ...types.GraphNodePropertyIndex) (*ReadOnlyView, error) {
	if err := validateReadOnlyProfile(expected, window, applicationProtocol); err != nil {
		return nil, err
	}
	if bucket == nil || len(capturedHead) == 0 || len(capturedHead) > maxInlineHeadSize {
		return nil, fmt.Errorf("invalid captured archive head")
	}
	// Discovery is bounded by capturedHead.Tip. A later CURRENT cannot move the
	// selected base, while an older verified QCKP may still bound replay.
	discoverLocator := expected == sqlpolicy.ManagedRequestMaterializationPolicy || expected == sqlpolicy.ManagedGraphRequestMaterializationPolicy
	return openReadOnlyView(ctx, &capturedHeadBucket{Bucket: bucket, name: path.Join(prefix, "archive/head.bin"), head: bytes.Clone(capturedHead)}, prefix, configID, bootstrap, expected, window, selected, trustedReconfiguration, applicationProtocol, discoverLocator, nil, indexes...)
}

// Only the mutable HEAD is substituted. Every immutable object is fetched from
// the actual source and validated by the ordinary archive verifier.
type capturedHeadBucket struct {
	objstore.Bucket
	name string
	head []byte
}

func (b *capturedHeadBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	if name != b.name {
		return b.Bucket.Attributes(ctx, name)
	}
	if err := ctx.Err(); err != nil {
		return objstore.ObjectAttributes{}, err
	}
	return objstore.ObjectAttributes{Size: int64(len(b.head)), Version: &objstore.ObjectVersion{Type: objstore.ETag, Value: fmt.Sprintf("%x", sha256.Sum256(b.head))}}, nil
}

func (b *capturedHeadBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	if name != b.name {
		return b.Bucket.Get(ctx, name)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(b.head)), nil
}

func openReadOnlyView(ctx context.Context, bucket objstore.Bucket, prefix string, configID uint, bootstrap quepaxa.Cluster, expectedPolicy sqlpolicy.MaterializationPolicy, window uint64, selected *checkpoint.ManagedGraphLocator, trustedReconfiguration *bool, applicationProtocol string, discoverLocator bool, standby *ManagedStandby, indexes ...types.GraphNodePropertyIndex) (result *ReadOnlyView, resultErr error) {
	if err := types.ValidateManagedGraphIndexes(applicationProtocol, indexes); err != nil {
		return nil, err
	}
	if err := validateReadOnlyProfile(expectedPolicy, window, applicationProtocol); err != nil {
		return nil, err
	}
	appendOnlyPolicy := expectedPolicy == sqlpolicy.ManagedRequestMaterializationPolicy || expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy
	if appendOnlyPolicy && trustedReconfiguration == nil {
		return nil, fmt.Errorf("managed append-only reader requires explicit trusted membership mode")
	}
	if bucket == nil || len(bootstrap.Members) == 0 {
		return nil, fmt.Errorf("read-only view requires a bucket and trusted bootstrap")
	}
	m := NewManager(bucket, prefix, configID)
	// A read-only verifier does not require write capabilities. Bind the same
	// trusted validator before loadHead decodes any archive payload.
	if expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		m.validateValue = types.ValidateManagedGraphExecutionPolicy
	}
	defer func() {
		if standby == nil || result == nil {
			m.Close()
		}
	}()
	if err := m.loadHead(ctx, make(map[extentObject]Extent), true); err != nil {
		return nil, err
	}
	head := m.head
	encoded, err := encodeHead(head)
	if err != nil {
		return nil, err
	}
	v := &ReadOnlyView{headHash: sha256.Sum256(encoded), headBytes: encoded, base: head.Base, tip: head.Tip, expectedPolicy: expectedPolicy, idempotencyWindow: window, graphIndexes: slices.Clone(indexes), applicationProtocol: applicationProtocol}
	var cp *checkpoint.Manager
	if expectedPolicy == sqlpolicy.ManagedRequestMaterializationPolicy || expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		cp, err = checkpoint.NewAppendOnlyManagerForPolicy(bucket, prefix, "", expectedPolicy, configID)
	} else {
		cp, err = checkpoint.NewManagerForPolicy(bucket, prefix, "", expectedPolicy, configID)
	}
	if err != nil {
		return nil, err
	}
	v.checkpointManager = cp
	snapshot := &RecoverySnapshot{manager: m, head: head, refs: m.extents}
	anchorHash, anchored := snapshot.GenerationAnchor()
	seal, decision, hasCheckpoint := snapshot.RecoveryBase()
	graphPolicy := expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy
	if graphPolicy || expectedPolicy == sqlpolicy.ManagedRequestMaterializationPolicy {
		var locator checkpoint.ManagedAppendOnlyLocator
		var found bool
		if selected != nil {
			locator, found = checkpoint.ManagedAppendOnlyLocator(*selected), true
		} else if discoverLocator {
			locator, found, err = discoverManagedAppendOnlyLocator(ctx, snapshot, cp, expectedPolicy, snapshot.Tip())
			if err != nil {
				return nil, fmt.Errorf("discover managed checkpoint locator: %w", err)
			}
		}
		if found {
			selected := checkpoint.ManagedGraphLocator(locator)
			v.graphLocator = &selected
		}
		// A newly forked generation has a physical base but no target
		// checkpoint decision yet. Only a verified immutable anchor can
		// substitute for a producer locator, never a bare candidate root.
		if graphPolicy && !found && !anchored {
			return nil, fmt.Errorf("managed Graph restore requires a producer checkpoint locator")
		}
	}
	if hasCheckpoint {
		v.baseSeal, err = json.Marshal(seal)
		if err != nil {
			return nil, err
		}
		v.baseDecision, err = json.Marshal(decision)
		if err != nil {
			return nil, err
		}
	}
	var anchor GenerationAnchor
	if anchored {
		stored, hash, err := ReadGenerationAnchor(ctx, bucket, prefix)
		if err != nil || hash != anchorHash {
			return nil, fmt.Errorf("source anchored lineage does not match archive")
		}
		membership := NewMembershipRecord(stored.TargetMembership.Cluster, bootstrap.Members, stored.TargetMembership.Durability)
		membership.ArchiveCodec = stored.TargetMembership.ArchiveCodec
		anchor, err = verifyGenerationAnchorForPolicy(ctx, bucket, prefix, membership, anchorHash, &head, expectedPolicy, indexes...)
		if err != nil {
			return nil, fmt.Errorf("verify source lineage: %w", err)
		}
		if appendOnlyPolicy && (anchor.ApplicationProtocol != applicationProtocol || anchor.Reconfiguration != *trustedReconfiguration) {
			return nil, fmt.Errorf("managed generation bootstrap profile mismatch")
		}
	}
	if hasCheckpoint && !graphPolicy {
		v.root, err = cp.OpenRoot(ctx, uint64(seal.Index), seal.RootHash)
		if err == nil && v.root.Hash != seal.StateHash {
			err = fmt.Errorf("checkpoint state hash mismatch")
		}
	} else if anchored {
		rootHash, hashErr := parseGenerationHash(anchor.Checkpoint.RootHash)
		if hashErr != nil {
			return nil, hashErr
		}
		v.root, err = cp.OpenRoot(ctx, anchor.Checkpoint.Index, rootHash)
		if err == nil && v.root.Hash != mustGenerationHash(anchor.Checkpoint.StateHash) {
			err = fmt.Errorf("anchor state hash mismatch")
		}
	} else if head.Base != 0 && !graphPolicy {
		return nil, fmt.Errorf("unsupported archive recovery base")
	}
	if err != nil {
		return nil, err
	}
	if v.root != nil && expectedPolicy == sqlpolicy.LegacyMaterializationPolicy {
		if err := cp.Verify(ctx, v.root.Index, v.root.RootHash, v.root.Hash); err != nil {
			return nil, err
		}
	}
	if v.root != nil && expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		if err := cp.Verify(ctx, v.root.Index, v.root.RootHash, v.root.Hash); err != nil {
			return nil, err
		}
	}
	dir, err := scratchdir.MkdirTemp("rhiza-readonly-verify-*")
	if err != nil {
		return nil, err
	}
	defer func() {
		if standby != nil && result != nil {
			return
		}
		if err := os.RemoveAll(dir); err != nil {
			result = nil
			resultErr = errors.Join(resultErr, fmt.Errorf("remove verification directory %s: %w", dir, err))
		}
	}()
	if v.root != nil && managedSQLKVPolicy(expectedPolicy) {
		if err := verifyMixedReadOnlyCheckpointForPolicy(ctx, cp, v.root, v.base, window, filepath.Join(dir, "checkpoint"), expectedPolicy, applicationProtocol); err != nil {
			return nil, err
		}
	}
	wal, err := qlog.Open(filepath.Join(dir, "wal"))
	if err != nil {
		return nil, err
	}
	defer func() {
		if standby != nil && result != nil {
			return
		}
		if err := wal.Close(); err != nil {
			result = nil
			resultErr = errors.Join(resultErr, fmt.Errorf("close verification WAL: %w", err))
		}
	}()
	enableReconfiguration := !hasCheckpoint || seal.Membership != nil
	if appendOnlyPolicy {
		enableReconfiguration = *trustedReconfiguration
	}
	coreConfig := quepaxa.Config{NodeID: "rhiza-readonly-verifier", Cluster: bootstrap, WAL: wal, EnableReconfiguration: enableReconfiguration}
	coreConfig.VerifyMembershipAnchor = MembershipAnchorVerifier(bucket, prefix)
	if expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		coreConfig.ValidateValue = types.ValidateManagedGraphExecutionPolicy
	}
	core, err := quepaxa.NewObserver(coreConfig)
	if err != nil {
		return nil, err
	}
	core.SetCheckpointValidator(func(ctx context.Context, candidate quepaxa.CheckpointSeal) error {
		return cp.Verify(ctx, uint64(candidate.Index), candidate.RootHash, candidate.StateHash)
	})
	if localtesthooks.Enabled && (anchored || hasCheckpoint) {
		localtesthooks.Hit("recovery:readonly:before-base-install")
	}
	if anchored {
		fenced := quepaxa.FencedGenerationBase{ConfigID: bootstrap.ConfigID, Index: quepaxa.Slot(anchor.SourceTip), PrefixHash: mustGenerationHash(anchor.SourcePrefixHash), RootHash: mustGenerationHash(anchor.Checkpoint.RootHash), AnchorHash: anchorHash}
		if err := core.InstallFencedGenerationBase(ctx, fenced); err != nil {
			return nil, err
		}
		v.fencedBase = &fenced
	}
	if v.graphLocator != nil {
		seal, decision, err = verifyManagedAppendOnlyLocator(ctx, snapshot, cp, core, checkpoint.ManagedAppendOnlyLocator(*v.graphLocator), expectedPolicy)
		if err != nil {
			return nil, fmt.Errorf("verify captured managed checkpoint locator: %w", err)
		}
		v.base = seal.Index
		hasCheckpoint = true
		v.baseSeal, err = json.Marshal(seal)
		if err != nil {
			return nil, err
		}
		v.baseDecision, err = json.Marshal(decision)
		if err != nil {
			return nil, err
		}
		v.root, err = cp.OpenRoot(ctx, uint64(seal.Index), seal.RootHash)
		if err != nil {
			return nil, err
		}
		if v.root.Hash != seal.StateHash {
			return nil, fmt.Errorf("Graph checkpoint state hash mismatch")
		}
		if err := cp.Verify(ctx, v.root.Index, v.root.RootHash, v.root.Hash); err != nil {
			return nil, err
		}
		if managedSQLKVPolicy(expectedPolicy) {
			if err := verifyMixedReadOnlyCheckpointForPolicy(ctx, cp, v.root, v.base, window, filepath.Join(dir, "selected-checkpoint"), expectedPolicy, applicationProtocol); err != nil {
				return nil, err
			}
		}
	}
	// A certified target locator at the exact installed anchor was already
	// matched against its floor root, prefix and lineage by ValidateCheckpointBase.
	sameBase := anchored && v.graphLocator != nil && seal.Index == core.Tip()
	if hasCheckpoint && !sameBase {
		if err := core.RestoreCheckpointBase(ctx, seal, decision); err != nil {
			return nil, err
		}
	}
	if err := v.verifyTail(ctx, snapshot, core); err != nil {
		return nil, err
	}
	if standby != nil {
		standby.manager, standby.core, standby.wal, standby.dir = m, core, wal, dir
	}
	return v, nil
}

// verifyTail authenticates each new decision using the same observer and
// cumulative limits, whether this is a full restore or a standby refresh.
func (v *ReadOnlyView) verifyTail(ctx context.Context, snapshot *RecoverySnapshot, core *quepaxa.Core) error {
	head, expectedPolicy := snapshot.head, v.expectedPolicy
	decisions := len(v.decisions)
	for core.Tip() < head.Tip {
		values, _, err := snapshot.DecisionsFrom(ctx, core.Tip()+1, 256)
		if err != nil {
			return err
		}
		if len(values) == 0 {
			return fmt.Errorf("archive suffix ends before head")
		}
		for _, value := range values {
			decisions++
			if decisions > maxReadOnlyDecisions {
				return fmt.Errorf("read-only archive suffix exceeds decision limit")
			}
			if expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
				if err := types.ValidateManagedGraphExecutionPolicy(value.Value); err != nil {
					return err
				}
			}
			if managedSQLKVPolicy(expectedPolicy) {
				if err := types.ValidateManagedKVExecutionPolicy(value.Value); err != nil {
					return err
				}
			}
			v.payloadBytes += len(value.Value) + len(value.Certificate)
			if v.payloadBytes > maxReadOnlyPayloadBytes {
				return fmt.Errorf("read-only archive suffix exceeds byte limit")
			}
		}
		if err := core.AcceptCertifiedValues(values); err != nil {
			return err
		}
		v.decisions = append(v.decisions, values...)
	}
	var ok bool
	v.prefixHash, ok = core.PrefixHash(head.Tip)
	expected := head.BasePrefix
	if len(snapshot.refs) != 0 {
		expected = snapshot.refs[len(snapshot.refs)-1].EndPrefix
	}
	if !ok || core.Tip() != head.Tip || v.prefixHash != expected {
		return fmt.Errorf("verified archive prefix mismatch")
	}
	v.current = core.CurrentCluster()
	v.frozen, _ = core.PendingReconfiguration()
	v.verified = true
	return nil
}

func verifyMixedReadOnlyCheckpoint(ctx context.Context, cp *checkpoint.Manager, root *checkpoint.Checkpoint, base quepaxa.Slot, window uint64, dir string) error {
	return verifyMixedReadOnlyCheckpointForPolicy(ctx, cp, root, base, window, dir, sqlpolicy.ManagedSQLKVMaterializationPolicy, "")
}

func verifyMixedReadOnlyCheckpointForPolicy(ctx context.Context, cp *checkpoint.Manager, root *checkpoint.Checkpoint, base quepaxa.Slot, window uint64, dir string, expected sqlpolicy.MaterializationPolicy, applicationProtocol string) error {
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	files, err := cp.DownloadAndVerifyRootFiles(ctx, root, dir)
	if err != nil {
		return fmt.Errorf("verify mixed checkpoint files: %w", err)
	}
	// The actual manager already validated the exact single-SQLite role set.
	if len(files) != 1 || files[0].Role != checkpoint.RoleSQLite {
		return fmt.Errorf("mixed checkpoint requires one SQLite file")
	}
	_, tip, err := inspectManagedFileForPolicy(ctx, files[0].Path, window, expected, applicationProtocol)
	if err != nil {
		return fmt.Errorf("inspect mixed checkpoint: %w", err)
	}
	if tip != root.Index || tip != uint64(base) {
		return fmt.Errorf("mixed checkpoint applied tip differs from selected base")
	}
	return nil
}

// CertifiedMembership returns the next-slot configuration at the verified
// cut, plus any frozen target. A frozen target is not a committed voter set.
func (v *ReadOnlyView) CertifiedMembership() (current, frozen quepaxa.Cluster) {
	if v == nil || !v.verified {
		return current, frozen
	}
	current, frozen = v.current, v.frozen
	current.Members = append([]quepaxa.Member(nil), current.Members...)
	frozen.Members = append([]quepaxa.Member(nil), frozen.Members...)
	return current, frozen
}

func (v *ReadOnlyView) MaterializationPolicy() sqlpolicy.MaterializationPolicy {
	return v.expectedPolicy
}

func (v *ReadOnlyView) HeadHash() [32]byte   { return v.headHash }
func (v *ReadOnlyView) Base() quepaxa.Slot   { return v.base }
func (v *ReadOnlyView) Tip() quepaxa.Slot    { return v.tip }
func (v *ReadOnlyView) PrefixHash() [32]byte { return v.prefixHash }

// CapturedHead returns the canonical encoded head verified by this view. It is
// evidence to reverify, not authority or a substitute for a live source check.
func (v *ReadOnlyView) CapturedHead() []byte {
	return append([]byte(nil), v.headBytes...)
}

// FencedGenerationBase returns an independent copy of the verified generation
// anchor base installed for this view, if the source is an anchored generation.
func (v *ReadOnlyView) FencedGenerationBase() (quepaxa.FencedGenerationBase, bool) {
	if v == nil || v.fencedBase == nil {
		return quepaxa.FencedGenerationBase{}, false
	}
	return *v.fencedBase, true
}

// RecoveryBase returns independent copies of the certified checkpoint base.
func (v *ReadOnlyView) RecoveryBase() (quepaxa.CheckpointSeal, quepaxa.DecidedValue, bool) {
	var seal quepaxa.CheckpointSeal
	var decision quepaxa.DecidedValue
	if len(v.baseSeal) == 0 || json.Unmarshal(v.baseSeal, &seal) != nil || json.Unmarshal(v.baseDecision, &decision) != nil {
		return seal, decision, false
	}
	return seal, decision, true
}

// Decisions returns an independent copy of the verified bounded suffix.
func (v *ReadOnlyView) Decisions() []quepaxa.DecidedValue {
	out := make([]quepaxa.DecidedValue, len(v.decisions))
	for i, d := range v.decisions {
		out[i] = d
		out[i].Value = append([]byte(nil), d.Value...)
		out[i].Certificate = append([]byte(nil), d.Certificate...)
	}
	return out
}

// DownloadCheckpointFiles downloads and verifies the captured root into dir.
// A nil result means that the archive has no checkpoint base.
func (v *ReadOnlyView) DownloadCheckpointFiles(ctx context.Context, dir string) ([]checkpoint.File, error) {
	if v.root == nil {
		return nil, nil
	}
	return v.checkpointManager.DownloadAndVerifyRootFiles(ctx, v.root, dir)
}
