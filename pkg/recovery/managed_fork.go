package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

// VerifyManagedForkSource checks the immutable source registration and fork
// options before sealing. It does not reserve a target or verify a sealed cut.
func VerifyManagedForkSource(ctx context.Context, bucket objstore.Bucket, options ForkOptions) error {
	_, err := managedForkIntent(ctx, bucket, options)
	return err
}

// VerifyManagedForkTarget checks the immutable source election, target intent
// and completed cut. It never reserves or repairs either namespace. The caller
// must independently verify the live seal and generation anchor.
func VerifyManagedForkTarget(ctx context.Context, bucket objstore.Bucket, o ForkOptions, cut ForkResult) error {
	want, err := managedForkIntent(ctx, bucket, o)
	if err != nil {
		return err
	}
	want.ManifestHash = cut.ManifestHash
	if err := bindManagedRecoveryTarget(ctx, bucket, want, false); err != nil {
		return err
	}
	got, present, err := readForkIntent(ctx, bucket, want.TargetPrefix)
	if err != nil {
		return err
	}
	if !present || !bytes.Equal(mustJSON(got), mustJSON(want)) {
		return fmt.Errorf("managed target intent does not match recovery request")
	}
	result, completed, err := readForkResult(ctx, bucket, want.TargetPrefix)
	if err != nil {
		return err
	}
	if !completed || result != cut {
		return fmt.Errorf("managed target result does not match recovery cut")
	}
	return nil
}

func managedGenerationDurability(mode string) bool {
	return mode == string(types.ObjectStoreDurabilityBeforeAck) || mode == string(types.ObjectStoreDurabilityAsync)
}

func managedForkIntent(ctx context.Context, bucket objstore.Bucket, o ForkOptions) (forkIntent, error) {
	var zero forkIntent
	if err := types.ValidateManagedGraphIndexes(o.ApplicationProtocol, o.LocalGraphNodePropertyIndexes); err != nil {
		return zero, err
	}
	source, target, err := forkPrefixes(o.SourcePrefix, o.TargetPrefix)
	if err != nil {
		return zero, err
	}
	targetRecord := NewMembershipRecord(o.TargetMembership.Cluster, o.TargetMembers, o.TargetMembership.Durability)
	targetRecord.ArchiveCodec = o.TargetMembership.ArchiveCodec
	if bucket == nil || !supportsCAS(bucket) || !managedGenerationProtocol(o.ApplicationProtocol) ||
		strings.TrimSpace(o.OperationID) == "" ||
		o.SourceBootstrap.ConfigID != 1 || !validForkMemberIDs(forkMemberIDs(o.SourceBootstrap.Members)) ||
		!validForkMemberIDs(forkMemberIDs(o.TargetMembers)) || len(o.Members) != 0 ||
		!managedGenerationDurability(o.TargetMembership.Durability) || strings.TrimSpace(o.TargetMembership.Cluster) == "" ||
		o.TargetMembership != targetRecord || !managedCodec(targetRecord.ArchiveCodec) {
		return zero, fmt.Errorf("managed generation requires append-only durability, CAS and exact membership")
	}
	keys := make(map[quepaxa.PublicKey]bool)
	for _, member := range o.SourceBootstrap.Members {
		keys[member.PublicKey] = true
	}
	for _, member := range o.TargetMembers {
		if member.PublicKey == (quepaxa.PublicKey{}) || keys[member.PublicKey] || member.WALIdentity != "" {
			return zero, fmt.Errorf("managed target requires distinct new voter keys and no registered WAL")
		}
		keys[member.PublicKey] = true
	}
	// The certified log authenticates voter keys, not the ACK policy. Verify
	// the immutable registration written by the source voters independently
	// of the requested target, before reserving either side of the fork.
	key := forkKey(source, "voters/membership.json")
	sourceRecord := NewMembershipRecord(path.Base(source), o.SourceBootstrap.Members, o.TargetMembership.Durability)
	sourceRecord.ArchiveCodec = targetRecord.ArchiveCodec
	want := mustJSON(sourceRecord)
	r, err := bucket.Get(ctx, key)
	if err != nil {
		return zero, fmt.Errorf("read managed source membership: %w", err)
	}
	got, err := readLimitedObject(r, key, int64(len(want)))
	if err := errors.Join(err, r.Close()); err != nil {
		return zero, fmt.Errorf("verify managed source membership: %w", err)
	}
	if !bytes.Equal(got, want) {
		return zero, fmt.Errorf("managed source membership or durability mismatch")
	}
	// Check the actual envelope before any irreversible seal, not just
	// the requested registration. Readers accept both formats.
	headKey := forkKey(source, "archive/head.bin")
	r, err = bucket.Get(ctx, headKey)
	if err != nil {
		return zero, err
	}
	data, err := readLimitedObject(r, headKey, maxInlineHeadSize)
	if err := errors.Join(err, r.Close()); err != nil {
		return zero, err
	}
	head, err := decodeHead(data)
	if err != nil || head.InlineFormat != (sourceRecord.ArchiveCodec == ArchiveCodecInlineS2) {
		return zero, fmt.Errorf("managed source archive format mismatch")
	}
	sourceHash, err := bootstrapHash(o.SourceBootstrap)
	if err != nil {
		return zero, err
	}
	targetHash, err := membershipHash(o.TargetMembership)
	if err != nil {
		return zero, err
	}
	return forkIntent{Version: 3, OperationID: o.OperationID, SourcePrefix: source, TargetPrefix: target,
		MemberIDs: forkMemberIDs(o.SourceBootstrap.Members), SourceBootstrapHash: sourceHash,
		GraphIndexHash:       managedForkIndexHash(o.LocalGraphNodePropertyIndexes),
		TargetMembershipHash: targetHash, ApplicationProtocol: o.ApplicationProtocol, Reconfiguration: o.Reconfiguration}, nil
}

func managedCodec(codec string) bool {
	return codec == "" || codec == ArchiveCodecS2 || codec == ArchiveCodecInlineS2
}

func managedForkIndexHash(indexes []types.GraphNodePropertyIndex) string {
	if len(indexes) == 0 {
		return ""
	}
	sum := sha256.Sum256(mustJSON(indexes))
	return hex.EncodeToString(sum[:])
}

func managedGenerationProtocol(protocol string) bool {
	return protocol == sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol ||
		protocol == sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol
}

// forkManagedGeneration never proposes old commands to a new quorum. It
// installs a physical checkpoint at the authenticated cut, with no source WAL
// or voter identity. The caller owns exclusive target startup and must bind
// operationID to the source and fresh target assignments. For Async only
// the sealed published prefix survives, not a locally durable suffix.
func forkManagedGeneration(ctx context.Context, bucket objstore.Bucket, o ForkOptions, standby *ManagedStandby) (_ ForkResult, resultErr error) {
	var zero ForkResult
	intent, err := managedForkIntent(ctx, bucket, o)
	if err != nil {
		return zero, err
	}
	source, target := intent.SourcePrefix, intent.TargetPrefix
	policy, window, err := types.ManagedApplicationPolicy(o.ApplicationProtocol)
	if err != nil {
		return zero, err
	}
	var validate func([]byte) error
	if policy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		validate = types.ValidateManagedGraphExecutionPolicy
	}
	reader, err := NewAppendOnlyManagerWithValueValidator(bucket, source, 1, validate)
	if err != nil {
		return zero, err
	}
	defer reader.Close()
	if o.ReadOnlySealedSource {
		if err := reader.Load(ctx); err != nil {
			return zero, fmt.Errorf("load sealed source archive: %w", err)
		}
		if !reader.head.Sealed || reader.head.SealOwner == ([32]byte{}) {
			return zero, fmt.Errorf("read-only managed seed requires an already-sealed source archive")
		}
	} else {
		if err := reader.VerifyRecoverySeal(ctx, o.OperationID); err != nil {
			return zero, err
		}
	}
	var view *ReadOnlyView
	if o.SealedSourceView != nil {
		view = o.SealedSourceView
	} else {
		view, err = OpenReadOnlyViewForApplicationProtocol(ctx, bucket, source, 1, o.SourceBootstrap, policy, window, o.ApplicationProtocol, o.Reconfiguration, o.LocalGraphNodePropertyIndexes...)
		if err != nil {
			return zero, fmt.Errorf("verify managed source: %w", err)
		}
	}
	head, err := decodeHead(view.CapturedHead())
	if o.ReadOnlySealedSource {
		if err != nil || !head.Sealed || head.SealOwner == ([32]byte{}) || !archiveHeadsEqual(head, reader.head) {
			return zero, fmt.Errorf("managed seed source differs from sealed archive head")
		}
	} else if err != nil || !head.Sealed || head.SealOwner != sha256.Sum256([]byte(o.OperationID)) || !archiveHeadsEqual(head, reader.head) {
		return zero, fmt.Errorf("managed fork source differs from owned seal")
	}
	manifest, prefix := view.HeadHash(), view.PrefixHash()
	result := ForkResult{Tip: uint64(view.Tip()), ManifestHash: hex.EncodeToString(manifest[:]), PrefixHash: hex.EncodeToString(prefix[:])}
	intent.ManifestHash = result.ManifestHash
	existing, present, err := readForkIntent(ctx, bucket, target)
	if err != nil {
		return zero, err
	}
	// A first-generation source has no anchor to authenticate the index
	// policy. Restore its exact sealed checkpoint and suffix before either
	// immutable election. Reuse the validated files for publication.
	var dir string
	var restored PreparedReadOnlyRestore
	defer func() {
		if dir != "" {
			resultErr = errors.Join(resultErr, os.RemoveAll(dir))
		}
	}()
	prepare := func() error {
		if standby != nil {
			// The caller cannot supply a local path or a claimed tip. Only
			// our private, fully materialized, owner-sealed view is eligible.
			if standby.view != view || !standby.sealed || !standby.matches(view) {
				return fmt.Errorf("standby does not match the sealed view")
			}
			restored = standby.restored
			return nil
		}
		var err error
		dir, err = os.MkdirTemp("", "rhiza-managed-fork-*")
		if err != nil {
			return err
		}
		restored, err = PrepareReadOnlyRestoreForPolicy(ctx, view, filepath.Join(dir, "restored"), policy, window)
		return err
	}
	if present {
		if !bytes.Equal(mustJSON(existing), mustJSON(intent)) {
			return zero, fmt.Errorf("managed target belongs to another operation")
		}
	} else {
		if err := ensureForkTargetEmpty(ctx, bucket, target); err != nil {
			return zero, err
		}
		if err := prepare(); err != nil {
			return zero, err
		}
	}
	if !o.ReadOnlySealedSource {
		if err := bindManagedRecoveryTarget(ctx, bucket, intent, !present); err != nil {
			return zero, err
		}
	}
	if err := acquireForkIntent(ctx, bucket, target, intent); err != nil {
		return zero, err
	}
	want := GenerationAnchor{Version: 2, OperationID: o.OperationID, SourcePrefix: source, TargetPrefix: target,
		SourceManifest: result.ManifestHash, SourceTip: result.Tip, SourcePrefixHash: result.PrefixHash,
		SourceBootstrap: intent.SourceBootstrapHash, TargetMembership: o.TargetMembership, ApplicationProtocol: o.ApplicationProtocol, Reconfiguration: o.Reconfiguration}
	cached, completed, err := readForkResult(ctx, bucket, target)
	if err != nil || completed && cached != result {
		return zero, fmt.Errorf("conflicting managed fork result")
	}
	anchor, hash, err := ReadGenerationAnchor(ctx, bucket, target)
	if !completed && bucket.IsObjNotFoundErr(err) {
		if present {
			// Resume an interrupted election with no published root yet.
			if err := prepare(); err != nil {
				return zero, err
			}
		}
		want.Checkpoint, err = createManagedGenerationRoot(ctx, bucket, target, view, restored)
		if err != nil {
			return zero, err
		}
		if err := bucket.Upload(ctx, GenerationAnchorKey(target), bytes.NewReader(mustJSON(want)), objstore.WithIfNotExists()); err != nil && !bucket.IsConditionNotMetErr(err) {
			return zero, err
		}
		anchor, hash, err = ReadGenerationAnchor(ctx, bucket, target)
	} else {
		want.Checkpoint = anchor.Checkpoint
	}
	if err != nil || anchor != want {
		return zero, fmt.Errorf("managed generation anchor conflict")
	}
	if !completed {
		if err := verifyManagedGenerationRoot(ctx, bucket, anchor, o.LocalGraphNodePropertyIndexes...); err != nil {
			return zero, err
		}
		if o.ReadOnlySealedSource {
			if err := reader.Load(ctx); err != nil || !reader.head.Sealed || !archiveHeadsEqual(head, reader.head) {
				return zero, fmt.Errorf("managed seed source changed during fork")
			}
		} else if err := reader.VerifyRecoverySeal(ctx, o.OperationID); err != nil {
			return zero, err
		}
		base := archiveHead{ConfigID: 1, Generation: 1, Base: view.Tip(), Tip: view.Tip(), BasePrefix: prefix, BaseAnchor: &archiveAnchorRef{Hash: hash}}
		base.InlineFormat = o.TargetMembership.ArchiveCodec == ArchiveCodecInlineS2
		data, err := encodeHead(base)
		if err != nil {
			return zero, err
		}
		if err := writeForkArchiveHead(ctx, bucket, forkKey(target, "archive/head.bin"), data); err != nil {
			return zero, err
		}
		if err := writeForkResult(ctx, bucket, target, result); err != nil {
			return zero, err
		}
	}
	if _, err := VerifyGenerationAnchorForPolicy(ctx, bucket, target, o.TargetMembership, hash, policy, o.LocalGraphNodePropertyIndexes...); err != nil {
		return zero, err
	}
	return result, nil
}

// A single source-scoped CAS elects one destination for the entire sealed
// generation. A retry with an existing target intent must find the original
// binding; it may not silently recreate missing authority.
func bindManagedRecoveryTarget(ctx context.Context, bucket objstore.Bucket, intent forkIntent, create bool) error {
	key := forkKey(intent.SourcePrefix, "archive/managed-recovery-target.json")
	data := mustJSON(intent)
	if len(data) > maxHeadSize {
		return fmt.Errorf("managed recovery intent exceeds size limit")
	}
	if create {
		if err := bucket.Upload(ctx, key, bytes.NewReader(data), objstore.WithIfNotExists()); err != nil && !bucket.IsConditionNotMetErr(err) {
			return fmt.Errorf("bind managed recovery target: %w", err)
		}
	}
	r, err := bucket.Get(ctx, key)
	if err != nil {
		return fmt.Errorf("read managed recovery target: %w", err)
	}
	got, err := io.ReadAll(io.LimitReader(r, maxHeadSize+1))
	if err = errors.Join(err, r.Close()); err != nil {
		return err
	}
	if !bytes.Equal(data, got) {
		return fmt.Errorf("sealed source belongs to another managed recovery target")
	}
	return nil
}

func createManagedGenerationRoot(ctx context.Context, bucket objstore.Bucket, target string, view *ReadOnlyView, restored PreparedReadOnlyRestore) (out GenerationCheckpoint, resultErr error) {
	open := materializer.OpenManagedSQLKVWithAppendOnlyOriginals
	roles := []materializer.CheckpointRole{materializer.CheckpointSQLite}
	if view.expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		roles = append(roles, materializer.CheckpointGraphData)
		open = materializer.OpenManagedSQLKVGraphWithAppendOnlyOriginals
	}
	mat, err := open(restored.SQLitePath, 1, view.idempotencyWindow)
	if err != nil {
		return out, err
	}
	defer func() { resultErr = errors.Join(resultErr, mat.Close()) }()
	if err := mat.ConfigureLocalGraphNodePropertyIndexes(view.graphIndexes); err != nil {
		return out, err
	}
	files, cut, cleanup, err := mat.CheckpointFilesAt(ctx)
	if err != nil {
		return out, err
	}
	defer cleanup()
	if cut != uint64(view.Tip()) || len(files) != len(roles) {
		return out, fmt.Errorf("invalid managed restore cut")
	}
	sources := make([]checkpoint.Source, len(files))
	for i, file := range files {
		if file.Role != roles[i] {
			return out, fmt.Errorf("invalid managed restore role %s", file.Role)
		}
		sources[i] = checkpoint.Source{Role: string(file.Role), Path: file.Path}
	}
	cp, err := checkpoint.NewAppendOnlyManagerForPolicy(bucket, target, "", view.expectedPolicy, 1)
	if err != nil {
		return out, err
	}
	root, err := cp.CreateManagedAppendOnlyCandidate(ctx, sources, cut)
	if err != nil {
		return out, err
	}
	return GenerationCheckpoint{Index: cut, RootHash: hex.EncodeToString(root.RootHash[:]), StateHash: hex.EncodeToString(root.Hash[:])}, nil
}

func verifyManagedGenerationRoot(ctx context.Context, bucket objstore.Bucket, a GenerationAnchor, indexes ...types.GraphNodePropertyIndex) (resultErr error) {
	policy, window, err := types.ManagedApplicationPolicy(a.ApplicationProtocol)
	if err != nil {
		return err
	}
	cp, err := checkpoint.NewAppendOnlyManagerForPolicy(bucket, a.TargetPrefix, "", policy, 1)
	if err != nil {
		return err
	}
	root, err := cp.OpenRoot(ctx, a.SourceTip, mustGenerationHash(a.Checkpoint.RootHash))
	if err != nil || root.Hash != mustGenerationHash(a.Checkpoint.StateHash) || root.Generation != root.Index || root.SQLExecutionPolicy != int(policy) {
		return fmt.Errorf("invalid managed generation root")
	}
	dir, err := os.MkdirTemp("", "rhiza-managed-root-*")
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, os.RemoveAll(dir)) }()
	if policy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		return verifyManagedGraphGenerationPair(ctx, cp, root, dir, window, indexes...)
	}
	return verifyMixedReadOnlyCheckpointForPolicy(ctx, cp, root, quepaxa.Slot(a.SourceTip), window, filepath.Join(dir, "checkpoint"), policy, a.ApplicationProtocol)
}

// Block hashes alone cannot establish that the two databases describe the
// same projection. Restore both into a private workspace and compare histories.
func verifyManagedGraphGenerationPair(ctx context.Context, cp *checkpoint.Manager, root *checkpoint.Checkpoint, dir string, window uint64, indexes ...types.GraphNodePropertyIndex) (resultErr error) {
	input := filepath.Join(dir, "checkpoint")
	if err := os.Mkdir(input, 0700); err != nil {
		return err
	}
	files, err := cp.DownloadAndVerifyRootFiles(ctx, root, input)
	if err != nil {
		return err
	}
	if len(files) != 2 || files[0].Role != checkpoint.RoleSQLite || files[1].Role != checkpoint.RoleGraphData {
		return fmt.Errorf("managed Graph generation requires exact SQLite and Graph roles")
	}
	mat, err := materializer.OpenManagedSQLKVGraphWithAppendOnlyOriginals(filepath.Join(dir, "sqlite.db"), 1, window)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, mat.Close()) }()
	if err := mat.ConfigureLocalGraphNodePropertyIndexes(indexes); err != nil {
		return err
	}
	if err := mat.RestoreCheckpoint(ctx, []materializer.CheckpointFile{
		{Role: materializer.CheckpointSQLite, Path: files[0].Path},
		{Role: materializer.CheckpointGraphData, Path: files[1].Path},
	}); err != nil {
		return err
	}
	if mat.Tip() != root.Index {
		return fmt.Errorf("managed Graph generation checkpoint tip mismatch")
	}
	_, err = mat.ManagedGraphHistory(ctx)
	return err
}
