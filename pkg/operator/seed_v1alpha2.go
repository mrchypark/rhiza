package operator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"path"
	"strings"

	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

const (
	seedAssignmentPrefix      = "seed-v1-"
	guardSeedAssignmentPrefix = "guard-seed-v1-"
)

var openSeedBucket = func(ctx context.Context, p V1Alpha2RuntimeProfile) (objstore.Bucket, error) {
	return guardBucket(ctx, p)
}

func validV1Alpha2GenesisIntent(intent string) bool {
	return intent == "Create" || intent == "Seed"
}

func validateV1Alpha2SeedSpec(spec V1Alpha2ClusterSpec) error {
	if spec.ManagedPVC() {
		return fmt.Errorf("genesisIntent Seed is not supported with persistentVolume")
	}
	if spec.RuntimeProfileRef == nil {
		return fmt.Errorf("genesisIntent Seed requires runtimeProfileRef")
	}
	if spec.ApplicationProtocol == "" {
		return fmt.Errorf("genesisIntent Seed requires applicationProtocol")
	}
	if _, _, err := opcontract.ManagedApplicationPolicy(spec.ApplicationProtocol); err != nil {
		return fmt.Errorf("genesisIntent Seed requires an append-only applicationProtocol")
	}
	if spec.SeedSource == nil {
		return fmt.Errorf("genesisIntent Seed requires seedSource")
	}
	prefix := spec.SeedSource.SourcePrefix
	if prefix == "" || len(prefix) > 512 || strings.TrimSpace(prefix) != prefix ||
		strings.HasPrefix(prefix, "/") || strings.HasSuffix(prefix, "/") ||
		path.Clean(prefix) != prefix || strings.Contains(prefix, "..") {
		return fmt.Errorf("invalid seedSource.sourcePrefix")
	}
	if !validInitDigest(spec.SeedSource.ExpectedAnchorHash) {
		return fmt.Errorf("invalid seedSource.expectedAnchorHash")
	}
	if len(spec.SeedSource.SourceBootstrapMembers) < 3 || len(spec.SeedSource.SourceBootstrapMembers) > 64 {
		return fmt.Errorf("seedSource.sourceBootstrapMembers must contain between 3 and 64 members")
	}
	seenIDs := make(map[opcontract.NodeID]bool, len(spec.SeedSource.SourceBootstrapMembers))
	seenKeys := make(map[quepaxa.PublicKey]bool, len(spec.SeedSource.SourceBootstrapMembers))
	for _, m := range spec.SeedSource.SourceBootstrapMembers {
		if !validInitString(string(m.ID)) || m.PublicKey == (quepaxa.PublicKey{}) || seenIDs[m.ID] || seenKeys[m.PublicKey] {
			return fmt.Errorf("invalid or duplicate seedSource.sourceBootstrapMembers entry")
		}
		seenIDs[m.ID] = true
		seenKeys[m.PublicKey] = true
	}
	return nil
}

func seedAssignmentID(ref V1Alpha2ClusterRef, deploymentUID string) string {
	sum := sha256.Sum256([]byte("rhiza-seed-assignment-v1\x00" + ref.UID + "\x00" + deploymentUID))
	return fmt.Sprintf("%s%x", seedAssignmentPrefix, sum)
}

func guardSeedAssignmentID(ref V1Alpha2ClusterRef, deploymentUID string, p V1Alpha2RuntimeProfile) string {
	base := guardAssignmentID(ref, deploymentUID, p)
	return guardSeedAssignmentPrefix + strings.TrimPrefix(base, guardAssignmentPrefix)
}

func seedOperationID(ref V1Alpha2ClusterRef, assignment V1Alpha2ApplicationInitPlan, seed V1Alpha2SeedSource) string {
	return "seed-" + hashJSON(struct {
		Ref          V1Alpha2ClusterRef
		DeploymentID string
		AssignmentID string
		SourcePrefix string
		AnchorHash   string
	}{ref, assignment.DeploymentUID, assignment.AssignmentID, seed.SourcePrefix, seed.ExpectedAnchorHash})[:40]
}

// materializeV1Alpha2Seed forks a verified, anchor-pinned object-store prefix
// into the fresh target cluster's isolated namespace and installs the immutable
// rhiza-anchor-<hash> ConfigMap before genesis authority is committed.
//
// It is idempotent across operator retries: if the target prefix already holds
// the verified generation anchor for this exact seed operation, it skips sealing
// and re-forking and verifies/re-installs the immutable pin.
func materializeV1Alpha2Seed(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, spec V1Alpha2ClusterSpec, profile V1Alpha2RuntimeProfile, assignment V1Alpha2ApplicationInitPlan, bootstrap V1Alpha2BootstrapPlan) ([32]byte, error) {
	var zero [32]byte
	if err := validateV1Alpha2SeedSpec(spec); err != nil {
		return zero, err
	}
	seed := *spec.SeedSource
	policy, window, err := opcontract.ManagedApplicationPolicy(assignment.ApplicationProtocol)
	if err != nil {
		return zero, fmt.Errorf("seed application policy: %w", err)
	}
	_, targetPrefix, err := opcontract.ManagedNamespacePrefixes(profile.Storage.ObjStorePrefix, ref.UID, 0, assignment.AssignmentID, string(bootstrap.ClusterID))
	if err != nil {
		return zero, fmt.Errorf("resolve seed target prefix: %w", err)
	}
	if seed.SourcePrefix == targetPrefix {
		return zero, fmt.Errorf("seed sourcePrefix must differ from target prefix")
	}
	bucket, err := openSeedBucket(ctx, profile)
	if err != nil {
		return zero, fmt.Errorf("open seed object storage: %w", err)
	}
	defer func() { _ = bucket.Close() }()

	// Verify the live external source anchor.json against the operator-pinned
	// ExpectedAnchorHash before touching any object-store state.
	srcAnchor, srcHash, err := recovery.ReadGenerationAnchor(ctx, bucket, seed.SourcePrefix)
	if err != nil {
		return zero, fmt.Errorf("read seed source anchor: %w", err)
	}
	if err := recovery.ValidateGenerationAnchor(srcAnchor); err != nil {
		return zero, fmt.Errorf("invalid seed source anchor: %w", err)
	}
	if hex.EncodeToString(srcHash[:]) != seed.ExpectedAnchorHash || srcAnchor.TargetPrefix != seed.SourcePrefix {
		return zero, fmt.Errorf("seed source anchor differs from expectedAnchorHash or sourcePrefix")
	}
	if srcAnchor.ApplicationProtocol != assignment.ApplicationProtocol {
		return zero, fmt.Errorf("seed source protocol %q differs from target %q", srcAnchor.ApplicationProtocol, assignment.ApplicationProtocol)
	}
	if srcAnchor.Reconfiguration != bootstrap.Reconfiguration {
		return zero, fmt.Errorf("seed source reconfiguration mode differs from target")
	}
	sourceMembers := make([]quepaxa.Member, 0, len(seed.SourceBootstrapMembers))
	for _, m := range seed.SourceBootstrapMembers {
		sourceMembers = append(sourceMembers, quepaxa.Member{ID: m.ID, PublicKey: m.PublicKey})
	}
	gotMembership := recovery.NewMembershipRecord(srcAnchor.TargetMembership.Cluster, sourceMembers, srcAnchor.TargetMembership.Durability)
	if gotMembership.Membership != srcAnchor.TargetMembership.Membership {
		return zero, fmt.Errorf("seed sourceBootstrapMembers do not match source anchor membership hash")
	}

	sourceBootstrap := quepaxa.Cluster{ConfigID: 1, Members: sourceMembers}
	targetMembers := beforeAckMembers(bootstrap)
	targetMembership := recovery.NewMembershipRecord(string(bootstrap.ClusterID), targetMembers, string(bootstrap.Durability))
	targetMembership.ArchiveCodec = srcAnchor.TargetMembership.ArchiveCodec
	opID := seedOperationID(ref, assignment, seed)
	reconfig := srcAnchor.Reconfiguration
	graphIndexes := profile.Storage.LocalGraphNodePropertyIndexes

	forkOpts := recovery.ForkOptions{
		LocalGraphNodePropertyIndexes: graphIndexes,
		SourcePrefix:                  seed.SourcePrefix,
		TargetPrefix:                  targetPrefix,
		SourceBootstrap:               sourceBootstrap,
		TargetMembers:                 targetMembers,
		TargetMembership:              targetMembership,
		OperationID:                   opID,
		ApplicationProtocol:           assignment.ApplicationProtocol,
		Reconfiguration:               reconfig,
	}

	// Resume path: if this exact seed operation already materialized and fully
	// verified its target generation anchor and archive, skip re-replaying.
	// If the anchor exists for this opID but verification fails (e.g. a crash
	// occurred after uploading anchor.json and before writing the target archive
	// HEAD), fall through so recovery.Fork can finish its resumable publication.
	var anchorHash [32]byte
	if existing, existingHash, readErr := recovery.ReadGenerationAnchor(ctx, bucket, targetPrefix); readErr == nil && existing.OperationID == opID {
		if _, verifyErr := recovery.VerifyGenerationAnchorForPolicy(ctx, bucket, targetPrefix, targetMembership, existingHash, policy, graphIndexes...); verifyErr == nil {
			anchorHash = existingHash
		}
	} else if readErr != nil && !bucket.IsObjNotFoundErr(readErr) {
		return zero, fmt.Errorf("inspect seed target prefix: %w", readErr)
	}
	if anchorHash == ([32]byte{}) {
		archive, err := beforeAckArchive(bucket, seed.SourcePrefix, assignment.ApplicationProtocol)
		if err != nil {
			return zero, fmt.Errorf("open seed source archive: %w", err)
		}
		defer archive.Close()

		open := func() (*recovery.ReadOnlyView, error) {
			return recovery.OpenReadOnlyViewForApplicationProtocol(ctx, bucket, seed.SourcePrefix, 1, sourceBootstrap, policy, window, assignment.ApplicationProtocol, reconfig, graphIndexes...)
		}

		sealed := archive.VerifyRecoverySeal(ctx, opID) == nil
		if !sealed {
			if err := emptyBeforeAckTarget(ctx, bucket, targetPrefix); err != nil {
				return zero, fmt.Errorf("seed target prefix not empty: %w", err)
			}
			view, err := open()
			if err != nil {
				return zero, fmt.Errorf("preflight seed source: %w", err)
			}
			if view.Tip() == 0 {
				return zero, fmt.Errorf("empty seed source archive")
			}
			if err := rehearseBeforeAck(ctx, view, policy, window); err != nil {
				return zero, fmt.Errorf("rehearse seed restore: %w", err)
			}
			if err := recovery.VerifyManagedForkSource(ctx, bucket, forkOpts); err != nil {
				return zero, fmt.Errorf("recheck immutable seed source before sealing: %w", err)
			}
			if err := archive.SealForRecovery(ctx, opID); err != nil {
				return zero, fmt.Errorf("seal seed source archive: %w", err)
			}
			if err := archive.VerifyRecoverySeal(ctx, opID); err != nil {
				return zero, fmt.Errorf("verify seed source seal: %w", err)
			}
		}

		final, err := open()
		if err != nil {
			return zero, fmt.Errorf("open sealed seed source: %w", err)
		}
		forkOpts.SealedSourceView = final
		if _, err := recovery.Fork(ctx, bucket, forkOpts); err != nil {
			return zero, fmt.Errorf("fork seed source: %w", err)
		}
		_, hash, err := recovery.ReadGenerationAnchor(ctx, bucket, targetPrefix)
		if err != nil {
			return zero, fmt.Errorf("read materialized seed anchor: %w", err)
		}
		if _, err := recovery.VerifyGenerationAnchorForPolicy(ctx, bucket, targetPrefix, targetMembership, hash, policy, graphIndexes...); err != nil {
			return zero, fmt.Errorf("verify materialized seed anchor: %w", err)
		}
		anchorHash = hash
	}

	target := V1Alpha2BeforeAckTarget{
		Ref:         ref,
		Assignment:  assignment,
		Bootstrap:   bootstrap,
		StorageRoot: profile.Storage.ObjStorePrefix,
	}
	if err := installSeedPin(ctx, kube, profile, target, anchorHash); err != nil {
		return zero, err
	}
	return anchorHash, nil
}

func installSeedPin(ctx context.Context, k *Kubernetes, p V1Alpha2RuntimeProfile, t V1Alpha2BeforeAckTarget, hash [32]byte) error {
	if hash == ([32]byte{}) {
		return fmt.Errorf("missing verified seed anchor")
	}
	base := "/api/v1/namespaces/" + t.Ref.Namespace + "/configmaps"
	owner := object{"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster", "name": t.Ref.Name, "uid": t.Ref.UID, "controller": true}
	cm := object{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   object{"name": guardPinName(t.Ref), "namespace": t.Ref.Namespace, "ownerReferences": []object{owner}},
		"immutable":  true,
		"data":       object{"anchor": hex.EncodeToString(hash[:]), "assignment": hashJSON(t.Assignment)},
	}
	err := k.Post(ctx, base, cm, nil)
	var api *APIError
	if err != nil && (!errors.As(err, &api) || api.StatusCode != http.StatusConflict) {
		return err
	}
	env := ""
	if p.HasGuardProfile() {
		env = p.GuardVersion()
	}
	guarded, pin, err := ManagedGenerationGuard(ctx, k, t.Ref, p, t.Assignment, env)
	if err != nil {
		return err
	}
	if !guarded || pin != hash {
		return fmt.Errorf("immutable seed anchor pin mismatch")
	}
	return nil
}
