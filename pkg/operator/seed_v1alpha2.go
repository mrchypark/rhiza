package operator

import (
	"context"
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
	if prefix == "" || prefix == "." || len(prefix) > 512 || strings.TrimSpace(prefix) != prefix ||
		strings.ContainsAny(prefix, " \t\n\r\f\v") ||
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

func seedMembersDigest(members []V1Alpha2BootstrapMember) string {
	return hashJSON(members)[:16]
}

func guardSeedAssignmentBase(ref V1Alpha2ClusterRef, deploymentUID string, p V1Alpha2RuntimeProfile) string {
	base := guardAssignmentID(ref, deploymentUID, p)
	return guardSeedAssignmentPrefix + strings.TrimPrefix(base, guardAssignmentPrefix)[:32]
}

func guardSeedAssignmentID(ref V1Alpha2ClusterRef, deploymentUID string, p V1Alpha2RuntimeProfile, members []V1Alpha2BootstrapMember) string {
	return guardSeedAssignmentBase(ref, deploymentUID, p) + "-" + seedMembersDigest(members)
}

func validSeedAssignmentID(got, expectedBase string) bool {
	prefix := expectedBase + "-"
	if !strings.HasPrefix(got, prefix) {
		return false
	}
	suffix := strings.TrimPrefix(got, prefix)
	if len(suffix) != 16 {
		return false
	}
	for _, c := range suffix {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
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

// verifySeedPreconditions validates operator RBAC and checks that the target
// rhiza-anchor-<hash> ConfigMap is vacant (or already holds an immutable pin
// for this exact assignment) before any S3 I/O or fork begins.
func verifySeedPreconditions(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, assignment V1Alpha2ApplicationInitPlan) error {
	if k == nil || k.Namespace != ref.Namespace || ref.Name == "" || ref.UID == "" {
		return fmt.Errorf("missing seed Kubernetes scope")
	}
	pin := guardPinName(ref)
	for _, item := range []struct{ group, resource, verb, name string }{
		{"", "configmaps", "create", ""},
		{"", "configmaps", "get", pin},
		{"rhiza.mrchypark.dev", "rhizaclusters/status", "update", ref.Name},
	} {
		if err := guardAccess(ctx, k, item.group, item.resource, item.verb, item.name); err != nil {
			return err
		}
	}
	var cm object
	err := k.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/configmaps/"+pin, &cm)
	if err == nil {
		if cm["immutable"] == true && nested(cm, "metadata", "deletionTimestamp") == nil &&
			str(nested(cm, "data", "assignment")) == hashJSON(assignment) &&
			validInitDigest(str(nested(cm, "data", "anchor"))) {
			return nil
		}
		return fmt.Errorf("seed anchor ConfigMap %s already exists with a different assignment", pin)
	}
	if !apiNotFound(err) {
		return fmt.Errorf("check seed anchor ConfigMap %s: %w", pin, err)
	}
	return nil
}

// materializeV1Alpha2SeedArchive forks a verified, already-sealed, anchor-pinned
// object-store prefix into the fresh target cluster's isolated namespace without
// mutating or sealing sourcePrefix. Callers must re-verify bootstrap members and
// Deployment RV, then call installSeedPin before committing genesis authority.
//
// It is idempotent across operator retries: if the target prefix already holds
// the verified generation anchor for this exact seed operation, it skips
// re-replaying.
func materializeV1Alpha2SeedArchive(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, spec V1Alpha2ClusterSpec, profile V1Alpha2RuntimeProfile, assignment V1Alpha2ApplicationInitPlan, bootstrap V1Alpha2BootstrapPlan) ([32]byte, error) {
	var zero [32]byte
	if err := validateV1Alpha2SeedSpec(spec); err != nil {
		return zero, err
	}
	if err := verifySeedPreconditions(ctx, kube, ref, assignment); err != nil {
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
	if srcAnchor.TargetMembership.Durability != string(bootstrap.Durability) {
		return zero, fmt.Errorf("seed source durability %q differs from target %q", srcAnchor.TargetMembership.Durability, bootstrap.Durability)
	}
	wantCodec := guardArchiveCodec(profile)
	if srcAnchor.TargetMembership.ArchiveCodec != wantCodec {
		return zero, fmt.Errorf("seed source archive codec %q differs from target profile %q", srcAnchor.TargetMembership.ArchiveCodec, wantCodec)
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
	targetMembership.ArchiveCodec = wantCodec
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
		ReadOnlySealedSource:          true,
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

		// Require sourcePrefix to ALREADY be sealed (retired/offline). Seed
		// never seals or mutates sourcePrefix so an active serving cluster
		// cannot be accidentally fenced, and retired DR prefixes can be seeded
		// deterministically and safely.
		if err := archive.CheckUnsealed(ctx); err == nil {
			return zero, fmt.Errorf("seed source archive is not sealed; refuse to seed from an unsealed or active prefix")
		} else if !errors.Is(err, recovery.ErrArchiveSealed) {
			return zero, fmt.Errorf("check seed source seal: %w", err)
		}

		if err := recovery.VerifyManagedForkSource(ctx, bucket, forkOpts); err != nil {
			return zero, fmt.Errorf("verify immutable seed source: %w", err)
		}
		view, err := recovery.OpenReadOnlyViewForApplicationProtocol(ctx, bucket, seed.SourcePrefix, 1, sourceBootstrap, policy, window, assignment.ApplicationProtocol, reconfig, graphIndexes...)
		if err != nil {
			return zero, fmt.Errorf("open sealed seed source: %w", err)
		}
		if view.Tip() == 0 {
			return zero, fmt.Errorf("empty seed source archive")
		}
		if err := rehearseBeforeAck(ctx, view, policy, window); err != nil {
			return zero, fmt.Errorf("rehearse seed restore: %w", err)
		}
		forkOpts.SealedSourceView = view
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
	return anchorHash, nil
}

func installSeedPin(ctx context.Context, k *Kubernetes, p V1Alpha2RuntimeProfile, t V1Alpha2BeforeAckTarget, hash [32]byte) error {
	if hash == ([32]byte{}) {
		return fmt.Errorf("missing verified seed anchor")
	}
	if !p.HasGuardProfile() {
		return fmt.Errorf("genesisIntent Seed requires a guard-only runtime profile")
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
	guarded, pin, err := ManagedGenerationGuard(ctx, k, t.Ref, p, t.Assignment, p.GuardVersion())
	if err != nil {
		return err
	}
	if !guarded || pin != hash {
		return fmt.Errorf("immutable seed anchor pin mismatch")
	}
	return nil
}
