package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"path"
	"slices"
	"time"

	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

// ManagedSQLWriteChecker must check the exact live pending request, not just
// general readiness. Only the private SQL host implements this boundary.
type ManagedSQLWriteChecker interface {
	ValidateManagedSQLWrite(context.Context, ManagedStartupIdentity, ManagedRuntimeState, network.ExecuteRequest) error
}

// ManagedSQLRecoveryChecker authorizes learning the exact pending original,
// not submitting it or admitting a new application write.
type ManagedSQLRecoveryChecker interface {
	ValidateManagedSQLRecovery(context.Context, ManagedStartupIdentity, network.ExecuteRequest) error
}

// ManagedSQLReadChecker validates live local-read authority without a quorum
// round or the active-write reservation exception.
type ManagedSQLReadChecker interface {
	ValidateManagedSQLRead(context.Context, ManagedStartupIdentity, ManagedRuntimeState) error
}

type ManagedPeerLearnChecker interface {
	ValidateManagedPeerLearn(context.Context, ManagedStartupIdentity) error
}

type managedInitialCatchUpChecker interface {
	ValidateManagedInitialCatchUp(context.Context, ManagedStartupIdentity) error
}

// WaitForManagedInitialCatchUp waits only for this runtime's first successful
// catch-up, with its peer/control workers left running. When it actually waits,
// it checks runtime and live startup authority before and after that wait.
// An already-completed signal checks runtime/cancellation and leaves authority
// to ordinary admission; it does not repeat fresh-bootstrap validation.
// It does not perform application admission or reinterpret later readiness
// failures: the caller must still use the ordinary request path afterward.
func (n *Node) WaitForManagedInitialCatchUp(ctx context.Context) error {
	_, ctx, release, err := n.borrowInternalApplication(ctx)
	if err != nil {
		return err
	}
	defer release()
	if n.initialCatchUpDone == nil || n.managedStartup.Checker == nil {
		return fmt.Errorf("managed initial catch-up signal unavailable")
	}
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	waited := false
	checkAuthority := func() error {
		checker, ok := n.managedStartup.Checker.(managedInitialCatchUpChecker)
		if !ok {
			return fmt.Errorf("managed initial catch-up authority checker unavailable")
		}
		return checker.ValidateManagedInitialCatchUp(ctx, n.managedStartup.Identity)
	}
	for {
		if _, err := n.checkInternalApplicationRuntime(ctx); err != nil {
			return err
		}
		select {
		case <-n.initialCatchUpDone:
			if waited {
				if err := checkAuthority(); err != nil {
					return err
				}
			}
			return ctx.Err()
		default:
		}
		if err := checkAuthority(); err != nil {
			return err
		}
		waited = true
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-n.initialCatchUpDone:
			// Recheck the runtime and authority before returning to admission.
		case <-ticker.C:
		}
	}
}

func (n *Node) managedLearnReady() bool {
	// Client catch-up readiness is separate from accepting a certified peer
	// decision: the latter can be needed to resolve a recorded slot. Keep the
	// verified managed runtime and live authority gates, while ordinary client
	// traffic remains gated by n.ready and the admission checks.
	if !n.opened.Load() || !n.managedPeerVerified.Load() {
		log.Printf("managed QUIC Learned refused stage=runtime opened=%t verified=%t", n.opened.Load(), n.managedPeerVerified.Load())
		return false
	}
	if n.internalApplicationProfile() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := n.checkInternalApplicationRuntime(ctx)
		return err == nil
	}
	checker, ok := n.managedStartup.Checker.(ManagedPeerLearnChecker)
	if !ok {
		return n.Ready()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := checker.ValidateManagedPeerLearn(ctx, n.managedStartup.Identity); err != nil {
		log.Printf("managed QUIC Learned refused stage=live-authority error_type=%T", err)
		return false
	}
	return true
}

func (n *Node) CheckManagedLocalRead(ctx context.Context) error {
	if n.internalApplicationProfile() {
		_, scoped, release, err := n.borrowInternalApplication(ctx)
		if err != nil {
			return err
		}
		defer release()
		ctx = scoped
	}
	return n.checkManagedLocalReadBorrowed(ctx)
}

// Internal callers hold the application borrow through the entire read.
// Recheck the live runtime and projection without nesting a second lifetime
// around this check. Standalone callers must use CheckManagedLocalRead.
func (n *Node) checkManagedLocalReadBorrowed(ctx context.Context) error {
	if n.internalApplicationProfile() {
		if _, err := n.checkInternalApplicationRuntime(ctx); err != nil {
			return err
		}
		if !n.managedInitiallyAdmitted.Load() {
			return network.ErrNotReady
		}
		if err := n.waitForManagedLocalReadVoter(ctx); err != nil {
			return err
		}
		if err := n.material.ValidateManagedLocalSchema(ctx); err != nil {
			return err
		}
		if n.materializationPolicy() == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
			if !n.managedGraphInitialRootComplete() {
				return network.ErrNotReady
			}
			return n.material.ProjectionReadable(ctx)
		}
		return nil
	}
	if _, err := n.managedStateWithContext(ctx); err != nil {
		return err
	}
	if !n.managedInitiallyAdmitted.Load() {
		if err := n.AdmitManaged(ctx); err != nil {
			return err
		}
	}
	if !n.core.IsVoter() {
		return network.ErrNotReady
	}
	state, err := n.managedRuntimeStateWithContext(ctx)
	if err != nil {
		return err
	}
	checker, ok := n.managedStartup.Checker.(ManagedSQLReadChecker)
	if !ok {
		return network.ErrNotReady
	}
	return checker.ValidateManagedSQLRead(ctx, n.managedStartup.Identity, state)
}

type ManagedSQLSnapshot struct {
	Application materializer.SQLApplicationState
	Runtime     ManagedRuntimeState
}

func (n *Node) managedSQLBucket(ctx context.Context) (*objectstore.MeteredBucket, error) {
	c := n.config
	provider := objectstore.Provider(c.ObjStoreProvider)
	if provider == "" {
		provider = objectstore.ProviderS3
	}
	return objectstore.NewBucketForNamespace(ctx, objectstore.Config{
		Provider: provider, FilesystemDir: c.ObjStoreDir, Prefix: c.ObjStorePrefix,
		Endpoint: c.ObjStoreEndpoint, Bucket: c.ObjStoreBucket, Region: c.ObjStoreRegion, Insecure: c.ObjStoreInsecure, MaxRetries: c.ObjStoreRetries,
		AccessKey: c.ObjStoreAccessKey, SecretKey: c.ObjStoreSecretKey, SessionToken: c.ObjStoreSessionToken,
		ServiceAccount: c.ObjStoreServiceAccount, AzureTenantID: c.ObjStoreAzureTenantID, AzureClientID: c.ObjStoreAzureClientID, AzureClientSecret: c.ObjStoreAzureClientSecret,
		AzureStorageAccount: c.ObjStoreAzureStorageAccount, AzureStorageAccountKey: c.ObjStoreAzureStorageAccountKey, AzureConnectionString: c.ObjStoreAzureConnectionString, AzureUserAssignedID: c.ObjStoreAzureUserAssignedID,
	}, path.Join(c.ObjStorePrefix, string(c.ClusterID)))
}

func (n *Node) managedSQLScope(i ManagedStartupIdentity) ([]byte, string, error) {
	policy, _, err := types.ManagedApplicationPolicy(i.ApplicationProtocol)
	if err != nil {
		return nil, "", err
	}
	if managedSQLKVPolicy(policy) && (i.Member.Generation != 0 || i.EvidenceFormat != i.ApplicationProtocol) {
		return nil, "", fmt.Errorf("unsupported managed application generation or evidence format")
	}
	source, _, err := n.preparedBindingDigestsForProtocol(i.ApplicationProtocol)
	if err != nil || source != i.PhysicalBinding {
		return nil, "", errors.Join(fmt.Errorf("initial SQL physical binding mismatch"), err)
	}
	common, err := n.ManagedBootstrapPlanDigestForProtocol(source, i.EvidenceFormat, i.ApplicationProtocol)
	if err != nil || common != i.BootstrapPlanDigest {
		return nil, "", errors.Join(fmt.Errorf("initial SQL bootstrap binding mismatch"), err)
	}
	b, err := json.Marshal(struct {
		Version                                                                                                                              int
		ClusterUID, AssignmentID, IntentHash, DeploymentUID, StorageID, PhysicalBinding, BootstrapPlanDigest, EvidenceFormat, FinalNamespace string
		Generation                                                                                                                           int64
	}{1, i.Member.ClusterUID, i.AssignmentID, i.IntentHash, i.Member.DeploymentUID, i.StorageID, i.PhysicalBinding, i.BootstrapPlanDigest, i.EvidenceFormat, path.Join(n.config.ObjStorePrefix, string(n.config.ClusterID)), i.Member.Generation})
	return b, path.Join(n.config.ObjStorePrefix, string(n.config.ClusterID)), err
}

// PrepareManagedSQLSource creates/verifies exact birth intent, not prefix-wide
// empty proof or execution ownership. The host separately requires canonical
// never-reserved history; all managed writers have fixed disjoint namespaces.
func (n *Node) PrepareManagedSQLSource(ctx context.Context, i ManagedStartupIdentity, allowNew bool) (empty bool, resultErr error) {
	want, prefix, err := n.managedSQLScope(i)
	if err != nil {
		return false, err
	}
	bucket, err := n.managedSQLBucket(ctx)
	if err != nil {
		return false, err
	}
	defer func() { resultErr = errors.Join(resultErr, bucket.Close()) }()
	key := path.Join(prefix, "voters/managed-sql-initialization.json")
	got, err := readVoterRegistration(ctx, bucket, key)
	if err != nil {
		return false, err
	}
	if got == nil {
		if !allowNew {
			return false, fmt.Errorf("managed SQL initialization provenance is missing")
		}
		notEmpty := errors.New("existing source cannot be initialized as a new SQL namespace")
		if err := bucket.Iter(ctx, prefix+"/", func(string) error { return notEmpty }, objstore.WithRecursiveIter()); err != nil {
			if !errors.Is(err, notEmpty) {
				return false, err
			}
			// Another initial member may have recorded the same birth intent
			// since our GET. This is exact record readback, not a prefix claim.
			claimed, readErr := readVoterRegistration(ctx, bucket, key)
			if readErr != nil || !bytes.Equal(claimed, want) {
				return false, errors.Join(err, readErr)
			}
		}
		if !slices.Contains(bucket.SupportedObjectUploadOptions(), objstore.IfNotExists) {
			return false, fmt.Errorf("initial SQL namespace requires conditional writes")
		}
		if err := matchVoterRegistration(ctx, bucket, key, want, nil); err != nil {
			return false, err
		}
	} else if !bytes.Equal(got, want) {
		return false, fmt.Errorf("initial SQL namespace belongs to another assignment")
	}
	started, err := readVoterRegistration(ctx, bucket, path.Join(prefix, "voters/managed-sql-application-start.json"))
	if err != nil {
		return false, err
	}
	if started != nil && !bytes.Equal(started, want) {
		return false, fmt.Errorf("application-start binding mismatch")
	}
	head, err := bucket.Exists(ctx, path.Join(prefix, "archive/head.bin"))
	if err != nil {
		return false, err
	}
	return started == nil && !head, nil
}

func (n *Node) ManagedArchiveAvailable(ctx context.Context) (bool, error) {
	bucket, err := n.managedSQLBucket(ctx)
	if err != nil {
		return false, err
	}
	exists, checkErr := bucket.Exists(ctx, path.Join(n.config.ObjStorePrefix, string(n.config.ClusterID), "archive/head.bin"))
	return exists, errors.Join(checkErr, bucket.Close())
}

// VerifyManagedSQLFreshSource checks the exact birth and retained source before
// E0. It does not replace the host's canonical never-reserved history check.
func (n *Node) VerifyManagedSQLFreshSource(ctx context.Context, i ManagedStartupIdentity) (resultErr error) {
	want, prefix, err := n.managedSQLScope(i)
	if err != nil {
		return err
	}
	bucket, err := n.managedSQLBucket(ctx)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, bucket.Close()) }()
	got, err := readVoterRegistration(ctx, bucket, path.Join(prefix, "voters/managed-sql-initialization.json"))
	if err != nil {
		return err
	}
	if !bytes.Equal(got, want) {
		return fmt.Errorf("exact once-new SQL namespace provenance required")
	}
	started, err := readVoterRegistration(ctx, bucket, path.Join(prefix, "voters/managed-sql-application-start.json"))
	if err != nil {
		return err
	}
	if started != nil {
		return fmt.Errorf("application-start history prevents fresh SQL initialization")
	}
	exists, err := bucket.Exists(ctx, path.Join(prefix, "archive/head.bin"))
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	source, err := objectstore.BindReadOnlyNamespace(bucket, prefix)
	if err != nil {
		return err
	}
	var view *recovery.ReadOnlyView
	if isManagedAppendOnlyProtocol(n.managedApplicationProtocol()) {
		view, err = recovery.OpenReadOnlyViewForApplicationProtocol(ctx, source, prefix, 1, *n.loadClusterConfig(), n.materializationPolicy(), n.receiptWindow(), n.managedApplicationProtocol(), n.config.EnableReconfiguration)
	} else {
		view, err = recovery.OpenReadOnlyViewForPolicyWithReconfiguration(ctx, source, prefix, 1, *n.loadClusterConfig(), n.materializationPolicy(), n.receiptWindow(), n.config.EnableReconfiguration)
	}
	if err != nil {
		return err
	}
	if view.Base() != 0 {
		return fmt.Errorf("existing source base prevents fresh SQL initialization")
	}
	for _, v := range view.Decisions() {
		if err := managedSQLControlOnly(v.Value); err != nil {
			return err
		}
	}
	return nil
}

func managedSQLControlOnly(value []byte) error {
	if len(value) == 0 {
		return nil
	}
	_, schedule, e1 := types.DecodeLeaderSchedule(value)
	barrier, e2 := types.DecodeReadBarrier(value)
	_, seal, e3 := types.DecodeCheckpointSeal(value)
	reconfig, e4 := types.DecodeReconfiguration(value)
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil || !(schedule || barrier || seal || reconfig) {
		return fmt.Errorf("application source history prevents fresh SQL initialization")
	}
	return nil
}

// verifyManagedGraphBootstrapControl checks the exact imported, untrimmed
// prefix. A published READ is not application-start history, and this check
// grants no permission to serve application operations without a QCKP.
func (n *Node) verifyManagedGraphBootstrapControl(ctx context.Context, tip quepaxa.Slot) error {
	i := n.managedStartup.Identity
	checker, ok := n.managedStartup.Checker.(managedGraphBootstrapChecker)
	if !ok || i.ApplicationProtocol != sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol ||
		i.Member.Generation != 0 || n.config.Learner != nil || n.managedStartup.Prepared != nil || !n.core.IsVoter() ||
		n.archive == nil || n.archive.Sealed() || tip == 0 || n.archive.Tip() != tip {
		return fmt.Errorf("managed Graph control bootstrap requires an original and its complete published prefix")
	}
	want, prefix, err := n.managedSQLScope(i)
	if err != nil {
		return err
	}
	birth, err := readVoterRegistration(ctx, n.bucket, path.Join(prefix, "voters/managed-sql-initialization.json"))
	if err != nil || !bytes.Equal(birth, want) {
		return errors.Join(fmt.Errorf("managed Graph control bootstrap provenance changed"), err)
	}
	started, err := readVoterRegistration(ctx, n.bucket, path.Join(prefix, "voters/managed-sql-application-start.json"))
	if err != nil {
		return err
	}
	if started != nil {
		return fmt.Errorf("managed Graph control bootstrap cannot cross application start")
	}
	for slot := quepaxa.Slot(1); slot <= tip; slot++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		decision, found := n.core.CertifiedValue(slot)
		barrier, err := types.DecodeReadBarrier(decision.Value)
		if !found || len(decision.Certificate) == 0 || err != nil || !barrier {
			return fmt.Errorf("managed Graph control bootstrap requires a certified READ prefix")
		}
	}
	return checker.ValidateManagedGraphBootstrapControl(ctx, i)
}

// InspectManagedSQL rejects histories outside this bounded SQL-only host. An
// unresolved recorder is never empty-state proof, even when SQLite is empty.
func (n *Node) InspectManagedSQL(ctx context.Context, fresh bool) (ManagedSQLSnapshot, error) {
	return n.inspectManagedSQL(ctx, fresh, false)
}

// InspectManagedSQLRead verifies only the materializer's actual applied,
// certified prefix. It neither replays nor consumes an undecided suffix.
func (n *Node) InspectManagedSQLRead(ctx context.Context) (ManagedSQLSnapshot, error) {
	return n.inspectManagedSQL(ctx, false, true)
}

func (n *Node) inspectManagedSQL(ctx context.Context, fresh, localRead bool) (ManagedSQLSnapshot, error) {
	if n.materializationPolicy() != sqlpolicy.LegacyMaterializationPolicy {
		return ManagedSQLSnapshot{}, fmt.Errorf("mixed runtime requires mixed application evidence")
	}
	digest, empty, runtime, err := n.inspectManagedApplication(ctx, fresh, localRead)
	return ManagedSQLSnapshot{Application: materializer.SQLApplicationState{Digest: digest, FreshEmpty: empty}, Runtime: runtime}, err
}

type ManagedKVSnapshot struct {
	Application materializer.ManagedApplicationState
	Runtime     ManagedRuntimeState
}

// InspectManagedKV is mixed evidence only, not public request status or ACK.
func (n *Node) InspectManagedKV(ctx context.Context, fresh bool) (ManagedKVSnapshot, error) {
	return n.inspectManagedKV(ctx, fresh, false)
}

func (n *Node) InspectManagedKVRead(ctx context.Context) (ManagedKVSnapshot, error) {
	return n.inspectManagedKV(ctx, false, true)
}

func (n *Node) inspectManagedKV(ctx context.Context, fresh, localRead bool) (ManagedKVSnapshot, error) {
	if !managedSQLKVPolicy(n.materializationPolicy()) {
		return ManagedKVSnapshot{}, fmt.Errorf("mixed evidence requires the mixed application profile")
	}
	digest, empty, runtime, err := n.inspectManagedApplication(ctx, fresh, localRead)
	return ManagedKVSnapshot{Application: materializer.ManagedApplicationState{Digest: digest, FreshEmpty: empty}, Runtime: runtime}, err
}

func (n *Node) inspectApplicationState(ctx context.Context, m *materializer.Materializer) ([32]byte, bool, error) {
	if managedSQLKVPolicy(n.materializationPolicy()) {
		if m.MaterializationPolicy() != n.materializationPolicy() {
			return [32]byte{}, false, sqlpolicy.ErrIncompatible
		}
		state, err := m.InspectManagedApplicationState(ctx)
		return state.Digest, state.FreshEmpty, err
	}
	state, err := m.InspectSQLApplicationState(ctx)
	return state.Digest, state.FreshEmpty, err
}

// This reports only the inspector's observed progress, never application data.
func managedEvidenceRuntimeDiagnostic(reason string, before, after ManagedRuntimeState, err error) string {
	if err == nil {
		return ""
	}
	switch reason {
	case "unresolved_history":
		return fmt.Sprintf("MANAGED_EVIDENCE_RUNTIME_FAILURE reason=%s recorded=%d certified=%d applied=%d", reason, before.RecorderTip, before.CertifiedTip, before.AppliedTip)
	case "fresh_genesis_progress", "snapshot_changed", "initial_cut_progress", "initial_cut_authority", "initial_cut_anchor_or_history":
		return fmt.Sprintf("MANAGED_EVIDENCE_RUNTIME_FAILURE reason=%s before_recorded=%d before_certified=%d before_applied=%d after_recorded=%d after_certified=%d after_applied=%d", reason, before.RecorderTip, before.CertifiedTip, before.AppliedTip, after.RecorderTip, after.CertifiedTip, after.AppliedTip)
	default:
		return ""
	}
}
func logManagedEvidenceRuntimeFailure(reason string, before, after ManagedRuntimeState, err error) error {
	if line := managedEvidenceRuntimeDiagnostic(reason, before, after, err); line != "" {
		log.Print(line)
	}
	return err
}

type managedInitialAdmissionCut struct {
	state   ManagedRuntimeState
	prefix  [32]byte
	floor   quepaxa.Slot
	root    [32]byte
	hasRoot bool
}

func (n *Node) initialAdmissionCutCurrent(cut managedInitialAdmissionCut, state ManagedRuntimeState) bool {
	floor, root, hasRoot := n.core.RecoveryRoot()
	prefix, ok := n.core.PrefixHash(quepaxa.Slot(cut.state.CertifiedTip))
	if cut.state.CertifiedTip == 0 {
		ok = cut.floor == 0 && !cut.hasRoot && cut.prefix == ([32]byte{})
		prefix = [32]byte{}
	}
	return state.WALIdentity == cut.state.WALIdentity && state.ExistingRegisteredWAL == cut.state.ExistingRegisteredWAL &&
		state.CertifiedTip == cut.state.CertifiedTip && state.AppliedTip == cut.state.AppliedTip &&
		state.RecorderTip >= cut.state.RecorderTip && floor == cut.floor && root == cut.root && hasRoot == cut.hasRoot && ok && prefix == cut.prefix
}

// A later certified/applied observation is not admission evidence. Only an
// unchanged original anchor and monotonic progress permit a full new check.
func (n *Node) initialAdmissionProgress(cut managedInitialAdmissionCut, before, after ManagedRuntimeState) bool {
	return n.initialAdmissionCutCurrent(cut, before) &&
		(after.CertifiedTip > before.CertifiedTip || after.AppliedTip > before.AppliedTip) &&
		before.WALIdentity == after.WALIdentity && before.ExistingRegisteredWAL == after.ExistingRegisteredWAL &&
		before.CertifiedTip <= after.CertifiedTip && before.AppliedTip <= after.AppliedTip &&
		before.RecorderTip <= after.RecorderTip && before.AppliedTip <= before.CertifiedTip && after.AppliedTip <= after.CertifiedTip
}

// ValidateManagedInitialAdmission checks the caller's already-resolved initial
// cut. It admits no operation and never treats a later recorder ISR as certified.
func (n *Node) ValidateManagedInitialAdmission(ctx context.Context, identity ManagedStartupIdentity, state ManagedRuntimeState) error {
	binding, ctx, release, err := n.borrowInternalApplication(ctx)
	if err != nil {
		return err
	}
	defer release()
	if !isManagedAppendOnlyProtocol(n.managedApplicationProtocol()) || binding.identity != identity || state.WALIdentity == "" || state.AppliedTip != state.CertifiedTip || state.RecorderTip > state.CertifiedTip {
		return fmt.Errorf("initial admission lacks its resolved runtime cut")
	}
	cut := managedInitialAdmissionCut{state: state}
	cut.floor, cut.root, cut.hasRoot = n.core.RecoveryRoot()
	var ok bool
	cut.prefix, ok = n.core.PrefixHash(quepaxa.Slot(state.CertifiedTip))
	if state.CertifiedTip == 0 {
		ok = cut.floor == 0 && !cut.hasRoot
		cut.prefix = [32]byte{}
	}
	if !ok || uint64(cut.floor) > state.CertifiedTip {
		return fmt.Errorf("initial admission certified prefix is unavailable")
	}
	_, _, runtime, err := n.inspectManagedApplicationAtCut(ctx, false, false, &cut)
	if err != nil {
		return err
	}
	if n.materializationPolicy() == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		if _, err := n.material.ManagedGraphHistory(ctx); err != nil {
			return errors.Join(fmt.Errorf("Graph lineage changed or is not fresh"), err)
		}
	}
	current, err := n.checkInternalApplicationRuntime(ctx)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if runtime.WALIdentity != state.WALIdentity || binding != n.internalApplication.Load() || binding.identity != identity || binding.lifetime == nil || binding.lifetime.Err() != nil || !n.core.IsVoter() {
		return logManagedEvidenceRuntimeFailure("initial_cut_authority", runtime, current, fmt.Errorf("initial admission authority changed"))
	}
	if !n.initialAdmissionCutCurrent(cut, current) {
		if n.initialAdmissionProgress(cut, runtime, current) {
			return logManagedEvidenceRuntimeFailure("initial_cut_progress", runtime, current, ErrManagedAdmissionSnapshotChanged)
		}
		return logManagedEvidenceRuntimeFailure("initial_cut_anchor_or_history", runtime, current, fmt.Errorf("initial admission runtime cut changed"))
	}
	return ctx.Err()
}

func (n *Node) inspectManagedApplication(ctx context.Context, fresh, localRead bool) ([32]byte, bool, ManagedRuntimeState, error) {
	return n.inspectManagedApplicationAtCut(ctx, fresh, localRead, nil)
}

// ErrGuardedFreshInspectionAdvanced invalidates an empty guarded SQL genesis
// inspection. It is neither an admission proof nor permission to publish E0.
var ErrGuardedFreshInspectionAdvanced = errors.New("guarded fresh inspection advanced beyond empty genesis")

// A peer can consume E0 and start applying SQL during an empty inspection.
// Never classify recorder-only motion, a changed anchor or a restart this way.
func (n *Node) guardedGenesisAdvanced(binding *internalApplicationBinding, before, after ManagedRuntimeState) bool {
	start := n.managedStartup
	if binding == nil || start == nil || !start.ExperimentalGenerationGuard ||
		start.Identity.ApplicationProtocol != sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol ||
		n.config.ObjStoreDurability != types.ObjectStoreDurabilityBeforeAck ||
		!start.BootstrapMember || !start.Identity.Fresh || start.Prepared != nil || len(start.RepairOrigin) != 0 ||
		start.RecoveryAnchorHash != ([32]byte{}) || before.ExistingRegisteredWAL {
		return false
	}
	if n.internalApplication.Load() != binding || binding.identity != start.Identity ||
		binding.lifetime == nil || binding.lifetime.Err() != nil || !n.core.IsVoter() {
		return false
	}
	return before.CertifiedTip == 0 && after.AppliedTip > 0 && after.RecorderTip == after.CertifiedTip &&
		n.initialAdmissionProgress(managedInitialAdmissionCut{state: before}, before, after)
}

func (n *Node) inspectManagedApplicationAtCut(ctx context.Context, fresh, localRead bool, initial *managedInitialAdmissionCut) (digest [32]byte, empty bool, runtime ManagedRuntimeState, resultErr error) {
	var binding *internalApplicationBinding
	if n.internalApplicationProfile() {
		borrowed, scoped, release, err := n.borrowInternalApplication(ctx)
		if err != nil {
			return [32]byte{}, false, ManagedRuntimeState{}, err
		}
		defer release()
		binding = borrowed
		ctx = scoped
	}
	// Keep one certified-prefix/adoption check for both evidence domains.
	fail := func(err error) ([32]byte, bool, ManagedRuntimeState, error) {
		return [32]byte{}, false, ManagedRuntimeState{}, err
	}
	if _, err := n.managedStateWithContext(ctx); err != nil {
		return fail(err)
	}
	if !localRead {
		if err := n.replayLocalDecisions(ctx); err != nil {
			return fail(err)
		}
	}
	n.replayMu.Lock()
	defer n.replayMu.Unlock()
	before, err := n.managedRuntimeStateWithContext(ctx)
	if err != nil {
		return fail(err)
	}
	floor := n.core.CompactionFloor()
	if fresh && managedSQLKVPolicy(n.materializationPolicy()) && floor != 0 {
		return fail(fmt.Errorf("compacted application history is not fresh-state proof"))
	}
	if n.managedStartup.RecoveryAnchorHash != ([32]byte{}) {
		b := n.managedStartup.recoveryBase
		base, root, ok := n.core.RecoveryRoot()
		prefix, known := n.core.PrefixHash(base)
		if !ok || !known || base == 0 || base != floor || base != b.Index || root != b.RootHash ||
			prefix != b.PrefixHash || n.core.GenerationAnchorHash() != b.AnchorHash || b.AnchorHash != n.managedStartup.RecoveryAnchorHash ||
			before.AppliedTip < uint64(base) || before.CertifiedTip < uint64(base) {
			return fail(fmt.Errorf("managed restored runtime no longer covers its verified generation base"))
		}
	} else if floor > 0 {
		adoption := n.managedStartup.verifiedAdoption
		if adoption == nil || adoption.BaseSeal == nil || adoption.WALIdentity != before.WALIdentity {
			return fail(fmt.Errorf("managed host requires a verified prepared checkpoint adoption"))
		}
		base, root, ok := n.core.RecoveryRoot()
		prefix, prefixOK := n.core.PrefixHash(adoption.BaseSeal.Index)
		adoptedPrefix, adoptedOK := n.core.PrefixHash(adoption.Tip)
		membership, membershipErr := n.core.MembershipHistory()
		if !ok || base != adoption.BaseSeal.Index || root != adoption.BaseSeal.RootHash || !prefixOK || prefix != adoption.BaseSeal.PrefixHash || !adoptedOK || adoptedPrefix != adoption.PrefixHash || n.core.Tip() < adoption.Tip || membershipErr != nil || adoption.Membership == nil || !membershipHistoryHasPrefix(*adoption.Membership, membership) {
			return fail(errors.Join(fmt.Errorf("managed host checkpoint adoption no longer matches actual WAL"), membershipErr))
		}
	}
	resolved := before.WALIdentity != "" && before.AppliedTip <= before.CertifiedTip && (localRead || before.RecorderTip <= before.CertifiedTip && before.AppliedTip == before.CertifiedTip)
	if initial != nil && !fresh && !localRead {
		resolved = n.initialAdmissionCutCurrent(*initial, before)
	}
	if !resolved {
		if initial != nil && !fresh && !localRead {
			if err := ctx.Err(); err != nil {
				return fail(err)
			}
			identityMatches := binding != nil && binding == n.internalApplication.Load() && binding.identity == n.managedStartup.Identity &&
				binding.lifetime != nil && binding.lifetime.Err() == nil && n.core.IsVoter() &&
				before.WALIdentity == initial.state.WALIdentity && before.ExistingRegisteredWAL == initial.state.ExistingRegisteredWAL
			anchorMatches := n.initialAdmissionCutCurrent(*initial, initial.state)
			progress := identityMatches && n.initialAdmissionProgress(*initial, initial.state, before)
			log.Printf("MANAGED_INITIAL_INSPECTION_CHANGE before_cut_progress=%t anchor_matches=%t identity_matches=%t", progress, anchorMatches, identityMatches)
			if progress {
				return fail(logManagedEvidenceRuntimeFailure("snapshot_changed", initial.state, before, ErrManagedAdmissionSnapshotChanged))
			}
		}
		return fail(logManagedEvidenceRuntimeFailure("unresolved_history", before, ManagedRuntimeState{}, fmt.Errorf("managed host requires registered, resolved history")))
	}
	from := floor + 1
	for uint64(from) <= before.AppliedTip {
		values, _, err := n.core.DecisionsFrom(from, 256)
		if err != nil || len(values) == 0 {
			return fail(fmt.Errorf("managed history unavailable: %w", err))
		}
		for _, v := range values {
			if uint64(v.Slot) > before.AppliedTip {
				break
			}
			if uint64(v.Slot) == before.AppliedTip {
				if err := n.material.ValidateTip(before.AppliedTip, v.Value); err != nil {
					return fail(err)
				}
			}
			if len(v.Value) != 0 {
				if managedSQLKVPolicy(n.materializationPolicy()) {
					if err := n.validateExecutionPolicy(v.Value); err != nil {
						return fail(err)
					}
					if fresh {
						if err := managedSQLControlOnly(v.Value); err != nil {
							return fail(err)
						}
					}
					from = v.Slot + 1
					continue
				}
				_, sql, err := types.DecodeSQLBatch(v.Value)
				if err != nil || sql && fresh {
					return fail(fmt.Errorf("application history prevents fresh SQL initialization"))
				}
				if !sql {
					_, schedule, e1 := types.DecodeLeaderSchedule(v.Value)
					barrier, e2 := types.DecodeReadBarrier(v.Value)
					_, seal, e3 := types.DecodeCheckpointSeal(v.Value)
					reconfig, e4 := types.DecodeReconfiguration(v.Value)
					if e1 != nil || e2 != nil || e3 != nil || e4 != nil || !(schedule || barrier || seal || reconfig) {
						return fail(fmt.Errorf("non-SQL application history"))
					}
				}
			}
			from = v.Slot + 1
		}
	}
	digest, empty, err = n.inspectApplicationState(ctx, n.material)
	if err != nil {
		return fail(err)
	}
	if fresh && !empty {
		return fail(fmt.Errorf("application state is not fresh empty"))
	}
	after, err := n.managedRuntimeStateWithContext(ctx)
	if err != nil {
		return fail(err)
	}
	unchanged := before == after
	if initial != nil && !fresh && !localRead {
		unchanged = n.initialAdmissionCutCurrent(*initial, before) && n.initialAdmissionCutCurrent(*initial, after)
	}
	if !unchanged {
		if initial != nil && !fresh && !localRead && n.initialAdmissionProgress(*initial, before, after) {
			return fail(logManagedEvidenceRuntimeFailure("snapshot_changed", before, after, ErrManagedAdmissionSnapshotChanged))
		}
		if fresh && !localRead && initial == nil && ctx.Err() == nil && n.guardedGenesisAdvanced(binding, before, after) {
			return fail(logManagedEvidenceRuntimeFailure("fresh_genesis_progress", before, after, ErrGuardedFreshInspectionAdvanced))
		}
		return fail(logManagedEvidenceRuntimeFailure("snapshot_changed", before, after, fmt.Errorf("history changed during application inspection")))
	}
	return digest, empty, before, nil
}

// Only the two local pre-proposal observations below may request a new
// admission round. In particular, a wrapped or joined error is never enough.
type migrationAdmissionPending struct{ cause error }

func (e *migrationAdmissionPending) Error() string { return e.cause.Error() }
func (e *migrationAdmissionPending) Unwrap() error { return e.cause }

func waitGuardedMigration(ctx context.Context, check func(context.Context) error) error {
	// Bound the wait even for applications using a process-lifetime context.
	// Each round needs a new quorum check and live generation check.
	for round := 0; ; round++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := check(ctx)
		if err == nil {
			return ctx.Err()
		}
		pending, ok := err.(*migrationAdmissionPending)
		if !ok {
			return err
		}
		if round == 25 || errors.Is(err, network.ErrCommitUnknown) {
			return pending.cause
		}
		if round == 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
		}
		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (n *Node) admitManagedSQLWrite(ctx context.Context) error {
	if err := n.admitInternalApplication(ctx); err != nil {
		return err
	}
	return n.recordManagedApplicationStart(ctx)
}

func (n *Node) ExecuteManagedSQL(ctx context.Context, req network.ExecuteRequest) (network.ExecuteResponse, error) {
	if n.internalApplicationProfile() {
		_, scoped, release, err := n.borrowInternalApplication(ctx)
		if err != nil {
			return network.ExecuteResponse{}, err
		}
		defer release()
		ctx = scoped
	}
	if n.internalApplicationProfile() {
		if err := network.ValidateExecuteRequest(req); err != nil {
			return network.ExecuteResponse{}, err
		}
		var err error
		if req.Migration != nil && n.managedStartup != nil && n.managedStartup.ExperimentalGenerationGuard &&
			n.config.ObjStoreDurability == types.ObjectStoreDurabilityBeforeAck &&
			n.managedApplicationProtocol() == sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol {
			err = waitGuardedMigration(ctx, n.admitManagedSQLWrite)
		} else {
			err = n.admitManagedSQLWrite(ctx)
		}
		if err != nil {
			return network.ExecuteResponse{}, err
		}
		return n.server.Execute(ctx, req)
	}
	state, err := n.managedStateWithContext(ctx)
	if err != nil {
		return network.ExecuteResponse{}, err
	}
	checker, ok := n.managedStartup.Checker.(ManagedSQLWriteChecker)
	if !ok {
		return network.ExecuteResponse{}, fmt.Errorf("exact managed SQL reservation checker unavailable")
	}
	if err := network.ValidateExecuteRequest(req); err != nil {
		return network.ExecuteResponse{}, err
	}
	if err := checker.ValidateManagedSQLWrite(ctx, n.managedStartup.Identity, state, req); err != nil {
		return network.ExecuteResponse{}, err
	}
	if err := n.recordManagedApplicationStart(ctx); err != nil {
		return network.ExecuteResponse{}, err
	}
	return n.server.Execute(ctx, req)
}

// A retained receipt or an already-synced slot says nothing about whether a
// different process has sealed this generation since our last publication.
func validateManagedGenerationGuard(c *types.ExecutionConfig, cfg ManagedStartupConfig) error {
	if !cfg.ExperimentalGenerationGuard {
		return nil
	}
	if !isManagedAppendOnlyProtocol(cfg.Identity.ApplicationProtocol) {
		return fmt.Errorf("experimental generation guard requires managed append-only storage")
	}
	switch c.ObjStoreDurability {
	case types.ObjectStoreDurabilityBeforeAck:
		return nil
	case types.ObjectStoreDurabilityAsync:
		if cfg.BootstrapMember && c.Learner == nil && cfg.Prepared == nil && len(cfg.RepairOrigin) == 0 &&
			(cfg.RecoveryAnchorHash == ([32]byte{}) || !cfg.Identity.Fresh) {
			return nil
		}
	}
	return fmt.Errorf("guarded Async requires an original append-only voter or a pinned non-fresh restore")
}

func (n *Node) installManagedGenerationGuard(server *network.Server) {
	if n.managedStartup == nil || !n.managedStartup.ExperimentalGenerationGuard {
		return
	}
	server.SetGenerationCheck(n.checkResponseGeneration)
	if n.config.ObjStoreDurability == types.ObjectStoreDurabilityAsync {
		server.SetDurabilityBarrier(n.ensureGuardedAsyncDurability)
	}
}

// A certified decision already carries quorum recorder evidence. Persist
// the local prefix too, but do not wait for publication of the Async suffix.
func (n *Node) ensureGuardedAsyncWAL(ctx context.Context, through quepaxa.Slot) error {
	if n.core == nil || n.archive == nil || through == 0 || through > n.core.Tip() {
		return network.ErrDurabilityUnavailable
	}
	return n.core.EnsureDurableThrough(ctx, through)
}

func (n *Node) ensureGuardedAsyncDurability(ctx context.Context, through quepaxa.Slot) error {
	if err := n.ensureGuardedAsyncWAL(ctx, through); err != nil {
		return err
	}
	// Only an admitted, virgin writer may establish the first HEAD. The
	// final generation check still requires a successful live HEAD read.
	if n.archive.Tip() == 0 {
		err := n.archive.CheckUnsealed(ctx)
		if errors.Is(err, recovery.ErrArchiveHeadMissing) && n.managedStartup.Identity.Fresh &&
			!n.managedStartup.existingRegisteredWAL && n.managedApplicationStartDone.Load() {
			return n.archive.SyncThrough(ctx, n.core, through)
		}
		return err
	}
	return nil
}

func (n *Node) checkManagedGeneration(ctx context.Context, through quepaxa.Slot) error {
	return n.verifyGeneration(ctx, through, nil)
}

func (n *Node) checkResponseGeneration(ctx context.Context, through quepaxa.Slot) error {
	return n.verifyGeneration(ctx, through, &n.responseChecks)
}

func (n *Node) verifyGeneration(ctx context.Context, through quepaxa.Slot, checks *generationChecks) error {
	if n.managedStartup == nil || !n.managedStartup.ExperimentalGenerationGuard {
		return nil
	}
	if n.archive == nil {
		return network.ErrDurabilityUnavailable
	}
	if n.config.ObjStoreDurability == types.ObjectStoreDurabilityAsync {
		// Status and retained-original lookups do not run the ACK barrier.
		// They must not bootstrap a missing HEAD or expose an undurable slot.
		if through != 0 {
			if err := n.ensureGuardedAsyncWAL(ctx, through); err != nil {
				return fmt.Errorf("%w: guarded Async WAL: %w", network.ErrDurabilityUnavailable, err)
			}
		}
	}
	var tip quepaxa.Slot
	var err error
	if checks == nil {
		tip, err = n.archive.CheckUnsealedTip(ctx)
	} else {
		tip, err = checks.wait(ctx, n.lifetime, &n.wg, n.archive.CheckUnsealedTip)
	}
	if err != nil {
		return fmt.Errorf("%w: verify managed archive generation: %w", network.ErrDurabilityUnavailable, err)
	}
	// BeforeAck coverage is per response, even when the live read was shared.
	if n.config.ObjStoreDurability != types.ObjectStoreDurabilityAsync && through > tip {
		return fmt.Errorf("%w: managed archive does not cover response", network.ErrDurabilityUnavailable)
	}
	return nil
}

func (n *Node) recordManagedApplicationStart(ctx context.Context) error {
	if err := n.checkManagedGeneration(ctx, 0); err != nil {
		// Only a verified, freshly initialized original voter can originate
		// the very first publication. Never apply this exception to an ACK,
		// receipt, linearizable read, retained WAL or previously seen HEAD.
		if !errors.Is(err, recovery.ErrArchiveHeadMissing) || !n.managedStartup.Identity.Fresh ||
			n.managedStartup.existingRegisteredWAL || n.managedApplicationStartDone.Load() || n.archive.Tip() != 0 {
			return err
		}
		if tip := n.core.Tip(); tip != 0 || n.core.RecorderTip() != 0 || n.material.Tip() != 0 {
			// A concurrent genesis writer may still be publishing the first
			// HEAD. Never create one here or treat its absence as admission.
			if n.config.ObjStoreDurability == types.ObjectStoreDurabilityBeforeAck &&
				n.managedStartup.BootstrapMember && n.managedStartup.RecoveryAnchorHash == ([32]byte{}) &&
				tip != 0 && n.core.RecorderTip() == tip && n.material.Tip() == uint64(tip) {
				return &migrationAdmissionPending{cause: err}
			}
			// Initial admission may itself certify read barriers before the
			// first Async publication. Never infer virginity from WAL alone.
			if n.config.ObjStoreDurability != types.ObjectStoreDurabilityAsync || tip == 0 ||
				n.core.RecorderTip() != tip || n.material.Tip() != uint64(tip) {
				return err
			}
			for slot := tip; slot > 0; slot-- {
				decision, ok := n.core.CertifiedValue(slot)
				if barrier, decodeErr := types.DecodeReadBarrier(decision.Value); !ok || decodeErr != nil || !barrier {
					return err
				}
			}
			if err := n.archive.SyncThrough(ctx, n.core, tip); err != nil {
				return err
			}
			if err := n.checkManagedGeneration(ctx, tip); err != nil {
				return err
			}
		}
	}
	if n.managedApplicationStartDone.Load() {
		return nil
	}
	n.managedApplicationStartMu.Lock()
	defer n.managedApplicationStartMu.Unlock()
	if n.managedApplicationStartDone.Load() {
		return nil
	}
	want, prefix, err := n.managedSQLScope(n.managedStartup.Identity)
	if err != nil {
		return err
	}
	claimed, err := readVoterRegistration(ctx, n.bucket, path.Join(prefix, "voters/managed-sql-initialization.json"))
	if err != nil || !bytes.Equal(claimed, want) {
		return errors.Join(fmt.Errorf("exact initial SQL namespace provenance required before execution"), err)
	}
	if err := matchVoterRegistration(ctx, n.bucket, path.Join(prefix, "voters/managed-sql-application-start.json"), want, nil); err != nil {
		return fmt.Errorf("record irreversible SQL application start: %w", err)
	}
	n.managedApplicationStartDone.Store(true)
	return nil
}

func (n *Node) ResolveManagedSQL(ctx context.Context, req network.ExecuteRequest) (network.ResolveExecuteResult, error) {
	if n.internalApplicationProfile() {
		_, scoped, release, err := n.borrowInternalApplication(ctx)
		if errors.Is(err, errInternalApplicationExpired) {
			return network.ResolveExecuteResult{State: network.ResolveExecuteUnknownOrExpired, Durability: network.ResolveExecuteDurabilityUnknown}, &network.CommitUnknownError{RequestID: req.RequestID, Cause: err}
		}
		if err != nil {
			return network.ResolveExecuteResult{}, err
		}
		defer release()
		ctx = scoped
	}
	if n.internalApplicationProfile() {
		if err := network.ValidateExecuteRequest(req); err != nil {
			return network.ResolveExecuteResult{}, err
		}
		resolved, err := n.ResolveRequest(ctx, "sql", req.RequestID)
		if err != nil {
			return network.ResolveExecuteResult{State: network.ResolveExecuteUnknownOrExpired, Durability: network.ResolveExecuteDurabilityUnknown}, err
		}
		fingerprint, err := types.SQLFingerprint(types.SQLCommand{RequestID: req.RequestID, SQL: req.SQL, Args: req.Args, WantRows: req.WantRows, RequireOne: req.RequireOne, Statements: req.Statements, Migration: req.Migration})
		if err != nil {
			return network.ResolveExecuteResult{}, err
		}
		if fingerprint != resolved.Original.Fingerprint {
			return network.ResolveExecuteResult{}, network.ErrRequestConflict
		}
		return network.ResolveExecuteResult{State: network.ResolveExecuteRetained, Receipt: &resolved.Receipt, Statements: resolved.Statements, Durability: network.ResolveExecuteDurabilityConfirmed}, nil
	}
	if _, err := n.managedStateWithContext(ctx); err != nil {
		return network.ResolveExecuteResult{}, err
	}
	result, err := n.server.ResolveExecute(ctx, req)
	if err != nil || result.State != network.ResolveExecuteUnknownOrExpired {
		return result, err
	}
	checker, ok := n.managedStartup.Checker.(ManagedSQLRecoveryChecker)
	if !ok {
		return result, fmt.Errorf("exact managed SQL recovery checker unavailable")
	}
	if err := checker.ValidateManagedSQLRecovery(ctx, n.managedStartup.Identity, req); err != nil {
		return result, err
	}
	target, _, err := n.core.ReadIndex(ctx)
	if err != nil {
		return result, err
	}
	if err := n.replayLocalDecisions(ctx); err != nil {
		return result, err
	}
	state, err := n.managedRuntimeStateWithContext(ctx)
	if err != nil {
		return result, err
	}
	if state.CertifiedTip < uint64(target) || state.AppliedTip != state.CertifiedTip || state.RecorderTip > state.CertifiedTip {
		return result, fmt.Errorf("managed SQL recovery has unresolved certified history")
	}
	if err := checker.ValidateManagedSQLRecovery(ctx, n.managedStartup.Identity, req); err != nil {
		return result, err
	}
	return n.server.ResolveExecute(ctx, req)
}

func (n *Node) QueryManagedSQL(ctx context.Context, req network.QueryRequest) (network.QueryResponse, error) {
	if n.internalApplicationProfile() {
		ctx = context.WithValue(ctx, managedSQLQueryDiagnosticKey{}, true)
		_, scoped, release, err := n.borrowInternalApplication(ctx)
		if err != nil {
			return network.QueryResponse{}, logManagedSQLQueryFailure(ctx, "node_borrow", err)
		}
		defer release()
		ctx = scoped
	}
	if req.Consistency != "" && req.Consistency != "local" && req.Consistency != "linearizable" {
		return network.QueryResponse{}, fmt.Errorf("%w: consistency must be local or linearizable", network.ErrInvalidRequest)
	}
	graphReplay := req.Consistency == "linearizable" && n.internalApplicationProfile() && n.materializationPolicy() == sqlpolicy.ManagedGraphRequestMaterializationPolicy
	if !graphReplay {
		if err := n.checkManagedLocalReadBorrowed(ctx); err != nil {
			return network.QueryResponse{}, logManagedSQLQueryFailure(ctx, "node_local_read", err)
		}
	}
	if req.Consistency == "linearizable" {
		if n.internalApplicationProfile() {
			if err := n.admitInternalApplication(ctx); err != nil {
				return network.QueryResponse{}, logManagedSQLQueryFailure(ctx, "node_admission", err)
			}
			if graphReplay {
				// Certified replay can finish a paired projection that is not
				// yet readable. Check the complete projection before serving.
				if err := n.checkManagedLocalReadBorrowed(ctx); err != nil {
					return network.QueryResponse{}, logManagedSQLQueryFailure(ctx, "node_local_read", err)
				}
			}
			response, err := n.server.Query(ctx, req)
			return response, logManagedSQLQueryFailure(ctx, "node_server", err)
		}
		state, err := n.managedRuntimeStateWithContext(ctx)
		if err != nil {
			return network.QueryResponse{}, err
		}
		if err := n.managedStartup.Checker.ValidateManagedAdmission(ctx, n.managedStartup.Identity, state); err != nil {
			return network.QueryResponse{}, err
		}
	}
	// The private server retains its lifecycle/read limits and enforces the
	// quorum ReadIndex barrier only for explicit linearizable queries.
	response, err := n.server.Query(ctx, req)
	return response, logManagedSQLQueryFailure(ctx, "node_server", err)
}

type managedSQLQueryDiagnosticKey struct{}

func managedSQLQueryDiagnostic(ctx context.Context, stage string) string {
	if enabled, _ := ctx.Value(managedSQLQueryDiagnosticKey{}).(bool); !enabled {
		return ""
	}
	switch stage {
	case "node_borrow", "node_local_read", "node_admission", "node_server",
		"admission_runtime_pre", "admission_pre_control", "admission_owned_wait",
		"admission_read_index", "admission_wait_tip", "admission_replay",
		"admission_runtime_post", "admission_fixed_replay", "admission_unresolved_history":
		return "MANAGED_SQL_QUERY_FAILURE stage=" + stage
	default:
		return ""
	}
}

func logManagedSQLQueryFailure(ctx context.Context, stage string, err error) error {
	if err != nil {
		if line := managedSQLQueryDiagnostic(ctx, stage); line != "" {
			log.Print(line)
		}
	}
	return err
}
