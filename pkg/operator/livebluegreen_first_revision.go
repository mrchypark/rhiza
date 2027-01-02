package operator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"slices"
	"time"
)

// LiveBlueGreenApprovalVerifier is selected by the caller, which must ensure
// it authenticates independent pre-change approval for every claim. The SDK
// cannot establish verifier independence and a verifier that echoes claims or
// unconditionally returns nil is not an approval system. The verifier may
// receive sensitive deterministic digests and must not log or disclose them.
type LiveBlueGreenApprovalVerifier interface {
	VerifyLiveBlueGreenApproval(context.Context, LiveBlueGreenVerificationClaims) error
}

// LiveBlueGreenApprovalReview contains only pre-change facts: no target UID,
// resourceVersion, or other values that cannot be known before the mutation.
// Digests use SHA-256 over encoding/json.Marshal of the respective typed value.
type LiveBlueGreenApprovalReview struct {
	Source                                                      V1Alpha2ClusterRef
	Authority                                                   V1Alpha2AuthorityView
	CaptureStarted, CaptureCompleted                            time.Time
	BeforeRV                                                    string
	ServiceUID, ServiceRV, SourceSecretUID, SourceSecretRV      string
	Roster                                                      []string
	SourceRevisionDigest, ApprovedRevisionDigest, ProfileDigest [32]byte
	AssignmentDigest, BootstrapDigest                           [32]byte
	Binding                                                     [32]byte
}

// LiveBlueGreenApprovalBinding computes a deterministic commitment, not an
// approval. The trusted verifier must protect its inputs and authenticate the
// independently approved commitment, not merely echo this value.
func LiveBlueGreenApprovalBinding(review LiveBlueGreenApprovalReview) ([32]byte, error) {
	review.Binding = [32]byte{}
	raw, err := json.Marshal(struct {
		Domain string
		Review LiveBlueGreenApprovalReview
	}{"rhiza-livebluegreen-preapproval-v1", review})
	if err != nil {
		return [32]byte{}, fmt.Errorf("approval binding unavailable")
	}
	return sha256.Sum256(raw), nil
}

type liveBlueGreenClaimsData struct{ review LiveBlueGreenApprovalReview }

// LiveBlueGreenVerificationClaims are disclosed only to the trusted verifier.
type LiveBlueGreenVerificationClaims struct{ private *liveBlueGreenClaimsData }

func (c LiveBlueGreenVerificationClaims) String() string {
	return "LiveBlueGreenVerificationClaims{redacted}"
}
func (c LiveBlueGreenVerificationClaims) GoString() string {
	return "LiveBlueGreenVerificationClaims{redacted}"
}
func (c LiveBlueGreenVerificationClaims) Format(w fmt.State, _ rune) {
	_, _ = io.WriteString(w, "LiveBlueGreenVerificationClaims{redacted}")
}
func (c LiveBlueGreenVerificationClaims) MarshalJSON() ([]byte, error) {
	return []byte(`"redacted"`), nil
}
func (c LiveBlueGreenVerificationClaims) Review() (LiveBlueGreenApprovalReview, error) {
	if c.private == nil {
		return LiveBlueGreenApprovalReview{}, fmt.Errorf("approval claims unavailable")
	}
	r := c.private.review
	r.Roster = slices.Clone(r.Roster)
	return r, nil
}
func (c LiveBlueGreenVerificationClaims) Binding() ([32]byte, error) {
	if c.private == nil {
		return [32]byte{}, fmt.Errorf("approval claims unavailable")
	}
	return c.private.review.Binding, nil
}

type liveBlueGreenPreapprovalData struct {
	snapshot LiveBlueGreenSourceSnapshot
	revision V1Alpha2ClusterSpec
	verifier LiveBlueGreenApprovalVerifier
	claims   LiveBlueGreenVerificationClaims
}

// LiveBlueGreenPreapproval is an in-process, bounded-age result of an explicit
// caller-trusted verifier. It does not prove admission, seal, or activation.
type LiveBlueGreenPreapproval struct{ private *liveBlueGreenPreapprovalData }

func (p LiveBlueGreenPreapproval) String() string   { return "LiveBlueGreenPreapproval{redacted}" }
func (p LiveBlueGreenPreapproval) GoString() string { return "LiveBlueGreenPreapproval{redacted}" }
func (p LiveBlueGreenPreapproval) Format(w fmt.State, _ rune) {
	_, _ = io.WriteString(w, "LiveBlueGreenPreapproval{redacted}")
}
func (p LiveBlueGreenPreapproval) MarshalJSON() ([]byte, error) { return []byte(`"redacted"`), nil }

func liveBlueGreenTrustedClient(k *Kubernetes, p *liveBlueGreenSourceSnapshotData) bool {
	return p != nil && k != nil && k == p.kube && k.BaseURL == p.baseURL && k.TokenFile == p.tokenFile && k.Namespace == p.namespace && k.Client == p.client && liveBlueGreenCaptureFresh(p.startedAt, p.completedAt, time.Now())
}

func liveBlueGreenSourceObjects(ctx context.Context, k *Kubernetes, p *liveBlueGreenSourceSnapshotData) error {
	secretPath := "/api/v1/namespaces/" + p.status.Ref().Namespace + "/secrets/" + p.profile.ProfileSecretName
	var secret struct {
		APIVersion, Kind string
		Immutable        bool
		Metadata         v1alpha2BootstrapMetadata
		Data             map[string][]byte
	}
	if k.Get(ctx, secretPath, &secret) != nil || secret.APIVersion != "v1" || secret.Kind != "Secret" || !secret.Immutable || secret.Metadata.Name != p.profile.ProfileSecretName || secret.Metadata.Namespace != p.status.Ref().Namespace || secret.Metadata.UID != p.secretUID || secret.Metadata.ResourceVersion != p.secretRV || secret.Metadata.DeletionTimestamp != nil {
		return fmt.Errorf("source unavailable")
	}
	profile, err := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(secret.Data[runtimeProfileKey(p.spec.RuntimeProfileRef)]))
	if err != nil || !reflect.DeepEqual(profile, p.profile) {
		return fmt.Errorf("source unavailable")
	}
	path := "/api/v1/namespaces/" + p.status.Ref().Namespace + "/services/" + p.profile.Service
	svc, err := guardedService(ctx, k, path)
	if err != nil || str(nested(svc, "metadata", "uid")) != p.serviceUID || str(nested(svc, "metadata", "resourceVersion")) != p.serviceRV || !guardSelector(svc, p.status.Ref().UID) || validateGuardService(svc, p.profile.Service, p.spec.Workload.PodTemplate.Spec.Containers[0], p.profile.PeerPort) != nil {
		return fmt.Errorf("source unavailable")
	}
	return nil
}

// PreapproveV1Alpha2LiveBlueGreenFirstRevision must run before the source CR
// spec mutation. TTL limits evidence age, not state stability. The verifier's
// independence is a caller trust responsibility, not an SDK guarantee. Callers
// must not mutate revision's slices, maps, or other referenced data concurrently
// with this call. The verifier must be safe for subsequent observation calls.
func PreapproveV1Alpha2LiveBlueGreenFirstRevision(ctx context.Context, k *Kubernetes, snapshot LiveBlueGreenSourceSnapshot, revision V1Alpha2ClusterSpec, verifier LiveBlueGreenApprovalVerifier) (LiveBlueGreenPreapproval, error) {
	return preapproveV1Alpha2LiveBlueGreenFirstRevision(ctx, k, snapshot, revision, verifier, nil)
}
func preapproveV1Alpha2LiveBlueGreenFirstRevision(ctx context.Context, k *Kubernetes, snapshot LiveBlueGreenSourceSnapshot, revision V1Alpha2ClusterSpec, verifier LiveBlueGreenApprovalVerifier, testProbe V1Alpha2ProbeFunc) (LiveBlueGreenPreapproval, error) {
	var zero LiveBlueGreenPreapproval
	p := snapshot.private
	if !liveBlueGreenTrustedClient(k, p) || verifier == nil || ctx.Err() != nil {
		return zero, fmt.Errorf("live blue-green preapproval unavailable")
	}
	v := reflect.ValueOf(verifier)
	if (v.Kind() == reflect.Pointer || v.Kind() == reflect.Func || v.Kind() == reflect.Map || v.Kind() == reflect.Slice || v.Kind() == reflect.Interface || v.Kind() == reflect.Chan) && v.IsNil() {
		return zero, fmt.Errorf("live blue-green preapproval unavailable")
	}
	// Read caller-owned reference data once; all planning and approval hashes
	// below use only the resulting detached typed revision.
	inputRaw, err := json.Marshal(revision)
	if err != nil {
		return zero, fmt.Errorf("live blue-green preapproval unavailable")
	}
	var detached V1Alpha2ClusterSpec
	if json.Unmarshal(inputRaw, &detached) != nil {
		return zero, fmt.Errorf("live blue-green preapproval unavailable")
	}
	revision = detached
	ids, err := p.status.AppliedVoterIDs()
	if err != nil {
		return zero, fmt.Errorf("live blue-green preapproval unavailable")
	}
	identity := LiveBlueGreenApprovalIdentity{Source: p.status.Ref(), SourceRV: p.status.ResourceVersion(), ServiceUID: p.serviceUID, ServiceRV: p.serviceRV, SourceSecretUID: p.secretUID, SourceSecretRV: p.secretRV, RosterCount: len(ids)}
	plan, err := PlanV1Alpha2LiveBlueGreen(NewLiveBlueGreenApproval(identity, p.spec, revision, p.profile))
	if err != nil {
		return zero, fmt.Errorf("live blue-green preapproval unavailable")
	}
	stage, err := guardSourceStage(p.status, p.spec, p.profile)
	if err != nil {
		return zero, fmt.Errorf("live blue-green preapproval unavailable")
	}
	w := &guardWriters{kube: k, profile: p.profile, source: stage}
	recheck := func() error {
		if !liveBlueGreenTrustedClient(k, p) || liveBlueGreenSourceObjects(ctx, k, p) != nil {
			return fmt.Errorf("source unavailable")
		}
		var err error
		if testProbe == nil {
			err = verifyLiveBlueGreenSourceMembership(ctx, w, p.status)
		} else {
			err = verifyLiveBlueGreenSourceMembershipWithProbe(ctx, w, p.status, testProbe)
		}
		if err != nil || liveBlueGreenSourceObjects(ctx, k, p) != nil || !liveBlueGreenTrustedClient(k, p) {
			return fmt.Errorf("source unavailable")
		}
		return nil
	}
	if recheck() != nil {
		return zero, fmt.Errorf("live blue-green preapproval unavailable")
	}
	oldRaw, err := json.Marshal(p.spec)
	if err != nil {
		return zero, fmt.Errorf("live blue-green preapproval unavailable")
	}
	revisionRaw, err := json.Marshal(revision)
	if err != nil {
		return zero, fmt.Errorf("live blue-green preapproval unavailable")
	}
	profileRaw, err := json.Marshal(p.profile)
	if err != nil {
		return zero, fmt.Errorf("live blue-green preapproval unavailable")
	}
	assignmentRaw, err := json.Marshal(stage.Target.Assignment)
	if err != nil {
		return zero, fmt.Errorf("live blue-green preapproval unavailable")
	}
	bootstrapRaw, err := json.Marshal(stage.Target.Bootstrap)
	if err != nil {
		return zero, fmt.Errorf("live blue-green preapproval unavailable")
	}
	roster := make([]string, len(ids))
	for i, id := range ids {
		roster[i] = string(id)
	}
	review := LiveBlueGreenApprovalReview{Source: p.status.Ref(), Authority: p.status.Authority(), CaptureStarted: p.startedAt, CaptureCompleted: p.completedAt, BeforeRV: p.status.ResourceVersion(), ServiceUID: p.serviceUID, ServiceRV: p.serviceRV, SourceSecretUID: p.secretUID, SourceSecretRV: p.secretRV, Roster: roster, SourceRevisionDigest: sha256.Sum256(oldRaw), ApprovedRevisionDigest: sha256.Sum256(revisionRaw), ProfileDigest: sha256.Sum256(profileRaw), AssignmentDigest: sha256.Sum256(assignmentRaw), BootstrapDigest: sha256.Sum256(bootstrapRaw)}
	review.Binding, err = LiveBlueGreenApprovalBinding(review)
	if err != nil {
		return zero, fmt.Errorf("live blue-green preapproval unavailable")
	}
	claims := LiveBlueGreenVerificationClaims{private: &liveBlueGreenClaimsData{review: review}}
	if verifier.VerifyLiveBlueGreenApproval(ctx, claims) != nil || ctx.Err() != nil || recheck() != nil || !liveBlueGreenTrustedClient(k, p) {
		return zero, fmt.Errorf("live blue-green preapproval unavailable")
	}
	// plan owns a detached copy of the exact typed revision.
	return LiveBlueGreenPreapproval{private: &liveBlueGreenPreapprovalData{snapshot: snapshot, revision: plan.private.approval.ApprovedSpec, verifier: verifier, claims: claims}}, nil
}

// LiveBlueGreenFirstRevisionObservation distinguishes membership sampled at
// capture from membership sampled again at observation. ConfigID is only
// unanimous/nonzero; it is not bound to an independent expected ConfigID.
type LiveBlueGreenFirstRevisionObservation struct {
	Kind                                                                      string `json:"kind"`
	SourceUID, SourceRV, TargetUID, TargetRV, TargetSecretUID, TargetSecretRV string
	CaptureMembership, ObservationMembership                                  string
	ApprovalVerification                                                      string `json:"approval_verification"`
	ConfigIDVerification                                                      string `json:"config_id_verification"`
	Admission                                                                 string `json:"admission"`
	Seal                                                                      string `json:"seal"`
	Activation                                                                string `json:"activation"`
}

// ObserveV1Alpha2LiveBlueGreenFirstRevision observes a target after an earlier
// independent preapproval. Target identities are observed now, not approved
// in advance. Matching target objects do not prove which actor created them;
// Kubernetes write RBAC is part of the caller's trust boundary. The same
// caller-trusted verifier is called before and after the observation to check
// expiry/revocation. Verifier policy determines what that check means, and no
// check prevents revocation after return. No result proves admission, seal,
// activation, routing, or future stability.
func ObserveV1Alpha2LiveBlueGreenFirstRevision(ctx context.Context, k *Kubernetes, preapproval LiveBlueGreenPreapproval, expected LiveBlueGreenObservationExpectation) (LiveBlueGreenFirstRevisionObservation, error) {
	return observeV1Alpha2LiveBlueGreenFirstRevision(ctx, k, preapproval, expected, nil)
}
func observeV1Alpha2LiveBlueGreenFirstRevision(ctx context.Context, k *Kubernetes, preapproval LiveBlueGreenPreapproval, expected LiveBlueGreenObservationExpectation, testProbe V1Alpha2ProbeFunc) (LiveBlueGreenFirstRevisionObservation, error) {
	var zero LiveBlueGreenFirstRevisionObservation
	if preapproval.private == nil {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	p := preapproval.private.snapshot.private
	if !liveBlueGreenTrustedClient(k, p) || ctx.Err() != nil {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	if preapproval.private.verifier == nil || preapproval.private.claims.private == nil {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	verifyApproval := func() error {
		if !liveBlueGreenTrustedClient(k, p) || ctx.Err() != nil || preapproval.private.verifier.VerifyLiveBlueGreenApproval(ctx, preapproval.private.claims) != nil || ctx.Err() != nil || !liveBlueGreenTrustedClient(k, p) {
			return fmt.Errorf("approval unavailable")
		}
		return nil
	}
	if verifyApproval() != nil {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	revision := preapproval.private.revision
	store := &V1Alpha2StatusStore{Kube: k}
	current, err := store.Load(ctx, p.status.Ref())
	if err != nil || current.Authority() != p.status.Authority() || current.ResourceVersion() == p.status.ResourceVersion() || !sameJSON(current.object["spec"], mustMarshal(revision)) {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	var meta struct {
		Generation int64 `json:"generation"`
	}
	strategy, e := guardDeploymentStrategy(current)
	if json.Unmarshal(current.object["metadata"], &meta) != nil || meta.Generation != 2 || e != nil || strategy != guardLiveBlueGreen {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	ids, err := p.status.AppliedVoterIDs()
	if err != nil {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	currentIDs, err := current.AppliedVoterIDs()
	if err != nil || !slices.Equal(ids, currentIDs) {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	oldStage, err := guardSourceStage(p.status, p.spec, p.profile)
	if err != nil {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	newStage, err := guardSourceStage(current, p.spec, p.profile)
	if err != nil || !reflect.DeepEqual(oldStage.Target, newStage.Target) {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	identity := LiveBlueGreenApprovalIdentity{Source: p.status.Ref(), SourceRV: current.ResourceVersion(), ServiceUID: p.serviceUID, ServiceRV: p.serviceRV, SourceSecretUID: p.secretUID, SourceSecretRV: p.secretRV, RosterCount: len(ids)}
	plan, err := PlanV1Alpha2LiveBlueGreen(NewLiveBlueGreenApproval(identity, p.spec, revision, p.profile))
	if err != nil {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	w := &guardWriters{kube: k, profile: p.profile, source: newStage}
	membership := func() error {
		probe := testProbe
		if probe == nil {
			probe = defaultV1Alpha2RecoveryProbe(guardHTTPClient())
		}
		return verifyLiveBlueGreenSourceMembershipAtRevision(ctx, w, current, revision, probe)
	}
	if membership() != nil || liveBlueGreenSourceObjects(ctx, k, p) != nil {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	if _, err := CompareV1Alpha2LiveBlueGreenCallerAssertions(ctx, k, plan, expected); err != nil {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	if membership() != nil || liveBlueGreenSourceObjects(ctx, k, p) != nil || !liveBlueGreenTrustedClient(k, p) || ctx.Err() != nil {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	if _, err := CompareV1Alpha2LiveBlueGreenCallerAssertions(ctx, k, plan, expected); err != nil || !liveBlueGreenTrustedClient(k, p) || ctx.Err() != nil {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	if verifyApproval() != nil {
		return zero, fmt.Errorf("live blue-green observation unavailable")
	}
	return LiveBlueGreenFirstRevisionObservation{Kind: "preapproved_revision_target_observation", SourceUID: p.status.Ref().UID, SourceRV: current.ResourceVersion(), TargetUID: expected.TargetUID, TargetRV: expected.TargetRV, TargetSecretUID: expected.TargetSecretUID, TargetSecretRV: expected.TargetSecretRV, CaptureMembership: "authenticated_at_capture", ObservationMembership: "authenticated_at_observation", ApprovalVerification: "trusted_verifier_rechecked", ConfigIDVerification: "unanimous_nonzero_only", Admission: "unverified", Seal: "unverified", Activation: "unverified"}, nil
}
