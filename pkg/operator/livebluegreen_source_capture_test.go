package operator

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

type testLiveApprovalVerifier func(context.Context, LiveBlueGreenVerificationClaims) error

func (v testLiveApprovalVerifier) VerifyLiveBlueGreenApproval(ctx context.Context, c LiveBlueGreenVerificationClaims) error {
	return v(ctx, c)
}

type nilLiveApprovalVerifier struct{}

func (*nilLiveApprovalVerifier) VerifyLiveBlueGreenApproval(context.Context, LiveBlueGreenVerificationClaims) error {
	return nil
}

func TestLiveBlueGreenCaptureRejectsMissingSource(t *testing.T) {
	k := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodGet {
			t.Fatal("capture wrote to Kubernetes")
		}
		return phase2Response(403, "private-api-response"), nil
	}).Kube
	s, err := CaptureV1Alpha2LiveBlueGreenSource(t.Context(), k, phase2Ref)
	if err == nil || s.private != nil || strings.Contains(err.Error(), "private-api-response") {
		t.Fatal("missing source did not fail closed")
	}
}

func TestLiveBlueGreenSourceSnapshotRedaction(t *testing.T) {
	s := LiveBlueGreenSourceSnapshot{private: &liveBlueGreenSourceSnapshotData{profile: V1Alpha2RuntimeProfile{Storage: types.ExecutionConfig{AdminToken: "private-admin-value"}}}}
	p := LiveBlueGreenPreapproval{private: &liveBlueGreenPreapprovalData{snapshot: s}}
	for _, value := range []any{s, &s, struct{ Snapshot LiveBlueGreenSourceSnapshot }{s}, p, &p, struct{ Approval LiveBlueGreenPreapproval }{p}} {
		for _, verb := range []string{"v", "+v", "#v", "d", "w"} {
			format := "%" + verb
			for _, out := range []string{fmt.Sprintf(format, value), fmt.Errorf("wrapped: "+format, value).Error()} {
				if strings.Contains(out, "private-admin-value") {
					t.Fatal("snapshot leaked")
				}
			}
		}
		b, err := json.Marshal(value)
		if err != nil || strings.Contains(string(b), "private-admin-value") {
			t.Fatal("snapshot JSON leaked")
		}
	}
}

func TestLiveBlueGreenCaptureAuthenticatedFixture(t *testing.T) {
	f, admission := repairTestSetup(t)
	profile := phase9RuntimeProfile()
	var spec V1Alpha2ClusterSpec
	if err := json.Unmarshal(f.cluster["spec"], &spec); err != nil {
		t.Fatal(err)
	}
	var meta map[string]any
	if err := json.Unmarshal(f.cluster["metadata"], &meta); err != nil {
		t.Fatal(err)
	}
	meta["generation"] = 1
	meta["annotations"] = map[string]string{guardUpgradeStrategy: guardLiveBlueGreen}
	f.cluster["metadata"] = mustMarshal(meta)
	bootstrap, err := admission.status.BootstrapPlan()
	if err != nil {
		t.Fatal(err)
	}
	deployment := testLiveNoPVCDeploymentForSpec(t, phase2Ref, profile, spec, admission.Authority().Binding.DeploymentUID)
	depMeta := deployment["metadata"].(map[string]any)
	depMeta["annotations"] = object{"deployment.kubernetes.io/revision": "1"}
	depSpec := deployment["spec"].(map[string]any)
	depSpec["replicas"] = len(bootstrap.Members)
	var template object
	if err := json.Unmarshal(mustMarshal(depSpec["template"]), &template); err != nil {
		t.Fatal(err)
	}
	owner := []any{object{"kind": "Deployment", "uid": admission.Authority().Binding.DeploymentUID, "controller": true}}
	rs := object{"metadata": object{"uid": "rsuid", "annotations": object{"deployment.kubernetes.io/revision": "1"}, "ownerReferences": owner}, "spec": object{"replicas": float64(len(bootstrap.Members)), "template": template}}
	var pods []object
	var members []network.VoterRecoveryMember
	for _, member := range bootstrap.Members {
		u, err := url.Parse(member.Member.PeerURL)
		if err != nil {
			t.Fatal(err)
		}
		ip, _, err := net.SplitHostPort(u.Host)
		if err != nil {
			t.Fatal(err)
		}
		pod := guardRosterPod(member.PodUID, ip)
		asObject(pod["metadata"])["ownerReferences"] = []any{object{"kind": "ReplicaSet", "uid": "rsuid", "controller": true}}
		asObject(pod["metadata"])["labels"] = object{guardClusterLabel: phase2Ref.UID, guardGenerationLabel: "0"}
		pod["spec"] = asObject(template["spec"])
		statuses := []any{}
		for _, c := range list(nested(pod, "spec", "containers")) {
			statuses = append(statuses, object{"name": str(asObject(c)["name"]), "containerID": "containerd://" + member.PodUID, "restartCount": float64(0), "state": object{"running": object{"startedAt": "2026-01-01T00:00:00Z"}}})
		}
		asObject(pod["status"])["containerStatuses"] = statuses
		pods = append(pods, pod)
		members = append(members, network.VoterRecoveryMember{NodeID: string(member.Member.ID), PeerURL: member.Member.PeerURL})
	}
	slices.SortFunc(members, func(a, b network.VoterRecoveryMember) int { return stringsCompare(a.NodeID, b.NodeID) })
	secret := object{"apiVersion": "v1", "kind": "Secret", "metadata": object{"name": profile.ProfileSecretName, "namespace": "ns", "uid": "secretuid", "resourceVersion": "7"}, "immutable": true, "data": map[string][]byte{runtimeProfileKey(spec.RuntimeProfileRef): mustMarshal(profile)}}
	service := object{"apiVersion": "v1", "kind": "Service", "metadata": object{"name": profile.Service, "namespace": "ns", "uid": "serviceuid", "resourceVersion": "8"}, "spec": object{"selector": object{guardClusterLabel: phase2Ref.UID, guardGenerationLabel: "0"}, "ports": []any{object{"port": float64(8080), "targetPort": float64(managedHTTPPort(spec.Workload.PodTemplate.Spec.Containers[0]))}}}}
	deny := ""
	secretReads, changeSecretAt := 0, 0
	targetReads, changeTargetAt := 0, 0
	targetObjects := map[string]any{}
	store := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodGet {
			t.Fatal("capture made a write")
		}
		if strings.Contains(r.URL.Path, deny) && deny != "" {
			return phase2Response(403, ""), nil
		}
		var result any
		if target, ok := targetObjects[r.URL.Path]; ok {
			if strings.Contains(r.URL.Path, "/rhizaclusters/") {
				targetReads++
				if changeTargetAt > 0 && targetReads >= changeTargetAt {
					asObject(target.(object)["metadata"])["resourceVersion"] = "changed-during-read"
				}
			}
			return phase2Response(200, string(mustMarshal(target))), nil
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/rhizaclusters/cluster"):
			result = f.cluster
		case strings.Contains(r.URL.Path, "/secrets/"):
			secretReads++
			if changeSecretAt > 0 && secretReads >= changeSecretAt {
				var altered object
				if err := json.Unmarshal(mustMarshal(secret), &altered); err != nil {
					t.Fatal(err)
				}
				asObject(altered["metadata"])["resourceVersion"] = "replaced-rv"
				result = altered
				break
			}
			result = secret
		case strings.Contains(r.URL.Path, "/services/"):
			result = service
		case strings.Contains(r.URL.Path, "/deployments/"):
			result = deployment
		case strings.HasSuffix(r.URL.Path, "/replicasets"):
			result = object{"items": []any{rs}}
		case strings.HasSuffix(r.URL.Path, "/pods"):
			result = object{"items": pods}
		default:
			return phase2Response(404, ""), nil
		}
		return phase2Response(200, string(mustMarshal(result))), nil
	})
	probe := func(_ context.Context, _ object, _ types.ClusterID, id quepaxa.NodeID, _ string) (network.VoterRecoveryStatus, bool) {
		return network.VoterRecoveryStatus{NodeID: string(id), ClusterID: string(bootstrap.ClusterID), Ready: true, Quorum: true, Durability: string(bootstrap.Durability), ConfigID: 9, Members: slices.Clone(members)}, true
	}
	s, err := captureV1Alpha2LiveBlueGreenSource(t.Context(), store.Kube, phase2Ref, probe)
	if err != nil || s.private == nil {
		t.Fatalf("capture failed: %v", err)
	}
	// Approval happens before the first desired CR update or target creation.
	revision := spec
	revision.Workload.PodTemplate.Spec.Containers = append([]V1Alpha2Container(nil), spec.Workload.PodTemplate.Spec.Containers...)
	revision.Workload.PodTemplate.Spec.Containers[0].Image = "example.com/new@sha256:" + strings.Repeat("b", 64)
	ids, err := s.private.status.AppliedVoterIDs()
	if err != nil {
		t.Fatal(err)
	}
	wantRevision := sha256.Sum256(mustMarshal(revision))
	stage, err := guardSourceStage(s.private.status, s.private.spec, profile)
	if err != nil {
		t.Fatal(err)
	}
	roster := make([]string, len(ids))
	for i, id := range ids {
		roster[i] = string(id)
	}
	// Fake independent store of an approved pre-change statement, constructed
	// before the callback and before the CR mutation or target creation.
	approvedReview := LiveBlueGreenApprovalReview{Source: phase2Ref, Authority: s.private.status.Authority(), CaptureStarted: s.private.startedAt, CaptureCompleted: s.private.completedAt, BeforeRV: s.private.status.ResourceVersion(), ServiceUID: "serviceuid", ServiceRV: "8", SourceSecretUID: "secretuid", SourceSecretRV: "7", Roster: roster, SourceRevisionDigest: sha256.Sum256(mustMarshal(spec)), ApprovedRevisionDigest: wantRevision, ProfileDigest: sha256.Sum256(mustMarshal(profile)), AssignmentDigest: sha256.Sum256(mustMarshal(stage.Target.Assignment)), BootstrapDigest: sha256.Sum256(mustMarshal(stage.Target.Bootstrap))}
	approvedBinding, err := LiveBlueGreenApprovalBinding(approvedReview)
	if err != nil {
		t.Fatal(err)
	}
	revoked := false
	policyExpired := false
	recheckCalls, revokeOnCall := 0, 0
	verifier := testLiveApprovalVerifier(func(_ context.Context, claims LiveBlueGreenVerificationClaims) error {
		recheckCalls++
		if revoked || policyExpired || revokeOnCall > 0 && recheckCalls >= revokeOnCall {
			return errors.New("approval unavailable")
		}
		review, err := claims.Review()
		if err != nil || review.Source != phase2Ref || review.BeforeRV != s.private.status.ResourceVersion() || review.ApprovedRevisionDigest != wantRevision || len(review.Roster) != len(ids) {
			return errors.New("independent approval mismatch")
		}
		binding, err := LiveBlueGreenApprovalBinding(review)
		if err != nil || binding != review.Binding || binding != approvedBinding {
			return errors.New("binding mismatch")
		}
		encoded, err := json.Marshal(review)
		if err != nil || strings.Contains(string(encoded), "TargetUID") || strings.Contains(string(encoded), "AfterRV") {
			return errors.New("future fields in preapproval")
		}
		review.ApprovedRevisionDigest[0] ^= 1
		changed, err := LiveBlueGreenApprovalBinding(review)
		if err != nil || changed == binding {
			return errors.New("revision not bound")
		}
		return nil
	})
	if _, err := preapproveV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, s, revision, nil, probe); err == nil {
		t.Fatal("missing verifier accepted")
	}
	var typedNil *nilLiveApprovalVerifier
	if _, err := preapproveV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, s, revision, typedNil, probe); err == nil {
		t.Fatal("typed nil verifier accepted")
	}
	refused := testLiveApprovalVerifier(func(context.Context, LiveBlueGreenVerificationClaims) error {
		return errors.New("reject private detail")
	})
	if _, err := preapproveV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, s, revision, refused, probe); err == nil || strings.Contains(err.Error(), "private detail") {
		t.Fatal("refused approval accepted or leaked")
	}
	start := s.private.startedAt
	s.private.startedAt = time.Now().Add(-LiveBlueGreenSourceMaxAge - time.Second)
	called := false
	expiredVerifier := testLiveApprovalVerifier(func(context.Context, LiveBlueGreenVerificationClaims) error { called = true; return nil })
	if _, err := preapproveV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, s, revision, expiredVerifier, probe); err == nil || called {
		t.Fatal("expired capture reached verifier")
	}
	s.private.startedAt = start
	expiresDuringApproval := testLiveApprovalVerifier(func(context.Context, LiveBlueGreenVerificationClaims) error {
		s.private.startedAt = time.Now().Add(-LiveBlueGreenSourceMaxAge - time.Second)
		return nil
	})
	if out, err := preapproveV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, s, revision, expiresDuringApproval, probe); err == nil || out.private != nil {
		t.Fatal("expired approval accepted")
	}
	s.private.startedAt = start
	mutatesSource := testLiveApprovalVerifier(func(context.Context, LiveBlueGreenVerificationClaims) error {
		meta["resourceVersion"] = "changed-during-approval"
		f.cluster["metadata"] = mustMarshal(meta)
		return nil
	})
	if out, err := preapproveV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, s, revision, mutatesSource, probe); err == nil || out.private != nil {
		t.Fatal("source changed during approval")
	}
	meta["resourceVersion"] = s.private.status.ResourceVersion()
	f.cluster["metadata"] = mustMarshal(meta)
	preapproval, err := preapproveV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, s, revision, verifier, probe)
	if err != nil || preapproval.private == nil {
		t.Fatalf("preapproval failed: %v", err)
	}
	// A trusted verifier may synchronously change the caller's old maps and
	// slices after entry: the plan and claims must use the detached revision.
	copyInput := revision
	copyInput.Workload.PodTemplate.Spec.Containers = append([]V1Alpha2Container(nil), revision.Workload.PodTemplate.Spec.Containers...)
	copyInput.Workload.PodTemplate.Metadata = &V1Alpha2PodMetadata{Labels: map[string]string{"example": "original"}}
	copyDigest := sha256.Sum256(mustMarshal(copyInput))
	mutatingVerifier := testLiveApprovalVerifier(func(_ context.Context, c LiveBlueGreenVerificationClaims) error {
		r, err := c.Review()
		if err != nil || r.ApprovedRevisionDigest != copyDigest {
			return errors.New("digest mismatch")
		}
		copyInput.Workload.PodTemplate.Metadata.Labels["example"] = "mutated"
		copyInput.Workload.PodTemplate.Spec.Containers[0].Image = "mutated"
		return nil
	})
	copyApproval, err := preapproveV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, s, copyInput, mutatingVerifier, probe)
	if err != nil || sha256.Sum256(mustMarshal(copyApproval.private.revision)) != copyDigest {
		t.Fatal("caller mutation changed detached approval")
	}
	// Only now is the first desired CR update allowed.
	meta["generation"] = 2
	meta["resourceVersion"] = "revision-rv"
	f.cluster["metadata"] = mustMarshal(meta)
	f.cluster["spec"] = mustMarshal(revision)
	identity := LiveBlueGreenApprovalIdentity{Source: phase2Ref, SourceRV: "revision-rv", ServiceUID: "serviceuid", ServiceRV: "8", SourceSecretUID: "secretuid", SourceSecretRV: "7", RosterCount: len(ids)}
	plan, err := PlanV1Alpha2LiveBlueGreen(NewLiveBlueGreenApproval(identity, s.private.spec, revision, profile))
	if err != nil {
		t.Fatal(err)
	}
	expected := LiveBlueGreenObservationExpectation{TargetUID: "targetuid", TargetRV: "targetrv", TargetSecretUID: "targetsecretuid", TargetSecretRV: "targetsecretrv"}
	clusterPath := "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/ns/rhizaclusters/" + plan.private.targetName
	secretPath := "/api/v1/namespaces/ns/secrets/" + plan.private.targetSecret
	targetObjects[clusterPath] = object{"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster", "metadata": object{"name": plan.private.targetName, "namespace": "ns", "uid": expected.TargetUID, "resourceVersion": expected.TargetRV, "annotations": object{guardSource: plan.private.requestID, guardParent: phase2Ref.Name, guardParentUID: phase2Ref.UID}}, "spec": plan.private.targetSpec}
	targetObjects[secretPath] = object{"apiVersion": "v1", "kind": "Secret", "metadata": object{"name": plan.private.targetSecret, "namespace": "ns", "uid": expected.TargetSecretUID, "resourceVersion": expected.TargetSecretRV}, "immutable": true, "data": map[string][]byte{runtimeProfileKey(revision.RuntimeProfileRef): mustMarshal(plan.private.targetProfile)}}
	observation, err := observeV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, preapproval, expected, probe)
	if err != nil || observation.Kind != "preapproved_revision_target_observation" || observation.Seal != "unverified" || observation.Admission != "unverified" || observation.Activation != "unverified" || observation.CaptureMembership != "authenticated_at_capture" || observation.ObservationMembership != "authenticated_at_observation" {
		t.Fatalf("verification failed: %v", err)
	}
	if observation.ConfigIDVerification != "unanimous_nonzero_only" {
		t.Fatal("unexpected ConfigID claim")
	}
	if observation.ApprovalVerification != "trusted_verifier_rechecked" {
		t.Fatal("approval not revalidated")
	}
	revoked = true
	if out, err := observeV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, preapproval, expected, probe); err == nil || out != (LiveBlueGreenFirstRevisionObservation{}) {
		t.Fatal("revoked approval accepted")
	}
	revoked = false
	policyExpired = true
	if out, err := observeV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, preapproval, expected, probe); err == nil || out != (LiveBlueGreenFirstRevisionObservation{}) {
		t.Fatal("expired verifier approval accepted")
	}
	policyExpired = false
	recheckCalls = 0
	revokeOnCall = 2
	if out, err := observeV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, preapproval, expected, probe); err == nil || out != (LiveBlueGreenFirstRevisionObservation{}) {
		t.Fatal("approval revoked during observation accepted")
	}
	revokeOnCall = 0
	s.private.startedAt = time.Now().Add(-LiveBlueGreenSourceMaxAge - time.Second)
	if _, err := observeV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, preapproval, expected, probe); err == nil {
		t.Fatal("expired preapproval accepted")
	}
	s.private.startedAt = start
	finish := s.private.completedAt
	s.private.completedAt = time.Now().Add(time.Minute)
	if _, err := observeV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, preapproval, expected, probe); err == nil {
		t.Fatal("future capture accepted")
	}
	s.private.completedAt = finish
	wrong := expected
	wrong.TargetUID = "replacement"
	if _, err := observeV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, preapproval, wrong, probe); err == nil {
		t.Fatal("target replacement accepted")
	}
	targetReads = 0
	changeTargetAt = 2
	if out, err := observeV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, preapproval, expected, probe); err == nil || out != (LiveBlueGreenFirstRevisionObservation{}) {
		t.Fatal("target changed during observation")
	}
	changeTargetAt = 0
	asObject(targetObjects[clusterPath].(object)["metadata"])["resourceVersion"] = expected.TargetRV
	if late, err := CaptureV1Alpha2LiveBlueGreenSource(t.Context(), store.Kube, phase2Ref); err == nil || late.private != nil {
		t.Fatal("post-mutation source capture accepted")
	}
	badProbe := func(context.Context, object, types.ClusterID, quepaxa.NodeID, string) (network.VoterRecoveryStatus, bool) {
		return network.VoterRecoveryStatus{}, false
	}
	if _, err := observeV1Alpha2LiveBlueGreenFirstRevision(t.Context(), store.Kube, preapproval, expected, badProbe); err == nil {
		t.Fatal("observation without current authenticated membership accepted")
	}
	// Restore source fixture for the capture-denial cases below.
	meta["generation"] = 1
	meta["resourceVersion"] = s.private.status.ResourceVersion()
	f.cluster["metadata"] = mustMarshal(meta)
	f.cluster["spec"] = mustMarshal(spec)
	deny = "/secrets/"
	if s, err := captureV1Alpha2LiveBlueGreenSource(t.Context(), store.Kube, phase2Ref, probe); err == nil || s.private != nil {
		t.Fatal("denied Secret accepted")
	}
	deny = ""
	secretReads = 0
	changeSecretAt = 6
	if s, err := captureV1Alpha2LiveBlueGreenSource(t.Context(), store.Kube, phase2Ref, probe); err == nil || s.private != nil {
		t.Fatal("changed Secret resourceVersion accepted")
	}
	if secretReads < changeSecretAt {
		t.Fatal("test did not reach final Secret recheck")
	}
}
