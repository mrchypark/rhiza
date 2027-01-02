package operator

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func liveVerificationFixture(t *testing.T) (LiveBlueGreenPlan, LiveBlueGreenObservationExpectation, map[string]object) {
	t.Helper()
	p := testGuardProfile()
	p.ProfileSecretName = "runtime"
	p.Storage.AdminToken = "sensitive-admin-token"
	if _, _, err := BuildV1Alpha2RuntimePlan(V1Alpha2ClusterRef{UID: "profile-validation"}, "profile-validation", "profile-validation", p, nil); err != nil {
		t.Fatalf("fixture plan: %v", err)
	}
	count := int32(3)
	s := V1Alpha2ClusterSpec{LogicalID: "sql", Replicas: &count, ApplicationProtocol: p.ApplicationProtocol, RuntimeProfileRef: &V1Alpha2RuntimeProfileRef{Name: "runtime"}}
	s.Workload.PodTemplate.Spec.Containers = []V1Alpha2Container{{Name: "app", Image: p.WriterImage, Ports: []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8080, Protocol: "TCP"}, {Name: "peer-quic", ContainerPort: int32(p.PeerPort), Protocol: "UDP"}}}}
	next := s
	next.Workload.PodTemplate.Spec.Containers = append([]V1Alpha2Container(nil), s.Workload.PodTemplate.Spec.Containers...)
	next.Workload.PodTemplate.Spec.Containers[0].Image = "example.com/host@sha256:" + strings.Repeat("a", 64)
	a := LiveBlueGreenApprovalIdentity{Source: V1Alpha2ClusterRef{Namespace: "ns", Name: "source", UID: "source-uid"}, SourceRV: "11", ServiceUID: "service-uid", ServiceRV: "12", SourceSecretUID: "secret-uid", SourceSecretRV: "13", RosterCount: 3}
	plan, err := PlanV1Alpha2LiveBlueGreen(NewLiveBlueGreenApproval(a, s, next, p))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(mustMarshal(p))); err != nil {
		t.Fatalf("fixture source profile: %v", err)
	}
	if _, err := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(mustMarshal(plan.private.targetProfile))); err != nil {
		t.Fatalf("fixture target profile: %v", err)
	}
	e := LiveBlueGreenObservationExpectation{TargetUID: "target-uid", TargetRV: "14", TargetSecretUID: "target-secret-uid", TargetSecretRV: "15"}
	meta := func(name, uid, rv string) object {
		return object{"name": name, "namespace": "ns", "uid": uid, "resourceVersion": rv}
	}
	clusterMeta := meta("source", a.Source.UID, a.SourceRV)
	clusterMeta["annotations"] = object{guardUpgradeStrategy: guardLiveBlueGreen}
	targetMeta := meta(plan.private.targetName, e.TargetUID, e.TargetRV)
	targetMeta["annotations"] = object{guardSource: plan.private.requestID, guardParent: "source", guardParentUID: a.Source.UID}
	secret := func(name, uid, rv string, profile V1Alpha2RuntimeProfile) object {
		return object{"apiVersion": "v1", "kind": "Secret", "metadata": meta(name, uid, rv), "immutable": true, "data": map[string][]byte{runtimeProfileKey(next.RuntimeProfileRef): mustMarshal(profile)}}
	}
	base := "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/ns/rhizaclusters/"
	core := "/api/v1/namespaces/ns/"
	objects := map[string]object{
		base + "source":                               {"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster", "metadata": clusterMeta, "spec": next},
		base + plan.private.targetName:                {"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster", "metadata": targetMeta, "spec": plan.private.targetSpec},
		core + "services/" + p.Service:                {"apiVersion": "v1", "kind": "Service", "metadata": meta(p.Service, a.ServiceUID, a.ServiceRV), "spec": object{"selector": object{guardClusterLabel: a.Source.UID, guardGenerationLabel: "0"}, "ports": []any{object{"port": 8080, "targetPort": 8080}}}},
		core + "secrets/runtime":                      secret("runtime", a.SourceSecretUID, a.SourceSecretRV, p),
		core + "secrets/" + plan.private.targetSecret: secret(plan.private.targetSecret, e.TargetSecretUID, e.TargetSecretRV, plan.private.targetProfile),
	}
	return plan, e, objects
}

func TestLiveBlueGreenPlanAndObservation(t *testing.T) {
	plan, e, objects := liveVerificationFixture(t)
	reads := map[string]int{}
	deny := ""
	change := ""
	k := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodGet {
			t.Fatal("unexpected write")
		}
		if r.URL.Path == deny {
			return phase2Response(403, "secret-bearing response"), nil
		}
		obj, ok := objects[r.URL.Path]
		if !ok {
			return phase2Response(404, ""), nil
		}
		reads[r.URL.Path]++
		var copy object
		_ = json.Unmarshal(mustMarshal(obj), &copy)
		if r.URL.Path == change && reads[r.URL.Path] == 2 {
			asObject(copy["metadata"])["resourceVersion"] = "changed"
		}
		return phase2Response(200, string(mustMarshal(copy))), nil
	}).Kube
	observed, err := CompareV1Alpha2LiveBlueGreenCallerAssertions(t.Context(), k, plan, e)
	if err != nil {
		t.Fatal(err)
	}
	assertUnverifiedComparison(t, observed)
	for path := range objects {
		if reads[path] != 2 {
			t.Fatalf("path not bracketed: %s", path)
		}
	}
	for path := range objects {
		reads = map[string]int{}
		change = path
		if _, err := CompareV1Alpha2LiveBlueGreenCallerAssertions(t.Context(), k, plan, e); err == nil {
			t.Fatalf("accepted changed RV: %s", path)
		}
	}
	change = ""
	deny = "/api/v1/namespaces/ns/secrets/runtime"
	if _, err := CompareV1Alpha2LiveBlueGreenCallerAssertions(t.Context(), k, plan, e); err == nil || strings.Contains(err.Error(), "secret-bearing") {
		t.Fatal("access denial not safely rejected")
	}
	for _, value := range []string{fmt.Sprintf("%v", plan), fmt.Sprintf("%+v", plan), fmt.Sprintf("%#v", plan), string(mustMarshal(plan))} {
		if strings.Contains(value, "sensitive-admin-token") {
			t.Fatal("plan disclosed secret")
		}
	}
	wrong := e
	wrong.TargetUID = "other"
	deny = ""
	if _, err := CompareV1Alpha2LiveBlueGreenCallerAssertions(t.Context(), k, plan, wrong); err == nil {
		t.Fatal("accepted wrong target UID")
	}
}

func assertUnverifiedComparison(t *testing.T, got LiveBlueGreenCallerAssertedComparison) {
	t.Helper()
	if got.Kind != "caller_asserted_comparison" || got.Authorization != "not_authorized" || got.SourceHistory != "unverified" || got.Roster != "unverified" || got.Reservation != "unverified" || got.Admission != "unverified" || got.Seal != "unverified" || got.Activation != "unverified" {
		t.Fatal("comparison exposed an authorization or verified evidence")
	}
	var encoded map[string]any
	if json.Unmarshal(mustMarshal(got), &encoded) != nil {
		t.Fatal("invalid comparison JSON")
	}
	for _, key := range []string{"source_history", "roster", "reservation", "admission", "seal", "activation"} {
		if encoded[key] != "unverified" {
			t.Fatalf("missing machine-readable %s", key)
		}
	}
	if encoded["kind"] != "caller_asserted_comparison" || encoded["authorization"] != "not_authorized" {
		t.Fatal("ambiguous comparison JSON")
	}
}

func TestLiveBlueGreenCallerAssertionsNeverAuthorize(t *testing.T) {
	for _, kind := range []string{"forged-source-history", "forged-roster"} {
		t.Run(kind, func(t *testing.T) {
			original, e, objects := liveVerificationFixture(t)
			a := original.private.approval
			if kind == "forged-source-history" {
				a.SourceSpec.Workload.PodTemplate.Metadata = &V1Alpha2PodMetadata{Labels: map[string]string{"claimed": "forged"}}
			} else {
				a.RosterCount = 5
			}
			p, err := PlanV1Alpha2LiveBlueGreen(LiveBlueGreenApproval{private: &a})
			if err != nil {
				t.Fatal(err)
			}
			// Model GET objects consistent with those assertions. Even a complete
			// match cannot authenticate the source history or roster.
			objects["/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/ns/rhizaclusters/"+p.private.targetName]["spec"] = p.private.targetSpec
			k := phase2Store(t, func(r *http.Request) (*http.Response, error) {
				return phase2Response(200, string(mustMarshal(objects[r.URL.Path]))), nil
			}).Kube
			got, err := CompareV1Alpha2LiveBlueGreenCallerAssertions(t.Context(), k, p, e)
			if err != nil {
				t.Fatal(err)
			}
			assertUnverifiedComparison(t, got)
		})
	}
}

func TestLiveBlueGreenApprovalJSONRedacted(t *testing.T) {
	p, _, _ := liveVerificationFixture(t)
	a := p.private.approval
	secret := "sensitive-template-value"
	a.SourceSpec.Workload.PodTemplate.Spec.Containers[0].Env = []V1Alpha2EnvVar{{Name: "SECRET", Value: &secret}}
	a.ApprovedSpec.Workload.PodTemplate.Spec.Containers[0].Env = []V1Alpha2EnvVar{{Name: "SECRET", Value: &secret}}
	approval := LiveBlueGreenApproval{private: &a}
	for _, value := range []any{approval, &approval, struct{ Approval LiveBlueGreenApproval }{approval}, map[string]any{"nested": []any{approval, &approval}}, p} {
		b, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(b), "sensitive-admin-token") || strings.Contains(string(b), secret) || strings.Contains(string(b), "SECRET") {
			t.Fatal("JSON disclosed profile or template contents")
		}
	}
	for _, value := range []string{fmt.Sprintf("%v", approval), fmt.Sprintf("%+v", approval), fmt.Sprintf("%#v", approval)} {
		if strings.Contains(value, "sensitive-admin-token") || strings.Contains(value, secret) {
			t.Fatal("format disclosed profile or template contents")
		}
	}
}

// Genesis history retains container identity, not a commitment to env/args.
// A later matching identity must not be promoted into a full source proof.
func TestLiveBlueGreenGenesisIdentityCannotProveTemplateHistory(t *testing.T) {
	p, _, _ := liveVerificationFixture(t)
	profile := p.private.approval.Profile
	original := p.private.approval.SourceSpec.Workload.PodTemplate
	altered := original
	altered.Spec.Containers = append([]V1Alpha2Container(nil), original.Spec.Containers...)
	altered.Spec.Containers[0].Args = []string{"different-argument"}
	if guardSourceIdentity(original.Spec.Containers) != guardSourceIdentity(altered.Spec.Containers) {
		t.Fatal("fixture unexpectedly changed the retained source identity")
	}
	if noPVCBlueGreenDigest(original) == noPVCBlueGreenDigest(altered) {
		t.Fatal("fixture failed to change the complete workload")
	}
	ref := p.private.approval.Source
	profile.CommittedPodTemplate = &original
	assignment := guardAssignmentID(ref, "deployment-uid", profile)
	profile.CommittedPodTemplate = &altered
	if guardAssignmentID(ref, "deployment-uid", profile) != assignment {
		t.Fatal("fixture unexpectedly bound template contents to assignment")
	}
}

func TestLiveBlueGreenAllFormattingRedacted(t *testing.T) {
	p, _, _ := liveVerificationFixture(t)
	a := p.private.approval
	secret := "sensitive-template-value"
	a.SourceSpec.Workload.PodTemplate.Spec.Containers[0].Env = []V1Alpha2EnvVar{{Name: "PRIVATE_ENV_MARKER", Value: &secret}}
	a.ApprovedSpec.Workload.PodTemplate.Spec.Containers[0].Args = []string{"sensitive-arg-value"}
	p.private.approval = a
	approval := LiveBlueGreenApproval{private: &a}
	values := []any{approval, &approval, p, &p, []any{approval, &p}, struct {
		Approval LiveBlueGreenApproval
		Plan     LiveBlueGreenPlan
	}{approval, p}, map[string]any{"approval": &approval, "plan": p}}
	for _, value := range values {
		for _, verb := range []string{"v", "+v", "#v", "s", "q", "d", "#d", "x", "f", "t", "w", "z"} {
			format := "%" + verb
			for _, output := range []string{fmt.Sprintf(format, value), fmt.Errorf("wrapped: "+format, value).Error()} {
				for _, marker := range []string{"sensitive-admin-token", secret, "PRIVATE_ENV_MARKER", "sensitive-arg-value"} {
					if strings.Contains(output, marker) {
						t.Fatalf("format verb %s for %T leaked sensitive data", verb, value)
					}
				}
			}
		}
	}
	for _, value := range []any{p, &p, struct{ Plan LiveBlueGreenPlan }{p}} {
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		for _, identifier := range []string{p.private.requestID, p.private.targetName, p.private.targetSecret} {
			if strings.Contains(string(encoded), identifier) {
				t.Fatal("plan JSON disclosed deterministic identifier")
			}
		}
	}
}

func TestLiveBlueGreenObservationRejectsMismatches(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(LiveBlueGreenPlan, map[string]object)
	}{
		{"source revision", func(p LiveBlueGreenPlan, m map[string]object) {
			asObject(m["/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/ns/rhizaclusters/source"]["spec"])["logicalID"] = "changed"
		}},
		{"target revision", func(p LiveBlueGreenPlan, m map[string]object) {
			asObject(m["/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/ns/rhizaclusters/"+p.private.targetName]["spec"])["logicalID"] = "changed"
		}},
		{"target owner", func(p LiveBlueGreenPlan, m map[string]object) {
			asObject(nested(m["/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/ns/rhizaclusters/"+p.private.targetName], "metadata", "annotations"))[guardParentUID] = "other"
		}},
		{"secret replaced", func(p LiveBlueGreenPlan, m map[string]object) {
			asObject(m["/api/v1/namespaces/ns/secrets/"+p.private.targetSecret]["metadata"])["uid"] = "other"
		}},
		{"secret contents", func(p LiveBlueGreenPlan, m map[string]object) {
			m["/api/v1/namespaces/ns/secrets/"+p.private.targetSecret]["data"] = object{"runtime.json": "c2Vuc2l0aXZlLWFkbWluLXRva2Vu"}
		}},
		{"service selector", func(p LiveBlueGreenPlan, m map[string]object) {
			asObject(nested(m["/api/v1/namespaces/ns/services/"+p.private.approval.Profile.Service], "spec", "selector"))[guardClusterLabel] = "other"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, e, original := liveVerificationFixture(t)
			objects := map[string]object{}
			for path, value := range original {
				var copy object
				if json.Unmarshal(mustMarshal(value), &copy) != nil {
					t.Fatal("fixture")
				}
				objects[path] = copy
			}
			tc.mutate(p, objects)
			k := phase2Store(t, func(r *http.Request) (*http.Response, error) {
				return phase2Response(200, string(mustMarshal(objects[r.URL.Path]))), nil
			}).Kube
			result, err := CompareV1Alpha2LiveBlueGreenCallerAssertions(t.Context(), k, p, e)
			if err == nil || result != (LiveBlueGreenCallerAssertedComparison{}) {
				t.Fatal("mismatch accepted")
			}
			if strings.Contains(err.Error(), "sensitive-admin-token") {
				t.Fatal("error disclosed secret")
			}
		})
	}
}
