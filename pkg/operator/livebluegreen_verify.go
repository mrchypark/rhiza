package operator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
)

// LiveBlueGreenApproval contains caller-asserted inputs, not Kubernetes evidence.
// Specs and Profile can contain secrets. Its JSON and formatting are redacted;
// callers must also protect any extracted fields and other serialization formats.
// RosterCount is the caller-asserted certified roster size, not a roster proof.
type liveBlueGreenApprovalData struct {
	Source                                                           V1Alpha2ClusterRef
	SourceRV, ServiceUID, ServiceRV, SourceSecretUID, SourceSecretRV string
	SourceSpec, ApprovedSpec                                         V1Alpha2ClusterSpec
	Profile                                                          V1Alpha2RuntimeProfile
	RosterCount                                                      int
}

// LiveBlueGreenApproval is opaque so even fmt's bad-verb diagnostic cannot
// recursively print the sensitive profile and workload fields.
type LiveBlueGreenApproval struct{ private *liveBlueGreenApprovalData }

// LiveBlueGreenApprovalIdentity contains non-secret caller assertions.
type LiveBlueGreenApprovalIdentity struct {
	Source                                                           V1Alpha2ClusterRef
	SourceRV, ServiceUID, ServiceRV, SourceSecretUID, SourceSecretRV string
	RosterCount                                                      int
}

// NewLiveBlueGreenApproval retains the supplied sensitive inputs. Callers must
// protect those arguments and must not mutate them concurrently with planning.
func NewLiveBlueGreenApproval(identity LiveBlueGreenApprovalIdentity, sourceSpec, approvedSpec V1Alpha2ClusterSpec, profile V1Alpha2RuntimeProfile) LiveBlueGreenApproval {
	return LiveBlueGreenApproval{private: &liveBlueGreenApprovalData{Source: identity.Source, SourceRV: identity.SourceRV, ServiceUID: identity.ServiceUID, ServiceRV: identity.ServiceRV, SourceSecretUID: identity.SourceSecretUID, SourceSecretRV: identity.SourceSecretRV, RosterCount: identity.RosterCount, SourceSpec: sourceSpec, ApprovedSpec: approvedSpec, Profile: profile}}
}

func (a LiveBlueGreenApproval) String() string               { return "LiveBlueGreenApproval{redacted}" }
func (a LiveBlueGreenApproval) GoString() string             { return "LiveBlueGreenApproval{redacted}" }
func (a LiveBlueGreenApproval) MarshalJSON() ([]byte, error) { return []byte(`"redacted"`), nil }

// Format redacts all verbs, including invalid verbs used by fmt diagnostics.
func (a LiveBlueGreenApproval) Format(s fmt.State, _ rune) {
	_, _ = io.WriteString(s, "LiveBlueGreenApproval{redacted}")
}

// LiveBlueGreenPlan has deliberately opaque contents: it may retain secrets.
// It is not a Kubernetes observation or admission, seal, or activation proof.
type LiveBlueGreenPlan struct{ private *liveBlueGreenPlanData }
type liveBlueGreenPlanData struct {
	approval                            liveBlueGreenApprovalData
	requestID, targetName, targetSecret string
	targetSpec                          V1Alpha2ClusterSpec
	targetProfile                       V1Alpha2RuntimeProfile
}

// LiveBlueGreenPlannedIdentifiers are the only public plan output.
type LiveBlueGreenPlannedIdentifiers struct {
	RequestID, TargetName, TargetSecretName string
}

func (p LiveBlueGreenPlan) String() string               { return "LiveBlueGreenPlan{redacted}" }
func (p LiveBlueGreenPlan) GoString() string             { return "LiveBlueGreenPlan{redacted}" }
func (p LiveBlueGreenPlan) MarshalJSON() ([]byte, error) { return []byte(`"redacted"`), nil }

// Format redacts all verbs, including invalid verbs used by fmt diagnostics.
func (p LiveBlueGreenPlan) Format(s fmt.State, _ rune) {
	_, _ = io.WriteString(s, "LiveBlueGreenPlan{redacted}")
}

// Identifiers explicitly exposes deterministic operation-derived identifiers.
// Low-entropy template guesses may be tested against them; restrict their
// distribution to authorized consumers.
func (p LiveBlueGreenPlan) Identifiers() LiveBlueGreenPlannedIdentifiers {
	if p.private == nil {
		return LiveBlueGreenPlannedIdentifiers{}
	}
	return LiveBlueGreenPlannedIdentifiers{p.private.requestID, p.private.targetName, p.private.targetSecret}
}

// PlanV1Alpha2LiveBlueGreen computes a plan from caller assertions only.
// It performs no I/O and does not authenticate the source revision or roster.
func PlanV1Alpha2LiveBlueGreen(input LiveBlueGreenApproval) (LiveBlueGreenPlan, error) {
	var zero LiveBlueGreenPlan
	if input.private == nil {
		return zero, fmt.Errorf("invalid live blue-green approval")
	}
	a := *input.private
	ref := a.Source
	if !validNamespace(ref.Namespace) || len(ref.Name) > 253 || !v1alpha2Name.MatchString(ref.Name) || !validInitString(ref.UID) ||
		!validInitString(a.SourceRV) || !validInitString(a.ServiceUID) || !validInitString(a.ServiceRV) ||
		!validInitString(a.SourceSecretUID) || !validInitString(a.SourceSecretRV) || a.RosterCount < 3 || a.RosterCount > 64 ||
		a.ApprovedSpec.RuntimeProfileRef == nil || a.ApprovedSpec.RuntimeProfileRef.Name != a.Profile.ProfileSecretName ||
		len(a.SourceSpec.Workload.PodTemplate.Spec.Containers) == 0 || len(a.ApprovedSpec.Workload.PodTemplate.Spec.Containers) == 0 {
		return zero, fmt.Errorf("invalid live blue-green approval")
	}
	if !validV1Alpha2ProfileSecretName(a.Profile.ProfileSecretName) || !validRuntimeProfileKey(runtimeProfileKey(a.ApprovedSpec.RuntimeProfileRef)) {
		return zero, fmt.Errorf("invalid live blue-green approval")
	}
	if a.Profile.GuardVersion() != BeforeAckVersion && a.Profile.GuardVersion() != AsyncVersion ||
		managedHTTPPort(a.SourceSpec.Workload.PodTemplate.Spec.Containers[0]) != managedHTTPPort(a.ApprovedSpec.Workload.PodTemplate.Spec.Containers[0]) {
		return zero, fmt.Errorf("invalid live blue-green profile")
	}
	old := a.SourceSpec
	old.Workload = a.ApprovedSpec.Workload
	if !reflect.DeepEqual(old, a.ApprovedSpec) || noPVCBlueGreenDigest(a.SourceSpec.Workload.PodTemplate) == noPVCBlueGreenDigest(a.ApprovedSpec.Workload.PodTemplate) {
		return zero, fmt.Errorf("invalid live blue-green revision")
	}
	intent := guardIntent{version: a.Profile.GuardVersion(), originalUID: a.ServiceUID, liveUpgrade: true, upgradeDigest: noPVCBlueGreenDigest(a.ApprovedSpec.Workload.PodTemplate)}
	id := intent.requestID(ref)
	_, targetProfile, targetSpec, err := plannedNoPVCBlueGreenTarget(a.SourceSpec, a.ApprovedSpec, a.Profile, id)
	if err != nil {
		return zero, fmt.Errorf("invalid live blue-green plan")
	}
	if targetSpec.SeedSource != nil || (targetSpec.GenesisIntent != nil && *targetSpec.GenesisIntent == "Seed") {
		create := "Create"
		targetSpec.GenesisIntent = &create
		targetSpec.SeedSource = nil
	}
	count := int32(a.RosterCount)
	targetSpec.Replicas = &count
	// Detach all caller-owned maps and slices, including the private profile.
	// This private alias intentionally bypasses the public redacting marshaler.
	// The bytes remain local and must never be returned or logged.
	type privateApproval liveBlueGreenApprovalData
	raw, err := json.Marshal(struct {
		Approval privateApproval
		Spec     V1Alpha2ClusterSpec
		Profile  V1Alpha2RuntimeProfile
	}{privateApproval(a), targetSpec, targetProfile})
	if err != nil {
		return zero, fmt.Errorf("invalid live blue-green plan")
	}
	var detached struct {
		Approval privateApproval
		Spec     V1Alpha2ClusterSpec
		Profile  V1Alpha2RuntimeProfile
	}
	if json.Unmarshal(raw, &detached) != nil {
		return zero, fmt.Errorf("invalid live blue-green plan")
	}
	return LiveBlueGreenPlan{private: &liveBlueGreenPlanData{approval: liveBlueGreenApprovalData(detached.Approval), requestID: id, targetName: guardTargetPrefix + id[:40], targetSecret: noPVCTargetSecretName(id), targetSpec: detached.Spec, targetProfile: detached.Profile}}, nil
}

// LiveBlueGreenObservationExpectation is caller-supplied target identity, not evidence.
type LiveBlueGreenObservationExpectation struct {
	TargetUID, TargetRV, TargetSecretUID, TargetSecretRV string
}

// LiveBlueGreenCallerAssertedComparison is never an approval or an operator
// target proof. Every evidence field remains unverified even on a match.
type LiveBlueGreenCallerAssertedComparison struct {
	Kind                                                                        string `json:"kind"`
	Authorization                                                               string `json:"authorization"`
	SourceHistory                                                               string `json:"source_history"`
	Roster                                                                      string `json:"roster"`
	Reservation                                                                 string `json:"reservation"`
	Admission                                                                   string `json:"admission"`
	Seal                                                                        string `json:"seal"`
	Activation                                                                  string `json:"activation"`
	SourceUID, SourceRV, ServiceUID, ServiceRV, SourceSecretUID, SourceSecretRV string
	TargetUID, TargetRV, TargetSecretUID, TargetSecretRV                        string
}

// CompareV1Alpha2LiveBlueGreenCallerAssertions checks trusted Kubernetes GETs, including repeated
// UID/RV reads. It cannot prevent changes after the last read, establish an atomic
// multi-object snapshot, or prove caller-asserted source history and roster. A
// successful comparison must never be used to approve an operation.
func CompareV1Alpha2LiveBlueGreenCallerAssertions(ctx context.Context, k *Kubernetes, p LiveBlueGreenPlan, e LiveBlueGreenObservationExpectation) (LiveBlueGreenCallerAssertedComparison, error) {
	var zero LiveBlueGreenCallerAssertedComparison
	if p.private == nil {
		return zero, fmt.Errorf("invalid live blue-green observation")
	}
	plan := p.private
	a := plan.approval
	if k == nil || k.Namespace != a.Source.Namespace || plan.requestID == "" || !validInitString(e.TargetUID) || !validInitString(e.TargetRV) || !validInitString(e.TargetSecretUID) || !validInitString(e.TargetSecretRV) || e.TargetUID == a.Source.UID {
		return zero, fmt.Errorf("invalid live blue-green observation")
	}
	base := "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/" + a.Source.Namespace + "/rhizaclusters/"
	core := "/api/v1/namespaces/" + a.Source.Namespace + "/"
	paths := []string{base + a.Source.Name, core + "services/" + a.Profile.Service, core + "secrets/" + a.Profile.ProfileSecretName, base + plan.targetName, core + "secrets/" + plan.targetSecret}
	uids := []string{a.Source.UID, a.ServiceUID, a.SourceSecretUID, e.TargetUID, e.TargetSecretUID}
	rvs := []string{a.SourceRV, a.ServiceRV, a.SourceSecretRV, e.TargetRV, e.TargetSecretRV}
	names := []string{a.Source.Name, a.Profile.Service, a.Profile.ProfileSecretName, plan.targetName, plan.targetSecret}
	kinds := []string{"RhizaCluster", "Service", "Secret", "RhizaCluster", "Secret"}
	read := func(i int) (object, error) {
		var o object
		if err := k.Get(ctx, paths[i], &o); err != nil {
			return nil, fmt.Errorf("live blue-green object unavailable")
		}
		api := "v1"
		if i == 0 || i == 3 {
			api = V1Alpha2APIVersion
		}
		if o["apiVersion"] != api || o["kind"] != kinds[i] || str(nested(o, "metadata", "name")) != names[i] || str(nested(o, "metadata", "namespace")) != a.Source.Namespace || str(nested(o, "metadata", "uid")) != uids[i] || str(nested(o, "metadata", "resourceVersion")) != rvs[i] || nested(o, "metadata", "deletionTimestamp") != nil {
			return nil, fmt.Errorf("live blue-green object identity changed")
		}
		return o, nil
	}
	objects := make([]object, len(paths))
	for i := range paths {
		o, err := read(i)
		if err != nil {
			return zero, err
		}
		objects[i] = o
	}
	var spec V1Alpha2ClusterSpec
	if json.Unmarshal(mustMarshal(objects[0]["spec"]), &spec) != nil || !reflect.DeepEqual(spec, a.ApprovedSpec) || nested(objects[0], "metadata", "annotations", guardUpgradeStrategy) != guardLiveBlueGreen || !guardSelector(objects[1], a.Source.UID) || validateGuardService(objects[1], a.Profile.Service, a.ApprovedSpec.Workload.PodTemplate.Spec.Containers[0], a.Profile.PeerPort) != nil {
		return zero, fmt.Errorf("live blue-green source mismatch")
	}
	if nested(objects[3], "metadata", "annotations", guardSource) != plan.requestID || nested(objects[3], "metadata", "annotations", guardParent) != a.Source.Name || nested(objects[3], "metadata", "annotations", guardParentUID) != a.Source.UID || !sameJSON(mustMarshal(objects[3]["spec"]), mustMarshal(plan.targetSpec)) {
		return zero, fmt.Errorf("live blue-green target mismatch")
	}
	for _, i := range []int{2, 4} {
		if objects[i]["immutable"] != true {
			return zero, fmt.Errorf("live blue-green profile mismatch")
		}
		var data map[string][]byte
		if json.Unmarshal(mustMarshal(objects[i]["data"]), &data) != nil {
			return zero, fmt.Errorf("live blue-green profile mismatch")
		}
		got, err := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(data[runtimeProfileKey(a.ApprovedSpec.RuntimeProfileRef)]))
		want := a.Profile
		if i == 4 {
			want = plan.targetProfile
		}
		if err != nil || !reflect.DeepEqual(got, want) {
			return zero, fmt.Errorf("live blue-green profile mismatch")
		}
	}
	for i := range paths {
		if _, err := read(i); err != nil {
			return zero, err
		}
	}
	return LiveBlueGreenCallerAssertedComparison{
		Kind: "caller_asserted_comparison", Authorization: "not_authorized",
		SourceHistory: "unverified", Roster: "unverified", Reservation: "unverified",
		Admission: "unverified", Seal: "unverified", Activation: "unverified",
		SourceUID: a.Source.UID, SourceRV: a.SourceRV, ServiceUID: a.ServiceUID, ServiceRV: a.ServiceRV,
		SourceSecretUID: a.SourceSecretUID, SourceSecretRV: a.SourceSecretRV,
		TargetUID: e.TargetUID, TargetRV: e.TargetRV, TargetSecretUID: e.TargetSecretUID, TargetSecretRV: e.TargetSecretRV,
	}, nil
}
