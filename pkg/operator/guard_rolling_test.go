package operator

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func rollingFixture(t *testing.T) (V1Alpha2StatusSnapshot, V1Alpha2RuntimeProfile, V1Alpha2ClusterSpec, object) {
	t.Helper()
	p := testGuardProfile()
	p.PeerPort = 9443
	s := V1Alpha2StatusSnapshot{
		ref:       V1Alpha2ClusterRef{Namespace: "ns", Name: "app", UID: "uid"},
		authority: V1Alpha2AuthorityView{Binding: V1Alpha2AuthorityBinding{DeploymentUID: "dep"}},
		object:    map[string]json.RawMessage{},
	}
	spec := V1Alpha2ClusterSpec{LogicalID: "app", ApplicationProtocol: p.ApplicationProtocol, RuntimeProfileRef: &V1Alpha2RuntimeProfileRef{Name: p.ProfileSecretName}}
	spec.Workload.PodTemplate.Spec.Containers = sidecarContainers(p.WriterImage)
	d := testLiveNoPVCDeploymentForSpec(t, s.ref, p, spec, "dep")
	d["spec"].(map[string]any)["strategy"] = managedRolloutStrategy()
	d["status"] = object{"observedGeneration": 1, "replicas": 3, "updatedReplicas": 3, "readyReplicas": 3, "availableReplicas": 3}
	var dep object
	if err := json.Unmarshal(mustMarshal(d), &dep); err != nil {
		t.Fatal(err)
	}
	return s, p, spec, dep
}

// Recovery may start with a lost quorum while the Deployment still has
// two active revisions. Neither the Pod's label nor its image is sufficient
// on its own: the owner chain must bind it to the corresponding revision.
func TestGuardRollingRecoveryRechecksBothReplicaSetsAndOriginalAssignment(t *testing.T) {
	s, p, spec, dep := rollingFixture(t)
	count := int32(3)
	spec.Replicas = &count
	var members []V1Alpha2BootstrapMember
	for i := 1; i <= 3; i++ {
		uid := fmt.Sprintf("voter%d", i)
		members = append(members, V1Alpha2BootstrapMember{PodUID: uid, Member: quepaxa.Member{ID: mustManagedNodeID(t, uid), PeerURL: fmt.Sprintf("quic://10.1.0.%d:9443", i), PublicKey: quepaxa.PublicKey{byte(i)}}})
	}
	slices.SortFunc(members, func(a, b V1Alpha2BootstrapMember) int {
		return strings.Compare(string(a.Member.ID), string(b.Member.ID))
	})
	plan, boot, err := BuildV1Alpha2RuntimePlan(s.ref, spec.LogicalID, "dep", p, members)
	if err != nil {
		t.Fatal(err)
	}
	newSpec := spec
	newSpec.Workload.PodTemplate.Spec.Containers = sidecarContainers("example.com/new@sha256:" + strings.Repeat("a", 64))[:1]
	next := p
	next.WriterImage = newSpec.Workload.PodTemplate.Spec.Containers[0].Image
	next.CommittedPodTemplate = &newSpec.Workload.PodTemplate
	stage := guardStage{Deployment: str(nested(dep, "metadata", "name")), Spec: spec, installedProfile: &p, rollingTarget: &next, Target: V1Alpha2BeforeAckTarget{Ref: s.ref, Assignment: plan, Bootstrap: boot}}
	oldPod, err := guardWriterTemplate(s.ref, p, spec)
	if err != nil {
		t.Fatal(err)
	}
	newPod, err := guardWriterTemplate(s.ref, next, newSpec)
	if err != nil {
		t.Fatal(err)
	}
	revision := func(rev string) object { return object{"deployment.kubernetes.io/revision": rev} }
	owner := func(kind, uid string) []any { return []any{object{"kind": kind, "uid": uid, "controller": true}} }
	rs := func(uid, rev string, pod object) object {
		return object{"metadata": object{"uid": uid, "annotations": revision(rev), "ownerReferences": owner("Deployment", "dep")}, "spec": object{"replicas": 1, "template": object{"spec": pod}}}
	}
	asObject(dep["metadata"])["annotations"] = revision("2")
	asObject(nested(dep, "spec", "template"))["spec"] = newPod
	sets := []object{rs("old", "1", oldPod), rs("new", "2", newPod)}
	pod := guardRosterPod("voter1", "10.1.0.1")
	asObject(pod["metadata"])["labels"] = object{guardClusterLabel: s.ref.UID, guardGenerationLabel: "0"}
	asObject(pod["metadata"])["ownerReferences"] = owner("ReplicaSet", "old")
	pod["spec"] = oldPod
	k := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		var value any
		switch {
		case strings.HasSuffix(r.URL.Path, "/secrets/"+p.ProfileSecretName):
			value = object{"immutable": true, "metadata": object{"name": p.ProfileSecretName, "uid": "original", "namespace": s.ref.Namespace}, "data": map[string][]byte{runtimeProfileKey(spec.RuntimeProfileRef): mustMarshal(p)}}
		case strings.HasSuffix(r.URL.Path, "/deployments/"+stage.Deployment):
			value = dep
		case strings.HasSuffix(r.URL.Path, "/replicasets"):
			value = object{"items": sets}
		case strings.HasSuffix(r.URL.Path, "/pods"):
			value = object{"items": []object{pod}}
		default:
			t.Fatalf("unexpected request %s", r.URL.Path)
		}
		return phase2Response(200, string(mustMarshal(value))), nil
	}).Kube
	w := guardWriters{kube: k, profile: p}
	if got, err := w.verifySourceWriters(t.Context(), stage); err != nil || len(got) != 1 {
		t.Fatalf("verified mixed rollout should admit DR inventory, got %d: %v", len(got), err)
	}
	pod["spec"] = newPod
	if _, err := w.verifySourceWriters(t.Context(), stage); err == nil {
		t.Fatal("new writer under old ReplicaSet accepted")
	}
	asObject(pod["metadata"])["ownerReferences"] = owner("ReplicaSet", "new")
	if _, err := w.verifySourceWriters(t.Context(), stage); err != nil {
		t.Fatal(err)
	}
	sets = append(sets, rs("another", "1", oldPod))
	if _, err := w.verifySourceWriters(t.Context(), stage); err == nil {
		t.Fatal("third active ReplicaSet accepted")
	}
	sets = sets[1:2]
	w.profile = next
	stage.Spec = newSpec
	stage.rollingTarget = nil
	if _, err := w.verifySourceWriters(t.Context(), stage); err != nil {
		t.Fatalf("post-rollout DR lost original assignment: %v", err)
	}
	stage.installedProfile = nil
	if _, err := w.verifySourceWriters(t.Context(), stage); err == nil {
		t.Fatal("recomputed genesis assignment accepted")
	}
}

func TestGuardRollingRequiresExplicitStrategyAndExclusiveAdmission(t *testing.T) {
	s, _, spec, _ := rollingFixture(t)
	for _, value := range []string{"", "BlueGreen", "LiveBlueGreen", "Rolling", "Unsupported"} {
		s.object["metadata"] = mustMarshal(object{"annotations": object{guardUpgradeStrategy: value}})
		got, err := guardDeploymentStrategy(s)
		if (err != nil) != (value == "Unsupported") || err == nil && got != value && !(value == "" && got == "BlueGreen") {
			t.Fatalf("strategy %q: got=%q err=%v", value, got, err)
		}
	}
	digest := s.rolloutDigest(spec.Workload.PodTemplate)
	s.authorityRaw = mustMarshal(object{"guardRolloutPending": digest})
	a := V1Alpha2AdmissionSnapshot{status: s}
	if !replicaStepPending(a) || a.SQLReservationsClosed() {
		t.Fatal("pending rollout must exclude scale but not block writes")
	}
	if _, err := (V1Alpha2BeforeAckRequest{}).bindTarget(a); err == nil {
		t.Fatal("unverified recovery preempted pending rollout")
	}
	s.authorityRaw = mustMarshal(object{"guardRolloutPending": "invalid"})
	if _, err := readGuardRollout(s); err == nil || !guardRolloutPending(s) {
		t.Fatal("malformed pending state must fail closed")
	}
}

func TestGuardRollingRequiresStableDeployment(t *testing.T) {
	s, _, _, dep := rollingFixture(t)
	if !stableRollingDeployment(dep, s, 3) {
		t.Fatal("stable cohort rejected")
	}
	for _, change := range []struct {
		field, key string
		value      any
	}{
		{"metadata", "uid", "other"}, {"metadata", "generation", 2}, {"metadata", "deletionTimestamp", "now"},
		{"spec", "paused", true}, {"spec", "replicas", 4}, {"spec", "strategy", object{"type": "Recreate"}},
		{"status", "availableReplicas", 2}, {"status", "readyReplicas", 2}, {"status", "terminatingReplicas", 1},
	} {
		obj := asObject(dep[change.field])
		previous := obj[change.key]
		if err := json.Unmarshal(mustMarshal(change.value), &change.value); err != nil {
			t.Fatal(err)
		}
		obj[change.key] = change.value
		if stableRollingDeployment(dep, s, 3) {
			t.Errorf("accepted %s.%s=%v", change.field, change.key, change.value)
		}
		obj[change.key] = previous
	}
}

func TestGuardRollingRefuses64VoterAddFirst(t *testing.T) {
	s, p, spec, dep := rollingFixture(t)
	proposed := int32(63)
	spec.Replicas = &proposed
	for i := 0; i < 64; i++ {
		s.appliedVoterIDs = append(s.appliedVoterIDs, types.NodeID(fmt.Sprintf("m%02d", i)))
	}
	// No Kubernetes client: the refusal must happen before reserving the
	// rollout or changing even a single Pod of the 64-voter cohort.
	if err := reconcileGuardRollout(t.Context(), nil, V1Alpha2AdmissionSnapshot{status: s}, p, p, spec, guardRollout{}, nil); !errors.Is(err, errGuardRollingCapacity) {
		t.Fatalf("64 applied voters with 63 proposed: %v", err)
	}
	for _, size := range []int{63, 64} {
		asObject(dep["spec"])["replicas"] = float64(size)
		for _, key := range []string{"replicas", "updatedReplicas", "readyReplicas", "availableReplicas"} {
			asObject(dep["status"])[key] = float64(size)
		}
		if stableRollingDeployment(dep, s, size) != (size == 63) {
			t.Fatalf("%d voters: incorrect rolling capacity", size)
		}
	}
	// At 63, the intermediate 64-voter roster remains valid for DR.
	s.appliedVoterIDs = s.appliedVoterIDs[:63]
	final := append(slices.Clone(s.appliedVoterIDs[1:]), "new")
	s.repair = &V1Alpha2RepairRecord{State: "Closed", Plan: V1Alpha2RepairPlan{
		Sequence: V1Alpha2RepairAddThenRemove, OldNodeID: s.appliedVoterIDs[0],
		Replacement: V1Alpha2RepairMember{PodUID: "new", NodeID: "new"}, FinalVoterIDs: final,
	}}
	rp, err := guardRepairPreemptionState(s)
	if err != nil || len(rp.mid) != 64 || len(rp.final) != 63 {
		t.Fatalf("63→64→63 recovery preemption: %v", err)
	}
}

func TestGuardRollingAdmissionReadback(t *testing.T) {
	for _, prune := range []bool{false, true} {
		t.Run(fmt.Sprintf("prune=%t", prune), func(t *testing.T) {
			p := testGuardProfile()
			live := seededManagedClusterJSON(t, "", p.WriterImage)
			store := phase2Store(t, func(r *http.Request) (*http.Response, error) {
				switch {
				case r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/rhizaclusters/"+phase2Ref.Name):
				case r.Method == "PUT" && strings.HasSuffix(r.URL.Path, "/status"):
					var obj object
					if err := json.NewDecoder(r.Body).Decode(&obj); err != nil {
						t.Fatal(err)
					}
					asObject(obj["metadata"])["resourceVersion"] = "next"
					if prune {
						delete(asObject(nested(obj, "status", "authority")), "guardRolloutPending")
					}
					live = mustMarshal(obj)
				default:
					t.Fatalf("unreserved Deployment access %s %s", r.Method, r.URL.Path)
				}
				return phase2Response(200, string(live)), nil
			})
			a, err := LoadV1Alpha2Admission(t.Context(), store, phase2Ref)
			if err != nil {
				t.Fatal(err)
			}
			digest := hashJSON("revision")
			next, obs, err := updateV1Alpha2Admission(t.Context(), store, a, func(auth map[string]json.RawMessage) {
				auth["guardRolloutPending"] = mustMarshal(digest)
			})
			if prune {
				if !errors.Is(err, ErrV1Alpha2StatusOutcomeUnknown) || obs == V1Alpha2CASApplied {
					t.Fatal("pruned approval accepted")
				}
				return
			}
			if err != nil || obs != V1Alpha2CASApplied || !guardRolloutPending(next.status) {
				t.Fatalf("missing readback: %v, %v", obs, err)
			}
			if err := ReconcileV1Alpha2ManagedImageUpgrade(t.Context(), store.Kube, phase2Ref, p); err != nil {
				t.Fatal(err)
			}
			if err := (&guardIntent{sourceAuthority: a.Authority(), sourceSpec: a.status.object["spec"]}).check(t.Context(), next); err == nil {
				t.Fatal("stale DR approval accepted")
			}
		})
	}
}

func TestGuardRollingBindsWriterAndSidecarAcrossRestart(t *testing.T) {
	s, p, old, dep := rollingFixture(t)
	want := old
	want.Workload.PodTemplate.Spec.Containers = sidecarContainers("example.com/app@sha256:" + strings.Repeat("c", 64))[:1]
	digest := s.rolloutDigest(want.Workload.PodTemplate)
	_, target, _, err := plannedNoPVCBlueGreenTarget(old, want, p, digest)
	if err != nil {
		t.Fatal(err)
	}
	secret := object{"metadata": object{"name": target.ProfileSecretName, "namespace": s.ref.Namespace, "uid": "secret"}, "immutable": true,
		"data": map[string][]byte{runtimeProfileKey(old.RuntimeProfileRef): mustMarshal(target)}}
	k := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		if r.Method != "GET" || !strings.HasSuffix(r.URL.Path, "/secrets/"+target.ProfileSecretName) {
			t.Fatalf("unexpected %v %s", r.Method, r.URL.Path)
		}
		return phase2Response(200, string(mustMarshal(secret))), nil
	}).Kube
	effective, err := loadRollingTemplate(t.Context(), k, s, p, old, digest)
	if err != nil {
		t.Fatal(err)
	}
	if effective.WriterImage != target.WriterImage || effective.ProfileSecretName != p.ProfileSecretName || effective.CommittedPodTemplate == nil {
		t.Fatal("new writer did not retain original mounted profile")
	}
	if changed, _, err := detectNoPVCBlueGreenUpgrade(t.Context(), k, s.ref, effective, s, want); err != nil || changed {
		t.Fatalf("committed rollout triggered another upgrade: %v", err)
	}
	if changed, src, err := detectNoPVCBlueGreenUpgrade(t.Context(), k, s.ref, effective, s, old); err != nil || !changed || src.Workload.PodTemplate.Spec.Containers[0].Image != effective.WriterImage {
		t.Fatalf("next rollout lost committed source: %v", err)
	}
	if err := setManagedUpgradeTemplate(s.ref, effective, want, asObject(dep["spec"])); err != nil {
		t.Fatal(err)
	}
	var pod object
	if err := json.Unmarshal(mustMarshal(nested(dep, "spec", "template", "spec")), &pod); err != nil {
		t.Fatal(err)
	}
	containers := list(pod["containers"])
	if len(containers) != 1 || asObject(containers[0])["image"] != target.WriterImage || !managedRolloutStrategyMatches(mustMarshal(nested(dep, "spec", "strategy"))) {
		t.Fatal("writer/sidecar replacement or one-at-a-time strategy missing")
	}
	if err := checkGuardPod(pod, pod); err != nil {
		t.Fatal(err)
	}
	asObject(containers[0])["lifecycle"] = object{"preStop": object{"sleep": object{"seconds": 1}}}
	if err := checkGuardPod(pod, pod); err == nil {
		t.Fatal("arbitrary hook accepted")
	}
	secret["immutable"] = false
	if _, err := loadRollingTemplate(t.Context(), k, s, p, old, digest); err == nil {
		t.Fatal("mutable Secret accepted")
	}
	secret["immutable"] = true
	s.authority.Binding.DeploymentUID = "different"
	if _, err := loadRollingTemplate(t.Context(), k, s, p, old, digest); err == nil {
		t.Fatal("unrelated Deployment reused authorization")
	}
}
