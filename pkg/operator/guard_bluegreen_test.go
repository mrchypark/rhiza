package operator

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestPlannedNoPVCImageUpgradeTarget(t *testing.T) {
	p := phase9RuntimeProfile()
	p.WriterImage = "example/sql@sha256:" + strings.Repeat("1", 64)
	p.InitImage = "example/init@sha256:" + strings.Repeat("a", 64)
	p.Service = "rhiza-sql"
	p.Policy = AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}
	p.ProfileSecretName = "runtime"
	nextImg := "example/sql@sha256:" + strings.Repeat("2", 64)
	reqID := strings.Repeat("b", 64)

	spec := V1Alpha2ClusterSpec{
		LogicalID:           "sql",
		ApplicationProtocol: p.ApplicationProtocol,
		RuntimeProfileRef:   &V1Alpha2RuntimeProfileRef{Name: "runtime"},
		Workload: V1Alpha2Workload{
			PodTemplate: V1Alpha2PodTemplate{
				Spec: V1Alpha2PodSpec{
					Containers: []V1Alpha2Container{{
						Name:  "app",
						Image: nextImg,
						Ports: []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8080, Protocol: "TCP"}, {Name: "peer-quic", ContainerPort: 9090, Protocol: "UDP"}},
					}},
				},
			},
		},
	}

	if !isNoPVCImageUpgrade(spec, p) {
		t.Fatal("expected image upgrade detection for new digest on NoPVC")
	}

	sourceSpec, targetProfile, targetSpec, err := plannedNoPVCImageUpgradeTarget(spec, p, reqID)
	if err != nil {
		t.Fatalf("plannedNoPVCImageUpgradeTarget: %v", err)
	}
	if sourceSpec.Workload.PodTemplate.Spec.Containers[0].Image != p.WriterImage {
		t.Fatalf("sourceSpec image mismatch: got %q", sourceSpec.Workload.PodTemplate.Spec.Containers[0].Image)
	}
	if targetProfile.WriterImage != nextImg || targetSpec.RuntimeProfileRef.Name != targetProfile.ProfileSecretName {
		t.Fatalf("target profile/spec mismatch: %+v %+v", targetProfile, targetSpec.RuntimeProfileRef)
	}

	// Mutable tag must be rejected both by detection and planner.
	bad := spec
	bad.Workload.PodTemplate.Spec.Containers = []V1Alpha2Container{{
		Name:  "app",
		Image: "example/sql:v2",
		Ports: spec.Workload.PodTemplate.Spec.Containers[0].Ports,
	}}
	if isNoPVCImageUpgrade(bad, p) {
		t.Fatal("expected mutable tag to be rejected by isNoPVCImageUpgrade")
	}
	if _, _, _, err := plannedNoPVCImageUpgradeTarget(bad, p, reqID); err == nil {
		t.Fatal("expected mutable tag rejection for NoPVC blue-green upgrade")
	}
}

func TestEnsureNoPVCTargetProfileSecretIdempotent(t *testing.T) {
	p := phase9RuntimeProfile()
	p.WriterImage = "example/sql@sha256:" + strings.Repeat("2", 64)
	p.InitImage = "example/init@sha256:" + strings.Repeat("a", 64)
	p.Service = "rhiza-sql"
	p.Policy = AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}
	p.ProfileSecretName = "rhiza-profile-" + strings.Repeat("b", 40)

	var stored map[string]any
	kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		switch r.Method {
		case http.MethodPost:
			if stored != nil {
				return phase2Response(409, `{"reason":"AlreadyExists"}`), nil
			}
			if err := json.NewDecoder(r.Body).Decode(&stored); err != nil {
				return phase2Response(400, err.Error()), nil
			}
			stored["metadata"].(map[string]any)["uid"] = "sec-uid"
			return phase2Response(201, "{}"), nil
		case http.MethodGet:
			if stored == nil {
				return phase2Response(404, ""), nil
			}
			b, _ := json.Marshal(stored)
			return phase2Response(200, string(b)), nil
		}
		return phase2Response(405, ""), nil
	}).Kube

	ref := V1Alpha2ClusterRef{Name: "sql", Namespace: "ns", UID: "src-uid"}
	if err := ensureNoPVCTargetProfileSecret(context.Background(), kube, ref, V1Alpha2ManagedRuntimeProfileKey, p); err != nil {
		t.Fatalf("create target Secret: %v", err)
	}
	// Second call hits 409 Conflict and validates readback.
	if err := ensureNoPVCTargetProfileSecret(context.Background(), kube, ref, V1Alpha2ManagedRuntimeProfileKey, p); err != nil {
		t.Fatalf("idempotent 409 readback: %v", err)
	}
	if _, hasOwners := stored["metadata"].(map[string]any)["ownerReferences"]; hasOwners {
		t.Fatal("target profile Secret must not be owned solely by the retired source CR")
	}
}

func TestGuardIntentRequestIDSeparatesDRAndBlueGreen(t *testing.T) {
	ref := V1Alpha2ClusterRef{Name: "sql", Namespace: "ns", UID: "src-uid"}
	dr := guardIntent{version: "before-ack-guard-v1", originalUID: "svc-uid"}
	bg1 := guardIntent{version: "before-ack-guard-v1", originalUID: "svc-uid", upgradeDigest: "example/sql@sha256:" + strings.Repeat("2", 64)}
	bg2 := guardIntent{version: "before-ack-guard-v1", originalUID: "svc-uid", upgradeDigest: "example/sql@sha256:" + strings.Repeat("3", 64)}
	if dr.requestID(ref) == bg1.requestID(ref) || bg1.requestID(ref) == bg2.requestID(ref) {
		t.Fatal("DR and blue-green requestIDs must be distinct")
	}
}

func TestEmbeddedEnvIgnoresAndVerifiesGenerationGuard(t *testing.T) {
	p := phase9RuntimeProfile()
	p.WriterImage = "example/sql@sha256:" + strings.Repeat("1", 64)
	p.InitImage = "example/init@sha256:" + strings.Repeat("a", 64)
	p.Service = "rhiza-sql"
	p.Policy = AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}
	p.ProfileSecretName = "rhiza-profile"

	appVal := "managed"
	guardVal := p.GuardVersion()
	staleVal := "stale-version"
	want := []V1Alpha2EnvVar{{Name: "RHIZA_APP_MODE", Value: &appVal}}
	liveGood := []V1Alpha2EnvVar{
		{Name: "RHIZA_APP_MODE", Value: &appVal},
		{Name: GenerationGuardEnv, Value: &guardVal},
	}
	liveStale := []V1Alpha2EnvVar{
		{Name: "RHIZA_APP_MODE", Value: &appVal},
		{Name: GenerationGuardEnv, Value: &staleVal},
	}
	if !embeddedEnvEqual(liveGood, want) {
		t.Fatal("embeddedEnvEqual must ignore injected GenerationGuardEnv")
	}
	if !embeddedGenerationGuardEqual(liveGood, p) {
		t.Fatal("expected matching GenerationGuardEnv to pass")
	}
	if embeddedGenerationGuardEqual(want, p) {
		t.Fatal("expected missing GenerationGuardEnv to fail for guarded profile")
	}
	if embeddedGenerationGuardEqual(liveStale, p) {
		t.Fatal("expected stale GenerationGuardEnv to fail for guarded profile")
	}
	unGuarded := V1Alpha2RuntimeProfile{}
	if !embeddedGenerationGuardEqual(want, unGuarded) {
		t.Fatal("expected absent GenerationGuardEnv to pass for unguarded profile")
	}
	if embeddedGenerationGuardEqual(liveGood, unGuarded) {
		t.Fatal("expected unexpected GenerationGuardEnv to fail for unguarded profile")
	}
}
