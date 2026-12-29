package operator

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strings"
	"testing"
	"time"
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
	dr := guardIntent{version: "before-ack-v1", originalUID: "svc-uid"}
	bg1 := guardIntent{version: "before-ack-v1", originalUID: "svc-uid", upgradeDigest: "example/sql@sha256:" + strings.Repeat("2", 64)}
	bg2 := guardIntent{version: "before-ack-v1", originalUID: "svc-uid", upgradeDigest: "example/sql@sha256:" + strings.Repeat("3", 64)}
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

func testLiveNoPVCDeploymentForSpec(t *testing.T, ref V1Alpha2ClusterRef, p V1Alpha2RuntimeProfile, spec V1Alpha2ClusterSpec, depUID string) map[string]any {
	t.Helper()
	podSpec, err := V1Alpha2ManagedSQLPodSpec(ref, p, spec.Workload.PodTemplate.Spec.Containers, runtimeProfileKey(spec.RuntimeProfileRef))
	if err != nil {
		t.Fatalf("V1Alpha2ManagedSQLPodSpec: %v", err)
	}
	if err := ApplyV1Alpha2PodTemplate(podSpec, spec.Workload.PodTemplate); err != nil {
		t.Fatalf("ApplyV1Alpha2PodTemplate: %v", err)
	}
	depName, err := V1Alpha2GenesisDeploymentName(ref.UID)
	if err != nil {
		t.Fatalf("V1Alpha2GenesisDeploymentName: %v", err)
	}
	labels := map[string]string{guardClusterLabel: ref.UID, guardGenerationLabel: "0"}
	tplMeta := map[string]any{"labels": labels}
	if err := ApplyV1Alpha2PodTemplateMetadata(tplMeta, spec.Workload.PodTemplate); err != nil {
		t.Fatalf("ApplyV1Alpha2PodTemplateMetadata: %v", err)
	}
	return map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":            depName,
			"namespace":       ref.Namespace,
			"uid":             depUID,
			"resourceVersion": "1",
			"generation":      1,
			"ownerReferences": []any{map[string]any{
				"apiVersion": V1Alpha2APIVersion,
				"kind":       "RhizaCluster",
				"name":       ref.Name,
				"uid":        ref.UID,
				"controller": true,
			}},
		},
		"spec": map[string]any{
			"replicas": 3,
			"template": map[string]any{
				"metadata": tplMeta,
				"spec":     podSpec,
			},
		},
	}
}

func TestDetectNoPVCBlueGreenSidecarImageUpgrade(t *testing.T) {
	p := phase9RuntimeProfile()
	p.WriterImage = "example.com/app@sha256:" + strings.Repeat("1", 64)
	p.InitImage = "example.com/init@sha256:" + strings.Repeat("a", 64)
	p.Service = "rhiza-sql"
	p.PeerPort = 9443
	p.Policy = AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}
	p.ProfileSecretName = "rhiza-profile"

	ref := V1Alpha2ClusterRef{Name: "sql", Namespace: "ns", UID: "src-uid"}
	depUID := "dep-uid-1"
	origSpec := V1Alpha2ClusterSpec{
		LogicalID:           "sql",
		ApplicationProtocol: p.ApplicationProtocol,
		RuntimeProfileRef:   &V1Alpha2RuntimeProfileRef{Name: p.ProfileSecretName},
		Workload: V1Alpha2Workload{
			PodTemplate: V1Alpha2PodTemplate{
				Spec: V1Alpha2PodSpec{Containers: sidecarContainers(p.WriterImage)},
			},
		},
	}
	liveDep := testLiveNoPVCDeploymentForSpec(t, ref, p, origSpec, depUID)
	kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		b, _ := json.Marshal(liveDep)
		return phase2Response(200, string(b)), nil
	}).Kube
	snap := V1Alpha2StatusSnapshot{
		ref: ref,
		authority: V1Alpha2AuthorityView{
			Binding: V1Alpha2AuthorityBinding{DeploymentUID: depUID},
		},
	}

	// Unchanged spec must not trigger blue-green.
	changed, _, err := detectNoPVCBlueGreenUpgrade(context.Background(), kube, ref, p, snap, origSpec)
	if err != nil || changed {
		t.Fatalf("expected unchanged spec to return (false, nil), got (%v, %v)", changed, err)
	}

	// Digest-pinned sidecar upgrade with unchanged primary image triggers blue-green.
	newSidecar := "example.com/sidecar@sha256:" + strings.Repeat("c", 64)
	updatedSpec := origSpec
	updatedContainers := sidecarContainers(p.WriterImage)
	updatedContainers[1].Image = newSidecar
	updatedSpec.Workload.PodTemplate.Spec.Containers = updatedContainers

	changed, srcSpec, err := detectNoPVCBlueGreenUpgrade(context.Background(), kube, ref, p, snap, updatedSpec)
	if err != nil || !changed {
		t.Fatalf("expected digest-pinned sidecar upgrade to trigger blue-green, got (%v, %v)", changed, err)
	}
	if srcSpec.Workload.PodTemplate.Spec.Containers[1].Image != origSpec.Workload.PodTemplate.Spec.Containers[1].Image {
		t.Fatalf("expected sourceSpec sidecar image %q, got %q", origSpec.Workload.PodTemplate.Spec.Containers[1].Image, srcSpec.Workload.PodTemplate.Spec.Containers[1].Image)
	}
	reqID := strings.Repeat("d", 64)
	_, targetProfile, targetSpec, err := plannedNoPVCBlueGreenTarget(srcSpec, updatedSpec, p, reqID)
	if err != nil {
		t.Fatalf("plannedNoPVCBlueGreenTarget: %v", err)
	}
	if targetProfile.WriterImage != p.WriterImage || targetSpec.Workload.PodTemplate.Spec.Containers[1].Image != newSidecar {
		t.Fatalf("unexpected target state: writer=%q sidecar=%q", targetProfile.WriterImage, targetSpec.Workload.PodTemplate.Spec.Containers[1].Image)
	}
	if noPVCBlueGreenDigest(origSpec.Workload.PodTemplate) == noPVCBlueGreenDigest(updatedSpec.Workload.PodTemplate) {
		t.Fatal("expected distinct blue-green digest for sidecar image upgrade")
	}

	// Mutable sidecar tag must be rejected.
	badSpec := origSpec
	badContainers := sidecarContainers(p.WriterImage)
	badContainers[1].Image = "example.com/sidecar:v2"
	badSpec.Workload.PodTemplate.Spec.Containers = badContainers
	if _, _, err := detectNoPVCBlueGreenUpgrade(context.Background(), kube, ref, p, snap, badSpec); err == nil {
		t.Fatal("expected mutable tag sidecar upgrade to be rejected")
	}
}

func TestNoPVCRepeatedSidecarRollouts(t *testing.T) {
	p := phase9RuntimeProfile()
	p.WriterImage = "example.com/app@sha256:" + strings.Repeat("1", 64)
	p.InitImage = "example.com/init@sha256:" + strings.Repeat("a", 64)
	p.Service, p.ProfileSecretName, p.PeerPort = "rhiza-sql", "runtime", 9443
	p.Policy = AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}
	ref := V1Alpha2ClusterRef{Name: "sql", Namespace: "ns", UID: "src-uid"}
	current := V1Alpha2ClusterSpec{
		LogicalID: "sql", ApplicationProtocol: p.ApplicationProtocol,
		RuntimeProfileRef: &V1Alpha2RuntimeProfileRef{Name: p.ProfileSecretName},
	}
	containers := sidecarContainers(p.WriterImage)
	app, a := containers[0], containers[1]
	b := a
	b.Name = "metrics"
	c := b
	c.Name = "monitor"
	modified := c
	modified.Args = []string{"--verbose"}
	current.Workload.PodTemplate.Spec.Containers = []V1Alpha2Container{app}
	snap := V1Alpha2StatusSnapshot{ref: ref, authority: V1Alpha2AuthorityView{Binding: V1Alpha2AuthorityBinding{DeploymentUID: "dep"}}}
	for i, want := range [][]V1Alpha2Container{
		{app, a}, {app, a, b}, {app, b, a}, {app, c, a}, {app, modified, a}, {app, modified}, {app},
	} {
		live := testLiveNoPVCDeploymentForSpec(t, ref, p, current, "dep")
		kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
			return phase2Response(200, string(mustMarshal(live))), nil
		}).Kube
		next := current
		next.Workload.PodTemplate.Spec.Containers = want
		snap.object = map[string]json.RawMessage{"metadata": mustMarshal(object{"generation": 8})}
		unbound := p
		unbound.CommittedPodTemplate = nil
		if i != 4 {
			if changed, _, err := detectNoPVCBlueGreenUpgrade(t.Context(), kube, ref, unbound, snap, next); err == nil || changed {
				t.Fatalf("step %d: unbound structural drift accepted after unrelated generation bump", i)
			}
		}
		snap.object["status"] = mustMarshal(object{"guardSourceIdentity": strings.Repeat("0", 64)})
		if changed, _, err := detectNoPVCBlueGreenUpgrade(t.Context(), kube, ref, unbound, snap, next); err == nil || changed {
			t.Fatalf("step %d: mismatched source identity accepted", i)
		}
		snap.object["status"] = mustMarshal(object{"guardSourceIdentity": guardSourceIdentity(current.Workload.PodTemplate.Spec.Containers)})
		for _, committed := range []*V1Alpha2PodTemplate{nil, &current.Workload.PodTemplate} {
			profile := p
			profile.CommittedPodTemplate = committed
			mutable := a
			mutable.Name, mutable.Image = "extra", "example.com/extra:latest"
			for _, invalid := range [][]V1Alpha2Container{{a, app}, {app, mutable}} {
				bad := current
				bad.Workload.PodTemplate.Spec.Containers = invalid
				if _, _, err := detectNoPVCBlueGreenUpgrade(t.Context(), kube, ref, profile, snap, bad); err == nil {
					t.Fatalf("step %d: invalid update admitted", i)
				}
			}
			changed, source, err := detectNoPVCBlueGreenUpgrade(t.Context(), kube, ref, profile, snap, next)
			if err != nil || !changed || hashJSON(testLiveNoPVCDeploymentForSpec(t, ref, profile, source, "dep")) != hashJSON(live) {
				t.Fatalf("step %d: incorrect source or missed upgrade: changed=%v err=%v", i, changed, err)
			}
		}
		_, target, spec, err := plannedNoPVCBlueGreenTarget(current, next, p, noPVCBlueGreenDigest(next.Workload.PodTemplate))
		if err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if target.CommittedPodTemplate == nil || target.WriterImage != app.Image || noPVCBlueGreenDigest(*target.CommittedPodTemplate) != noPVCBlueGreenDigest(next.Workload.PodTemplate) {
			t.Fatalf("step %d: target differs from desired template", i)
		}
		if changed, _, err := detectNoPVCBlueGreenUpgrade(t.Context(), nil, ref, target, snap, spec); err != nil || changed {
			t.Fatalf("step %d: redundant rollout: %v", i, err)
		}
		p, current = target, spec
	}
}

func TestDetectNoPVCBlueGreenNonImagePodTemplateUpdate(t *testing.T) {
	p := phase9RuntimeProfile()
	p.WriterImage = "example.com/app@sha256:" + strings.Repeat("1", 64)
	p.InitImage = "example.com/init@sha256:" + strings.Repeat("a", 64)
	p.Service = "rhiza-sql"
	p.PeerPort = 9443
	p.Policy = AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}
	p.ProfileSecretName = "rhiza-profile"

	ref := V1Alpha2ClusterRef{Name: "sql", Namespace: "ns", UID: "src-uid"}
	depUID := "dep-uid-2"
	origSpec := V1Alpha2ClusterSpec{
		LogicalID:           "sql",
		ApplicationProtocol: p.ApplicationProtocol,
		RuntimeProfileRef:   &V1Alpha2RuntimeProfileRef{Name: p.ProfileSecretName},
		Workload: V1Alpha2Workload{
			PodTemplate: V1Alpha2PodTemplate{
				Spec: V1Alpha2PodSpec{Containers: sidecarContainers(p.WriterImage)[:1]},
			},
		},
	}
	liveDep := testLiveNoPVCDeploymentForSpec(t, ref, p, origSpec, depUID)
	kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		b, _ := json.Marshal(liveDep)
		return phase2Response(200, string(b)), nil
	}).Kube
	snap := V1Alpha2StatusSnapshot{
		ref: ref,
		authority: V1Alpha2AuthorityView{
			Binding: V1Alpha2AuthorityBinding{DeploymentUID: depUID},
		},
	}

	// Patch env + volumeMounts while keeping image unchanged (#597).
	flagVal := "enabled"
	updatedSpec := origSpec
	updatedContainers := append([]V1Alpha2Container(nil), origSpec.Workload.PodTemplate.Spec.Containers...)
	updatedContainers[0].Env = []V1Alpha2EnvVar{{Name: "CUSTOM_FLAG", Value: &flagVal}}
	updatedContainers[0].VolumeMounts = []V1Alpha2VolumeMount{{Name: "extra-cfg", MountPath: "/etc/extra", ReadOnly: true}}
	updatedSpec.Workload.PodTemplate.Spec.Containers = updatedContainers
	updatedSpec.Workload.PodTemplate.Spec.Volumes = []json.RawMessage{json.RawMessage(`{"name":"extra-cfg","configMap":{"name":"app-cfg"}}`)}

	changed, srcSpec, err := detectNoPVCBlueGreenUpgrade(context.Background(), kube, ref, p, snap, updatedSpec)
	if err != nil || !changed {
		t.Fatalf("expected non-image podTemplate update to trigger blue-green, got (%v, %v)", changed, err)
	}
	if len(srcSpec.Workload.PodTemplate.Spec.Containers[0].Env) != 0 || len(srcSpec.Workload.PodTemplate.Spec.Containers[0].VolumeMounts) != 0 {
		t.Fatalf("expected sourceSpec to reflect live Deployment without new env/mounts, got env=%+v mounts=%+v",
			srcSpec.Workload.PodTemplate.Spec.Containers[0].Env, srcSpec.Workload.PodTemplate.Spec.Containers[0].VolumeMounts)
	}
	reqID := strings.Repeat("e", 64)
	_, targetProfile, targetSpec, err := plannedNoPVCBlueGreenTarget(srcSpec, updatedSpec, p, reqID)
	if err != nil {
		t.Fatalf("plannedNoPVCBlueGreenTarget: %v", err)
	}
	if targetProfile.WriterImage != p.WriterImage || len(targetSpec.Workload.PodTemplate.Spec.Containers[0].Env) != 1 || targetSpec.Workload.PodTemplate.Spec.Containers[0].Env[0].Name != "CUSTOM_FLAG" {
		t.Fatalf("unexpected target state: %+v", targetSpec.Workload.PodTemplate.Spec.Containers[0])
	}
	if noPVCBlueGreenDigest(origSpec.Workload.PodTemplate) == noPVCBlueGreenDigest(updatedSpec.Workload.PodTemplate) {
		t.Fatal("expected distinct blue-green digest for non-image podTemplate update")
	}
}

func TestApplicationInitPendingBackoffAndImmediateConvergence(t *testing.T) {
	origNow := appInitPendingNow
	t.Cleanup(func() {
		appInitPendingNow = origNow
		clearAppInitPending("uid-pending-598")
	})
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	appInitPendingNow = func() time.Time { return now }

	currentRV := "10"
	kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		body := `{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaClusterList","metadata":{"resourceVersion":"` + currentRV + `"},"items":[{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","metadata":{"name":"demo","namespace":"default","uid":"uid-pending-598","resourceVersion":"` + currentRV + `"},"spec":{"logicalID":"demo","replicas":3,"genesisIntent":"Create","workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"example/app@sha256:` + strings.Repeat("1", 64) + `"}]}}}}}]}`
		return phase2Response(200, body), nil
	}).Kube
	kube.Namespace = "default"

	var buf bytes.Buffer
	origOut := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(origOut) })

	calls := 0
	returnPending := true
	reconcile := func(_ context.Context, _ V1Alpha2ClusterRef) error {
		calls++
		if returnPending {
			return ErrV1Alpha2ApplicationInitPending
		}
		return nil
	}

	// Scan 1: runs and logs non-error pending backoff (30s).
	if err := initializeV1Alpha2ListWithContext(context.Background(), kube, reconcile); err != nil {
		t.Fatalf("scan 1: %v", err)
	}
	if calls != 1 {
		t.Fatalf("expected 1 reconcile call after scan 1, got %d", calls)
	}
	if strings.Contains(buf.String(), "missing application evidence") || !strings.Contains(buf.String(), "awaiting initial application evidence") {
		t.Fatalf("unexpected log output: %q", buf.String())
	}

	// Scan 2 (10s later, same RV): skipped due to 30s backoff.
	now = now.Add(10 * time.Second)
	if err := initializeV1Alpha2ListWithContext(context.Background(), kube, reconcile); err != nil {
		t.Fatalf("scan 2: %v", err)
	}
	if calls != 1 {
		t.Fatalf("expected reconcile to be skipped during backoff, got %d calls", calls)
	}

	// Scan 3 (31s total, same RV): runs again and doubles backoff to 1m.
	now = now.Add(21 * time.Second)
	if err := initializeV1Alpha2ListWithContext(context.Background(), kube, reconcile); err != nil {
		t.Fatalf("scan 3: %v", err)
	}
	if calls != 2 {
		t.Fatalf("expected 2 reconcile calls after backoff elapsed, got %d", calls)
	}

	// Scan 4 (5s later, RV changed to 11 because host consumed applicationInit): runs immediately!
	now = now.Add(5 * time.Second)
	currentRV = "11"
	returnPending = false
	if err := initializeV1Alpha2ListWithContext(context.Background(), kube, reconcile); err != nil {
		t.Fatalf("scan 4: %v", err)
	}
	if calls != 3 {
		t.Fatalf("expected immediate reconcile when resourceVersion changed, got %d calls", calls)
	}
}

func TestNoPVCBlueGreenNoFalsePositiveWithK8sDefaults(t *testing.T) {
	p := phase9RuntimeProfile()
	p.WriterImage = "example.com/app@sha256:" + strings.Repeat("1", 64)
	p.InitImage = "example.com/init@sha256:" + strings.Repeat("a", 64)
	p.Service = "rhiza-sql"
	p.PeerPort = 9443
	p.Policy = AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}
	p.ProfileSecretName = "rhiza-profile"

	ref := V1Alpha2ClusterRef{Name: "sql", Namespace: "ns", UID: "src-uid"}
	depUID := "dep-uid-defaults"
	origSpec := V1Alpha2ClusterSpec{
		LogicalID:           "sql",
		ApplicationProtocol: p.ApplicationProtocol,
		RuntimeProfileRef:   &V1Alpha2RuntimeProfileRef{Name: p.ProfileSecretName},
		Workload: V1Alpha2Workload{
			PodTemplate: V1Alpha2PodTemplate{
				Spec: V1Alpha2PodSpec{
					Containers: []V1Alpha2Container{{
						Name:      "app",
						Image:     p.WriterImage,
						Resources: json.RawMessage(`{"requests":{"cpu":"1000m","memory":"1024Mi"},"limits":{"cpu":2,"memory":"2048Mi"}}`),
						Ports:     []V1Alpha2ContainerPort{{Name: "http", ContainerPort: 8080}, {Name: "peer-quic", ContainerPort: 9443, Protocol: "UDP"}},
						Env: []V1Alpha2EnvVar{
							{Name: "MY_POD", ValueFrom: json.RawMessage(`{"fieldRef":{"fieldPath":"metadata.name"}}`)},
						},
						VolumeMounts: []V1Alpha2VolumeMount{{Name: "cfg", MountPath: "/etc/cfg", ReadOnly: true}},
					}},
					Volumes:     []json.RawMessage{json.RawMessage(`{"name":"cfg","configMap":{"name":"app-cfg"}}`)},
					Tolerations: []json.RawMessage{json.RawMessage(`{"key":"dedicated","value":"rhiza","effect":"NoSchedule"}`)},
				},
			},
		},
	}

	// Simulate Kubernetes API server materialized defaults on the live Deployment.
	liveDep := testLiveNoPVCDeploymentForSpec(t, ref, p, origSpec, depUID)
	podSpec := liveDep["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	podSpec["terminationGracePeriodSeconds"] = int64(30)
	podSpec["tolerations"] = []any{map[string]any{"key": "dedicated", "operator": "Equal", "value": "rhiza", "effect": "NoSchedule"}}
	vols := podSpec["volumes"].([]any)
	for _, v := range vols {
		vm := v.(map[string]any)
		if vm["name"] == "cfg" {
			vm["configMap"].(map[string]any)["defaultMode"] = 420
		}
	}
	ctr0 := podSpec["containers"].([]map[string]any)[0]
	ctr0["resources"] = map[string]any{
		"requests": map[string]any{"cpu": "1", "memory": "1Gi"},
		"limits":   map[string]any{"cpu": "2", "memory": "2Gi"},
	}
	for _, rawEnv := range ctr0["env"].([]any) {
		em := rawEnv.(map[string]any)
		if em["name"] == "MY_POD" {
			em["valueFrom"].(map[string]any)["fieldRef"].(map[string]any)["apiVersion"] = "v1"
		}
	}

	kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		b, _ := json.Marshal(liveDep)
		return phase2Response(200, string(b)), nil
	}).Kube
	snap := V1Alpha2StatusSnapshot{
		ref:       ref,
		authority: V1Alpha2AuthorityView{Binding: V1Alpha2AuthorityBinding{DeploymentUID: depUID}},
		object:    map[string]json.RawMessage{"metadata": json.RawMessage(`{"generation":2}`)},
	}

	changed, _, err := detectNoPVCBlueGreenUpgrade(context.Background(), kube, ref, p, snap, origSpec)
	if err != nil || changed {
		t.Fatalf("expected K8s API defaults to NOT trigger false-positive blue-green rollout, got (%v, %v)", changed, err)
	}
}

func TestNoPVCBlueGreenDigestCanonicalization(t *testing.T) {
	tpl1 := V1Alpha2PodTemplate{
		Spec: V1Alpha2PodSpec{
			Containers: []V1Alpha2Container{{
				Name:      "app",
				Image:     "example.com/app@sha256:" + strings.Repeat("1", 64),
				Resources: json.RawMessage(`{"limits":{"cpu":"1","memory":"1Gi"},"requests":{"memory":"512Mi","cpu":"500m"}}`),
			}},
			Volumes: []json.RawMessage{json.RawMessage(`{"name":"cfg","configMap":{"name":"app-cfg"}}`)},
		},
	}
	tpl2 := V1Alpha2PodTemplate{
		Spec: V1Alpha2PodSpec{
			Containers: []V1Alpha2Container{{
				Name:      "app",
				Image:     "example.com/app@sha256:" + strings.Repeat("1", 64),
				Resources: json.RawMessage(`{ "requests": { "cpu": "500m", "memory": "512Mi" }, "limits": { "memory": "1Gi", "cpu": "1" } }`),
			}},
			Volumes: []json.RawMessage{json.RawMessage(`{ "configMap": { "name": "app-cfg" }, "name": "cfg" }`)},
		},
	}
	if noPVCBlueGreenDigest(tpl1) != noPVCBlueGreenDigest(tpl2) {
		t.Fatalf("expected canonicalized blue-green digest to match across JSON key orderings")
	}
}

func TestNoPVCBlueGreenSidecarEnvProbeAndPeerQuicOnly(t *testing.T) {
	p := phase9RuntimeProfile()
	p.WriterImage = "example.com/app@sha256:" + strings.Repeat("1", 64)
	p.InitImage = "example.com/init@sha256:" + strings.Repeat("a", 64)
	p.Service = "rhiza-sql"
	p.PeerPort = 9443
	p.Policy = AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}
	p.ProfileSecretName = "rhiza-profile"

	ref := V1Alpha2ClusterRef{Name: "sql", Namespace: "ns", UID: "src-uid"}
	depUID := "dep-uid-sidecar-edge"
	podNameVal := "sidecar-val"
	origSpec := V1Alpha2ClusterSpec{
		LogicalID:           "sql",
		ApplicationProtocol: p.ApplicationProtocol,
		RuntimeProfileRef:   &V1Alpha2RuntimeProfileRef{Name: p.ProfileSecretName},
		Workload: V1Alpha2Workload{
			PodTemplate: V1Alpha2PodTemplate{
				Spec: V1Alpha2PodSpec{
					Containers: []V1Alpha2Container{
						{
							Name:  "app",
							Image: p.WriterImage,
							// peer-quic only (no http port) + omitted readinessProbe: valid at genesis.
							Ports: []V1Alpha2ContainerPort{{Name: "peer-quic", ContainerPort: 9443, Protocol: "UDP"}},
						},
						{
							Name:           "sidecar",
							Image:          "example.com/sidecar@sha256:" + strings.Repeat("b", 64),
							Env:            []V1Alpha2EnvVar{{Name: "SIDECAR_OPT", Value: &podNameVal}},
							ReadinessProbe: &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Port: 8081, Path: "/healthz"}},
						},
					},
				},
			},
		},
	}
	liveDep := testLiveNoPVCDeploymentForSpec(t, ref, p, origSpec, depUID)
	kube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		b, _ := json.Marshal(liveDep)
		return phase2Response(200, string(b)), nil
	}).Kube
	snap := V1Alpha2StatusSnapshot{
		ref:       ref,
		authority: V1Alpha2AuthorityView{Binding: V1Alpha2AuthorityBinding{DeploymentUID: depUID}},
		object:    map[string]json.RawMessage{"metadata": json.RawMessage(`{"generation":2}`)},
	}

	// Unchanged origSpec with sidecar readinessProbe must NOT trigger blue-green at generation=2.
	changedOrig, _, err := detectNoPVCBlueGreenUpgrade(context.Background(), kube, ref, p, snap, origSpec)
	if err != nil || changedOrig {
		t.Fatalf("expected unchanged origSpec with sidecar readinessProbe to return (false, nil), got (%v, %v)", changedOrig, err)
	}

	// Update sidecar readinessProbe path -> must trigger blue-green and validate sourceSpec.
	updatedSpec := origSpec
	updatedContainers := append([]V1Alpha2Container(nil), origSpec.Workload.PodTemplate.Spec.Containers...)
	updatedContainers[1].ReadinessProbe = &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Port: 8081, Path: "/ready"}}
	updatedSpec.Workload.PodTemplate.Spec.Containers = updatedContainers

	changed, srcSpec, err := detectNoPVCBlueGreenUpgrade(context.Background(), kube, ref, p, snap, updatedSpec)
	if err != nil || !changed {
		t.Fatalf("expected sidecar readinessProbe change to trigger blue-green, got (%v, %v)", changed, err)
	}
	if len(srcSpec.Workload.PodTemplate.Spec.Containers[1].Env) != 1 || srcSpec.Workload.PodTemplate.Spec.Containers[1].Env[0].Name != "SIDECAR_OPT" {
		t.Fatalf("expected sidecar SIDECAR_OPT env to be preserved in sourceSpec, got %+v", srcSpec.Workload.PodTemplate.Spec.Containers[1].Env)
	}
	if err := validateGuardWorkload(srcSpec, p); err != nil {
		t.Fatalf("validateGuardWorkload(srcSpec) failed for peer-quic-only primary container: %v", err)
	}

	// At metadata.generation == 1 (CR never mutated), Deployment divergence must NOT trigger blue-green.
	snapGen1 := snap
	snapGen1.object = map[string]json.RawMessage{"metadata": json.RawMessage(`{"generation":1}`)}
	changed, _, err = detectNoPVCBlueGreenUpgrade(context.Background(), kube, ref, p, snapGen1, updatedSpec)
	if err != nil || changed {
		t.Fatalf("expected generation=1 divergence to fail closed (not trigger blue-green), got (%v, %v)", changed, err)
	}

	// When CommittedPodTemplate is recorded on the immutable profile Secret,
	// Deployment tampering without CR edit must NOT trigger blue-green.
	pCommitted := p
	committedCopy := origSpec.Workload.PodTemplate
	pCommitted.CommittedPodTemplate = &committedCopy
	changed, _, err = detectNoPVCBlueGreenUpgrade(context.Background(), kube, ref, pCommitted, snap, origSpec)
	if err != nil || changed {
		t.Fatalf("expected matching CommittedPodTemplate to return (false, nil), got (%v, %v)", changed, err)
	}
	changed, committedSrc, err := detectNoPVCBlueGreenUpgrade(context.Background(), kube, ref, pCommitted, snap, updatedSpec)
	if err != nil || !changed || committedSrc.Workload.PodTemplate.Spec.Containers[1].ReadinessProbe.HTTPGet.Path != "/healthz" {
		t.Fatalf("expected CommittedPodTemplate sourceSpec on CR update, got changed=%v err=%v", changed, err)
	}

	// Empty slices/maps in spec.Workload.PodTemplate must round-trip cleanly
	// through ensureNoPVCTargetProfileSecret without reflect.DeepEqual mismatch.
	emptySliceSpec := origSpec
	emptySliceSpec.Workload.PodTemplate.Metadata = &V1Alpha2PodMetadata{Labels: map[string]string{}}
	emptySliceContainers := append([]V1Alpha2Container(nil), origSpec.Workload.PodTemplate.Spec.Containers...)
	emptySliceContainers[0].Env = []V1Alpha2EnvVar{}
	emptySliceContainers[0].VolumeMounts = []V1Alpha2VolumeMount{}
	emptySliceSpec.Workload.PodTemplate.Spec.Containers = emptySliceContainers
	_, targetProfile, _, err := plannedNoPVCBlueGreenTarget(origSpec, emptySliceSpec, p, strings.Repeat("f", 64))
	if err != nil {
		t.Fatalf("plannedNoPVCBlueGreenTarget with empty slices/maps: %v", err)
	}
	var storedSecret map[string]any
	secretKube := phase2Store(t, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPost {
			_ = json.NewDecoder(r.Body).Decode(&storedSecret)
			storedSecret["metadata"].(map[string]any)["uid"] = "sec-uid"
			return phase2Response(201, "{}"), nil
		}
		b, _ := json.Marshal(storedSecret)
		return phase2Response(200, string(b)), nil
	}).Kube
	if err := ensureNoPVCTargetProfileSecret(context.Background(), secretKube, ref, V1Alpha2ManagedRuntimeProfileKey, targetProfile); err != nil {
		t.Fatalf("ensureNoPVCTargetProfileSecret failed on empty slices/maps: %v", err)
	}
}
