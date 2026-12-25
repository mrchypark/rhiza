package operator

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
)

func sidecarContainers(primaryImage string) []V1Alpha2Container {
	return []V1Alpha2Container{
		{
			Name:  "app",
			Image: primaryImage,
			Ports: []V1Alpha2ContainerPort{
				{Name: "http", ContainerPort: 8080},
				{Name: "peer-quic", ContainerPort: 9443, Protocol: "UDP"},
			},
			ReadinessProbe: &V1Alpha2Probe{HTTPGet: &V1Alpha2HTTPGet{Port: 8080, Path: "/readyz"}},
		},
		{
			Name:  "sidecar",
			Image: "example.com/sidecar@sha256:" + strings.Repeat("b", 64),
		},
	}
}

func TestSidecarAllowedInPVCMountedAndNoPVCClusters(t *testing.T) {
	replicas := int32(3)
	intent := "Create"
	img := "example.com/app@sha256:" + strings.Repeat("a", 64)
	pvcCluster := V1Alpha2Cluster{
		APIVersion: V1Alpha2APIVersion,
		Kind:       "RhizaCluster",
		Spec: V1Alpha2ClusterSpec{
			LogicalID:           "sidecar-pvc",
			Replicas:            &replicas,
			GenesisIntent:       &intent,
			ApplicationProtocol: types.ManagedApplicationProtocolSQLKV,
			AutomaticRecovery:   "OFF",
			RuntimeProfileRef:   &V1Alpha2RuntimeProfileRef{Name: "rhiza-profile"},
			PersistentVolume:    &V1Alpha2PersistentVolume{Size: "1Gi"},
			Workload: V1Alpha2Workload{
				PodTemplate: V1Alpha2PodTemplate{
					Spec: V1Alpha2PodSpec{Containers: sidecarContainers(img)},
				},
			},
		},
	}
	if err := ValidateV1Alpha2Cluster(pvcCluster); err != nil {
		t.Fatalf("expected PVC cluster with sidecar to validate, got: %v", err)
	}

	profile := phase9RuntimeProfile()
	profile.ProfileSecretName = "rhiza-profile"
	profile.InitImage = "example.com/init@sha256:" + strings.Repeat("c", 64)
	profile.WriterImage = img
	profile.PeerPort = 9443
	ref := V1Alpha2ClusterRef{Namespace: "default", Name: "demo", UID: "uid-1"}
	pod, err := V1Alpha2ManagedSQLPodSpec(ref, profile, sidecarContainers(img))
	if err != nil {
		t.Fatalf("V1Alpha2ManagedSQLPodSpec with sidecar failed: %v", err)
	}
	ctrs := pod["containers"].([]map[string]any)
	if len(ctrs) != 2 {
		t.Fatalf("expected 2 containers, got %d", len(ctrs))
	}
	for _, m := range ctrs[1]["volumeMounts"].([]any) {
		if m.(map[string]any)["name"] == V1Alpha2BootstrapVolume {
			t.Fatalf("sidecar must not receive primary data volume mount")
		}
	}
}

func TestSidecarAllowedInNoPVCBlueGreenUpgrade(t *testing.T) {
	oldImg := "example.com/app@sha256:" + strings.Repeat("1", 64)
	newImg := "example.com/app@sha256:" + strings.Repeat("2", 64)
	p := phase9RuntimeProfile()
	p.ProfileSecretName = "rhiza-profile"
	p.InitImage = "example.com/init@sha256:" + strings.Repeat("3", 64)
	p.WriterImage = oldImg
	p.Service = "app-svc"
	p.PeerPort = 9443
	p.Policy = AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}
	spec := V1Alpha2ClusterSpec{
		RuntimeProfileRef:   &V1Alpha2RuntimeProfileRef{Name: "rhiza-profile"},
		ApplicationProtocol: p.ApplicationProtocol,
		Workload: V1Alpha2Workload{
			PodTemplate: V1Alpha2PodTemplate{
				Spec: V1Alpha2PodSpec{Containers: sidecarContainers(newImg)},
			},
		},
	}
	if !isNoPVCImageUpgrade(spec, p) {
		t.Fatalf("expected isNoPVCImageUpgrade to detect upgrade with sidecar present")
	}
	sourceSpec, targetProfile, targetSpec, err := plannedNoPVCImageUpgradeTarget(spec, p, strings.Repeat("a", 40))
	if err != nil {
		t.Fatalf("plannedNoPVCImageUpgradeTarget failed: %v", err)
	}
	if len(sourceSpec.Workload.PodTemplate.Spec.Containers) != 2 || sourceSpec.Workload.PodTemplate.Spec.Containers[0].Image != oldImg {
		t.Fatalf("unexpected source containers: %+v", sourceSpec.Workload.PodTemplate.Spec.Containers)
	}
	if targetProfile.WriterImage != newImg || len(targetSpec.Workload.PodTemplate.Spec.Containers) != 2 {
		t.Fatalf("unexpected target upgrade state: profile=%q containers=%d", targetProfile.WriterImage, len(targetSpec.Workload.PodTemplate.Spec.Containers))
	}
}

func TestValidateSupervisedPodWithSidecar(t *testing.T) {
	sec := object{
		"allowPrivilegeEscalation": false,
		"capabilities":             object{"drop": []any{"ALL"}},
	}
	pod := object{
		"metadata": object{
			"annotations": object{fencingProtocolAnnotation: "1"},
		},
		"spec": object{
			"containers": []any{
				object{
					"name":            "app",
					"command":         []any{"/usr/local/bin/rhiza-fencer"},
					"args":            []any{"supervise", "/usr/local/bin/app"},
					"securityContext": sec,
				},
				object{
					"name":            "sidecar",
					"command":         []any{"/usr/local/bin/sidecar"},
					"securityContext": sec,
				},
			},
		},
	}
	if err := validateSupervisedPod(pod); err == nil {
		t.Fatalf("expected supervised pod with unsupervised sidecar to be rejected fail-closed")
	}
	bad := object{
		"metadata": object{
			"annotations": object{fencingProtocolAnnotation: "1"},
		},
		"spec": object{
			"containers": []any{
				object{
					"name":            "app",
					"command":         []any{"/usr/local/bin/rhiza-fencer"},
					"args":            []any{"supervise", "/usr/local/bin/app"},
					"securityContext": sec,
				},
				object{
					"name":            "sidecar",
					"command":         []any{"/usr/local/bin/sidecar"},
					"readinessProbe":  object{"exec": object{"command": []any{"true"}}},
					"securityContext": sec,
				},
			},
		},
	}
	if err := validateSupervisedPod(bad); err == nil {
		t.Fatalf("expected supervised pod with sidecar exec probe to fail")
	}
}

func TestTransitionChecksAllContainers(t *testing.T) {
	zero := 0
	one := 1
	delTS := "2026-12-22T00:00:00Z"
	raw := json.RawMessage(`{}`)
	w := WorkloadTransition{Operation: "op-1"}

	var pod transitionPod
	pod.Metadata.DeletionTimestamp = &delTS
	pod.Metadata.Finalizers = []string{w.hold()}
	pod.Spec.RestartPolicy = "Always"
	pod.Spec.Containers = []struct {
		Name               string
		RestartPolicy      *string
		RestartPolicyRules []json.RawMessage
	}{
		{Name: "app"},
		{Name: "sidecar"},
	}
	pod.Status.Phase = "Succeeded"
	pod.Status.ContainerStatuses = []struct {
		Name         string
		ContainerID  string
		Ready        bool
		RestartCount *int
		LastState    map[string]json.RawMessage
		State        struct {
			Running, Waiting *json.RawMessage
			Terminated       *struct {
				ExitCode    *int
				Reason      string
				Signal      int
				ContainerID string
			}
		}
	}{
		{Name: "sidecar", ContainerID: "c2", RestartCount: &zero},
		{Name: "app", ContainerID: "c1", RestartCount: &zero},
	}
	pod.Status.ContainerStatuses[0].State.Terminated = &struct {
		ExitCode    *int
		Reason      string
		Signal      int
		ContainerID string
	}{ExitCode: &zero, Reason: "Completed", ContainerID: "c2"}
	pod.Status.ContainerStatuses[1].State.Terminated = &struct {
		ExitCode    *int
		Reason      string
		Signal      int
		ContainerID string
	}{ExitCode: &zero, Reason: "Completed", ContainerID: "c1"}

	if err := w.checkPod(pod, true); err != nil {
		t.Fatalf("expected multi-container clean exit to pass, got: %v", err)
	}

	// Failing sidecar exit code must fail transition verification.
	pod.Status.ContainerStatuses[0].State.Terminated.ExitCode = &one
	if err := w.checkPod(pod, true); err == nil {
		t.Fatalf("expected non-zero sidecar exit code to fail checkPod")
	}

	// Running state check requires all containers running and ready.
	pod.Metadata.DeletionTimestamp = nil
	pod.Status.Phase = "Running"
	pod.Status.ContainerStatuses[0].State.Terminated = nil
	pod.Status.ContainerStatuses[0].State.Running = &raw
	pod.Status.ContainerStatuses[0].Ready = true
	pod.Status.ContainerStatuses[1].State.Terminated = nil
	pod.Status.ContainerStatuses[1].State.Running = &raw
	pod.Status.ContainerStatuses[1].Ready = false
	if err := w.checkPod(pod, false); err == nil {
		t.Fatalf("expected unready container to fail running checkPod")
	}
	pod.Status.ContainerStatuses[1].Ready = true
	if err := w.checkPod(pod, false); err != nil {
		t.Fatalf("expected all-ready multi-container pod to pass, got: %v", err)
	}
}

func TestManagedPVCGuardBootstrapInitIncludesStatefulIdentity(t *testing.T) {
	p := phase9RuntimeProfile()
	p.ProfileSecretName = "rhiza-profile"
	p.InitImage = "example.com/init@sha256:" + strings.Repeat("c", 64)
	p.WriterImage = "example.com/app@sha256:" + strings.Repeat("a", 64)
	p.Service = "app-svc"
	p.PeerPort = 9443
	p.Policy = AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}
	ref := V1Alpha2ClusterRef{Namespace: "default", Name: "demo", UID: "uid-1"}
	pod, err := V1Alpha2ManagedSQLPodSpec(ref, p, sidecarContainers(p.WriterImage))
	if err != nil {
		t.Fatalf("V1Alpha2ManagedSQLPodSpec: %v", err)
	}
	podInit := pod["initContainers"].([]map[string]any)
	configureStatefulIdentity(podInit)
	want, _ := json.Marshal(podInit)

	// Replicate the overwrite path in bootstrap_members_v1alpha2.go with ManagedPVC + HasGuardProfile.
	pod2, err := V1Alpha2ManagedSQLPodSpec(ref, p, sidecarContainers(p.WriterImage))
	if err != nil {
		t.Fatalf("V1Alpha2ManagedSQLPodSpec(2): %v", err)
	}
	podInit2 := pod2["initContainers"].([]map[string]any)
	configureStatefulIdentity(podInit2)
	got, _ := json.Marshal(podInit2)
	if !bootstrapInitMatches(got, want) {
		t.Fatalf("expected PVC+Guard bootstrap init template to match configured stateful identity")
	}
}

func TestGuardProbeContainerWithSidecarReordered(t *testing.T) {
	pod := object{
		"metadata": object{},
		"spec": object{
			"containers": []any{
				object{"name": "app"},
				object{"name": "sidecar"},
			},
		},
		"status": object{
			"phase": "Running",
			"containerStatuses": []any{
				object{
					"name":  "sidecar",
					"ready": false,
					"state": object{"waiting": object{"reason": "PodInitializing"}},
				},
				object{
					"name":  "app",
					"ready": true,
					"state": object{"running": object{"startedAt": "2026-12-22T00:00:00Z"}},
				},
			},
		},
	}
	if !guardProbeRunning(pod) {
		t.Fatalf("expected guardProbeRunning to find primary container 'app' despite reordered sidecar")
	}
	status, state := guardProbeContainer(pod)
	if status["name"] != "app" || state["running"] == nil {
		t.Fatalf("unexpected guardProbeContainer result: status=%v state=%v", status, state)
	}
}

func TestPrimaryContainerStatusIDReordered(t *testing.T) {
	var pod transitionPod
	pod.Spec.Containers = []struct {
		Name               string
		RestartPolicy      *string
		RestartPolicyRules []json.RawMessage
	}{
		{Name: "app"},
		{Name: "sidecar"},
	}
	pod.Status.ContainerStatuses = []struct {
		Name         string
		ContainerID  string
		Ready        bool
		RestartCount *int
		LastState    map[string]json.RawMessage
		State        struct {
			Running, Waiting *json.RawMessage
			Terminated       *struct {
				ExitCode    *int
				Reason      string
				Signal      int
				ContainerID string
			}
		}
	}{
		{Name: "sidecar", ContainerID: "sidecar-id"},
		{Name: "app", ContainerID: "app-id"},
	}
	id, ok := primaryContainerStatusID(pod)
	if !ok || id != "app-id" {
		t.Fatalf("primaryContainerStatusID = (%q, %v), want (\"app-id\", true)", id, ok)
	}
}

func TestValidNoPVCImageUpdateSidecarDigestPinned(t *testing.T) {
	oldImg := "example.com/app@sha256:" + strings.Repeat("1", 64)
	newImg := "example.com/app@sha256:" + strings.Repeat("2", 64)
	newSidecar := "example.com/sidecar@sha256:" + strings.Repeat("3", 64)
	oldW := V1Alpha2Workload{PodTemplate: V1Alpha2PodTemplate{Spec: V1Alpha2PodSpec{Containers: sidecarContainers(oldImg)}}}
	nextPrimary := V1Alpha2Workload{PodTemplate: V1Alpha2PodTemplate{Spec: V1Alpha2PodSpec{Containers: sidecarContainers(newImg)}}}
	if !validNoPVCImageUpdate(oldW, nextPrimary) {
		t.Fatalf("expected primary @sha256 image upgrade with unchanged sidecar to be allowed")
	}
	nextSidecarPinned := V1Alpha2Workload{PodTemplate: V1Alpha2PodTemplate{Spec: V1Alpha2PodSpec{Containers: sidecarContainers(oldImg)}}}
	nextSidecarPinned.PodTemplate.Spec.Containers[1].Image = newSidecar
	if !validNoPVCImageUpdate(oldW, nextSidecarPinned) {
		t.Fatalf("expected @sha256 digest-pinned sidecar image upgrade on NoPVC cluster to be allowed")
	}
	nextSidecarMutable := V1Alpha2Workload{PodTemplate: V1Alpha2PodTemplate{Spec: V1Alpha2PodSpec{Containers: sidecarContainers(oldImg)}}}
	nextSidecarMutable.PodTemplate.Spec.Containers[1].Image = "example.com/sidecar:v2"
	if validNoPVCImageUpdate(oldW, nextSidecarMutable) {
		t.Fatalf("expected mutable tag sidecar image change on NoPVC cluster to be rejected")
	}
	nextSidecarZero := V1Alpha2Workload{PodTemplate: V1Alpha2PodTemplate{Spec: V1Alpha2PodSpec{Containers: sidecarContainers(oldImg)}}}
	nextSidecarZero.PodTemplate.Spec.Containers[1].Image = "example.com/sidecar@sha256:" + strings.Repeat("0", 64)
	if validNoPVCImageUpdate(oldW, nextSidecarZero) {
		t.Fatalf("expected all-zero digest sidecar image change on NoPVC cluster to be rejected")
	}
}
