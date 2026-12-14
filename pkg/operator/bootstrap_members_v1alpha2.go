package operator

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

const (
	V1Alpha2PrepareIdentityContainer    = "rhiza-prepare-identity"
	V1Alpha2AwaitBootstrapContainer     = "rhiza-await-bootstrap-plan"
	V1Alpha2BootstrapVolume             = "rhiza-data"
	V1Alpha2BootstrapDataDir            = "/var/lib/rhiza"
	V1Alpha2BootstrapIdentityPath       = "/var/lib/rhiza/identity.json"
	V1Alpha2ManagedRuntimeProfilePath   = "/etc/rhiza/managed/runtime.json"
	V1Alpha2ManagedRuntimeProfileKey    = "runtime.json"
	V1Alpha2ManagedRuntimeProfileVolume = "rhiza-runtime-profile"
	V1Alpha2GuardSQLSecretVolume        = "rhiza-sql-credential"
	V1Alpha2GuardSQLSecretPath          = "/etc/rhiza/sql-credential"
	V1Alpha2BootstrapHandoffPath        = "/var/lib/rhiza/bootstrap.json"
	V1Alpha2BootstrapHandoffLimit       = 1 << 20
	V1Alpha2ManagedHostServiceAccount   = "rhiza-managed-host"
	V1Alpha2ManagedDataSizeLimit        = "8Gi"
)

// V1Alpha2ManagedPodSecurity is the initial managed profile. Application
// images must support UID and GID 65532 and the shared data mount.
func V1Alpha2ManagedPodSecurity() map[string]any {
	return map[string]any{"runAsUser": 65532, "runAsGroup": 65532, "fsGroup": 65532, "runAsNonRoot": true, "seccompProfile": map[string]any{"type": "RuntimeDefault"}}
}

func V1Alpha2ManagedContainerSecurity() map[string]any {
	return map[string]any{"allowPrivilegeEscalation": false, "capabilities": map[string]any{"drop": []string{"ALL"}}, "readOnlyRootFilesystem": true}
}

func V1Alpha2ManagedResources(init bool) map[string]any {
	if init {
		return map[string]any{"requests": map[string]any{"cpu": "10m", "memory": "16Mi", "ephemeral-storage": "16Mi"}, "limits": map[string]any{"cpu": "100m", "memory": "64Mi", "ephemeral-storage": "64Mi"}}
	}
	return map[string]any{"requests": map[string]any{"cpu": "100m", "memory": "128Mi", "ephemeral-storage": "256Mi"}, "limits": map[string]any{"cpu": "1", "memory": "2Gi", "ephemeral-storage": V1Alpha2ManagedDataSizeLimit}}
}

func V1Alpha2ManagedTopology(crUID string) []any {
	return []any{map[string]any{"maxSkew": 1, "topologyKey": "kubernetes.io/hostname", "whenUnsatisfiable": "ScheduleAnyway", "labelSelector": map[string]any{"matchLabels": map[string]string{"rhiza.mrchypark.dev/cluster-uid": crUID}}}}
}

func V1Alpha2ManagedPodSpec(image, crUID string, containers []V1Alpha2Container, clusterName ...string) (map[string]any, error) {
	init, err := V1Alpha2BootstrapInitContainers(image, crUID, clusterName...)
	if err != nil {
		return nil, err
	}
	if len(containers) == 0 {
		return nil, fmt.Errorf("missing managed application container")
	}
	main := make([]map[string]any, 0, len(containers))
	for _, c := range containers {
		res := any(V1Alpha2ManagedResources(false))
		if len(bytes.TrimSpace(c.Resources)) > 0 {
			var parsed any
			if json.Unmarshal(c.Resources, &parsed) != nil {
				return nil, fmt.Errorf("invalid managed container resources")
			}
			res = parsed
		}
		mounts := []any{
			map[string]any{"name": V1Alpha2BootstrapVolume, "mountPath": V1Alpha2BootstrapDataDir},
			map[string]any{"name": "tmp", "mountPath": "/tmp"},
		}
		for _, m := range c.VolumeMounts {
			mountObj := map[string]any{"name": m.Name, "mountPath": m.MountPath}
			if m.SubPath != "" {
				mountObj["subPath"] = m.SubPath
			}
			if m.ReadOnly {
				mountObj["readOnly"] = true
			}
			if m.MountPropagation != "" {
				mountObj["mountPropagation"] = m.MountPropagation
			}
			mounts = append(mounts, mountObj)
		}
		entry := map[string]any{"name": c.Name, "image": c.Image, "resources": res, "securityContext": V1Alpha2ManagedContainerSecurity(), "volumeMounts": mounts}
		if len(c.Command) > 0 {
			entry["command"] = append([]string{}, c.Command...)
		}
		if len(c.Args) > 0 {
			entry["args"] = append([]string{}, c.Args...)
		}
		if len(c.Env) > 0 {
			entry["env"] = v1alpha2ContainerEnv(c.Env)
		}
		if len(c.Ports) > 0 {
			ports := make([]map[string]any, 0, len(c.Ports))
			for _, p := range c.Ports {
				proto := strings.ToUpper(p.Protocol)
				if proto == "" {
					proto = "TCP"
				}
				portObj := map[string]any{"containerPort": p.ContainerPort, "protocol": proto}
				if p.Name != "" {
					portObj["name"] = p.Name
				}
				ports = append(ports, portObj)
			}
			entry["ports"] = ports
		}
		main = append(main, entry)
	}
	topology := V1Alpha2ManagedTopology(crUID)
	return map[string]any{"securityContext": V1Alpha2ManagedPodSecurity(), "topologySpreadConstraints": topology, "terminationGracePeriodSeconds": int64(30), "initContainers": init, "containers": main, "volumes": []any{map[string]any{"name": V1Alpha2BootstrapVolume, "emptyDir": map[string]any{"sizeLimit": V1Alpha2ManagedDataSizeLimit}}, map[string]any{"name": "tmp", "emptyDir": map[string]any{"sizeLimit": "64Mi"}}}}, nil
}

func v1alpha2ContainerEnv(env []V1Alpha2EnvVar) []any {
	out := make([]any, 0, len(env))
	for _, e := range env {
		entry := map[string]any{"name": e.Name}
		if e.Value != nil {
			entry["value"] = *e.Value
		}
		if len(e.ValueFrom) > 0 {
			var parsed any
			if json.Unmarshal(e.ValueFrom, &parsed) == nil {
				entry["valueFrom"] = parsed
			}
		}
		out = append(out, entry)
	}
	return out
}

// ApplyV1Alpha2PodTemplate applies optional auxiliary volumes and pod-level
// scheduling/termination settings from podTemplate.spec onto a managed PodSpec.
func ApplyV1Alpha2PodTemplate(podSpec map[string]any, tpl V1Alpha2PodTemplate) error {
	if podSpec == nil {
		return fmt.Errorf("nil pod spec")
	}
	if len(tpl.Spec.Volumes) > 0 {
		vols, _ := podSpec["volumes"].([]any)
		for _, rawVol := range tpl.Spec.Volumes {
			var vol map[string]any
			if json.Unmarshal(rawVol, &vol) != nil {
				return fmt.Errorf("invalid pod volume")
			}
			vols = append(vols, vol)
		}
		podSpec["volumes"] = vols
	}
	if len(tpl.Spec.NodeSelector) > 0 {
		ns := make(map[string]string, len(tpl.Spec.NodeSelector))
		for k, v := range tpl.Spec.NodeSelector {
			ns[k] = v
		}
		podSpec["nodeSelector"] = ns
	}
	if len(tpl.Spec.Tolerations) > 0 {
		tols := make([]any, 0, len(tpl.Spec.Tolerations))
		for _, rawTol := range tpl.Spec.Tolerations {
			var tol map[string]any
			if json.Unmarshal(rawTol, &tol) != nil {
				return fmt.Errorf("invalid pod toleration")
			}
			tols = append(tols, tol)
		}
		podSpec["tolerations"] = tols
	}
	if len(bytes.TrimSpace(tpl.Spec.Affinity)) > 0 {
		var aff map[string]any
		if json.Unmarshal(tpl.Spec.Affinity, &aff) != nil {
			return fmt.Errorf("invalid pod affinity")
		}
		podSpec["affinity"] = aff
	}
	if tpl.Spec.PriorityClassName != "" {
		podSpec["priorityClassName"] = tpl.Spec.PriorityClassName
	}
	if tpl.Spec.TerminationGracePeriodSeconds != nil {
		podSpec["terminationGracePeriodSeconds"] = *tpl.Spec.TerminationGracePeriodSeconds
	} else if _, ok := podSpec["terminationGracePeriodSeconds"]; !ok {
		podSpec["terminationGracePeriodSeconds"] = int64(30)
	}
	return nil
}

// ApplyV1Alpha2PodTemplateMetadata merges user podTemplate.metadata labels and
// annotations onto a Pod template metadata map while preserving system labels
// and kubectl's restart marker. Removing that marker would trigger another rollout.
func ApplyV1Alpha2PodTemplateMetadata(meta map[string]any, tpl V1Alpha2PodTemplate) error {
	if meta == nil {
		return fmt.Errorf("nil pod template metadata")
	}
	mergedLabels := map[string]string{}
	switch existing := meta["labels"].(type) {
	case map[string]string:
		for k, v := range existing {
			if strings.HasPrefix(k, "rhiza.mrchypark.dev/") {
				mergedLabels[k] = v
			}
		}
	case map[string]any:
		for k, v := range existing {
			if strings.HasPrefix(k, "rhiza.mrchypark.dev/") {
				if s, ok := v.(string); ok {
					mergedLabels[k] = s
				}
			}
		}
	}
	if tpl.Metadata != nil {
		for k, v := range tpl.Metadata.Labels {
			if strings.HasPrefix(k, "rhiza.mrchypark.dev/") {
				return fmt.Errorf("reserved pod label key %q", k)
			}
			mergedLabels[k] = v
		}
	}
	meta["labels"] = mergedLabels
	ann := map[string]string{}
	switch existing := meta["annotations"].(type) {
	case map[string]string:
		if value, ok := existing[kubectlRestartedAtAnnotation]; ok {
			ann[kubectlRestartedAtAnnotation] = value
		}
	case map[string]any:
		if value, ok := existing[kubectlRestartedAtAnnotation].(string); ok {
			ann[kubectlRestartedAtAnnotation] = value
		}
	}
	if tpl.Metadata != nil {
		for k, v := range tpl.Metadata.Annotations {
			if strings.HasPrefix(k, "rhiza.mrchypark.dev/") {
				return fmt.Errorf("reserved pod annotation key %q", k)
			}
			if _, preserved := ann[k]; !preserved {
				ann[k] = v
			}
		}
	}
	if len(ann) > 0 {
		meta["annotations"] = ann
	} else {
		delete(meta, "annotations")
	}
	return nil
}

// V1Alpha2ManagedSQLPodSpec is the first managed reference profile, not an
// arbitrary image adapter. A missing reference-host executable fails closed.
func V1Alpha2ManagedSQLPodSpec(ref V1Alpha2ClusterRef, profile V1Alpha2RuntimeProfile, containers []V1Alpha2Container, profileKeys ...string) (map[string]any, error) {
	key := V1Alpha2ManagedRuntimeProfileKey
	if len(profileKeys) > 1 {
		return nil, fmt.Errorf("multiple runtime profile Secret keys")
	}
	if len(profileKeys) == 1 {
		key = profileKeys[0]
	}
	if !validRuntimeProfileKey(key) {
		return nil, fmt.Errorf("invalid runtime profile Secret key")
	}
	if len(containers) != 1 || !validV1Alpha2ProfileSecretName(profile.ProfileSecretName) {
		return nil, fmt.Errorf("managed SQL requires one container and a valid profile Secret name")
	}
	if !profile.EmbeddedRuntime && (len(containers[0].Command) > 0 || len(containers[0].Args) > 0 || len(containers[0].Env) > 0) {
		return nil, fmt.Errorf("reference host does not support application command, args, or environment")
	}
	pod, err := V1Alpha2ManagedPodSpec(profile.InitImage, ref.UID, containers, ref.Name)
	if err != nil {
		return nil, err
	}
	init := pod["initContainers"].([]map[string]any)
	pod["serviceAccountName"] = V1Alpha2ManagedHostServiceAccount
	pod["automountServiceAccountToken"] = true
	c := containers[0]
	httpPort := int32(8080)
	for _, p := range c.Ports {
		if p.Name == "http" || p.Name == "" {
			httpPort = p.ContainerPort
		}
		if p.Name == "peer-quic" && profile.PeerPort > 0 && int(p.ContainerPort) != profile.PeerPort {
			return nil, fmt.Errorf("container peer-quic port %d differs from runtime profile peerPort %d", p.ContainerPort, profile.PeerPort)
		}
	}
	if profile.PeerPort > 0 && int(httpPort) == profile.PeerPort {
		return nil, fmt.Errorf("container http port %d conflicts with runtime profile peerPort %d", httpPort, profile.PeerPort)
	}
	main := pod["containers"].([]map[string]any)[0]
	if profile.EmbeddedRuntime {
		// True embedding: keep the application image, command, args and probe.
		// The app opens the managed runtime in-process via pkg/managedruntime.
		if c.ReadinessProbe == nil || c.ReadinessProbe.HTTPGet == nil {
			return nil, fmt.Errorf("embedded runtime requires an application HTTP readiness probe")
		}
		main["readinessProbe"] = c.ReadinessProbe
		injected := append([]any{}, init[0]["env"].([]any)...)
		injected = append(injected, map[string]any{"name": "RHIZA_CLUSTER_UID", "value": ref.UID})
		main["env"] = append(injected, v1alpha2ContainerEnv(c.Env)...)
	} else {
		main["command"] = []string{"/usr/local/bin/rhiza-ha-init"}
		main["args"] = []string{"serve-managed-sql", "--runtime-profile", V1Alpha2ManagedRuntimeProfilePath, "--identity-file", V1Alpha2BootstrapIdentityPath, "--handoff-file", V1Alpha2BootstrapHandoffPath, "--listen", fmt.Sprintf("0.0.0.0:%d", httpPort)}
		probeCmd := []string{"/usr/local/bin/rhiza-ha-init", "check-ready", "--runtime-profile", V1Alpha2ManagedRuntimeProfilePath}
		if httpPort != 8080 {
			probeCmd = append(probeCmd, "--listen", fmt.Sprintf("http://127.0.0.1:%d/readyz", httpPort))
		}
		probe := map[string]any{"exec": map[string]any{"command": probeCmd}, "periodSeconds": 5, "timeoutSeconds": 2, "successThreshold": 1, "failureThreshold": 3}
		if p := c.ReadinessProbe; p != nil {
			if p.InitialDelaySeconds != nil {
				probe["initialDelaySeconds"] = *p.InitialDelaySeconds
			}
			if p.PeriodSeconds != nil {
				probe["periodSeconds"] = *p.PeriodSeconds
			}
			if p.TimeoutSeconds != nil {
				probe["timeoutSeconds"] = *p.TimeoutSeconds
			}
			if p.SuccessThreshold != nil {
				probe["successThreshold"] = *p.SuccessThreshold
			}
			if p.FailureThreshold != nil {
				probe["failureThreshold"] = *p.FailureThreshold
			}
		}
		main["readinessProbe"] = probe
		main["env"] = append(append([]any{}, init[0]["env"].([]any)...), map[string]any{"name": "RHIZA_CLUSTER_UID", "value": ref.UID})
	}
	main["securityContext"] = V1Alpha2ManagedContainerSecurity()
	if profile.GuardOnly != nil {
		if err := validateGuardProfile(profile); err != nil {
			return nil, err
		}
		if c.Image != profile.GuardOnly.WriterImage {
			return nil, fmt.Errorf("guard-only writer image mismatch")
		}
		main["env"] = append(main["env"].([]any), map[string]any{"name": GenerationGuardEnv, "value": profile.GuardOnly.Version})
		if profile.GuardOnly.Version == GuardOnlyVersion {
			secret := profile.GuardOnly.SQLSecret
			main["volumeMounts"] = append(main["volumeMounts"].([]any), map[string]any{"name": V1Alpha2GuardSQLSecretVolume, "mountPath": V1Alpha2GuardSQLSecretPath, "readOnly": true})
			pod["volumes"] = append(pod["volumes"].([]any), map[string]any{"name": V1Alpha2GuardSQLSecretVolume, "secret": map[string]any{"secretName": secret.Name, "defaultMode": 0440, "items": []any{map[string]any{"key": secret.Key, "path": "token"}}}})
		}
		if strings.HasPrefix(ref.Name, guardTargetPrefix) {
			init[0]["args"] = append(init[0]["args"].([]string), "--verify-guard-pin-access")
			if profile.GuardOnly.Version == GuardOnlyVersion {
				init[0]["args"] = append(init[0]["args"].([]string), "--guard-sql-secret", profile.GuardOnly.SQLSecret.Name)
			}
		}
	}
	main["volumeMounts"] = append(main["volumeMounts"].([]any), map[string]any{"name": V1Alpha2ManagedRuntimeProfileVolume, "mountPath": "/etc/rhiza/managed", "readOnly": true})
	pod["volumes"] = append(pod["volumes"].([]any), map[string]any{"name": V1Alpha2ManagedRuntimeProfileVolume, "secret": map[string]any{"secretName": profile.ProfileSecretName, "defaultMode": 0440, "items": []any{map[string]any{"key": key, "path": V1Alpha2ManagedRuntimeProfileKey}}}})
	return pod, nil
}

// V1Alpha2BootstrapInitContainers is the fixed operator-owned init contract.
func V1Alpha2BootstrapInitContainers(image, crUID string, clusterName ...string) ([]map[string]any, error) {
	if !validInitString(image) || !validInitString(crUID) {
		return nil, fmt.Errorf("missing bootstrap image or cluster UID")
	}
	env := []any{map[string]any{"name": "POD_UID", "valueFrom": map[string]any{"fieldRef": map[string]any{"apiVersion": "v1", "fieldPath": "metadata.uid"}}}, map[string]any{"name": "POD_NAME", "valueFrom": map[string]any{"fieldRef": map[string]any{"apiVersion": "v1", "fieldPath": "metadata.name"}}}, map[string]any{"name": "POD_NAMESPACE", "valueFrom": map[string]any{"fieldRef": map[string]any{"apiVersion": "v1", "fieldPath": "metadata.namespace"}}}}
	if len(clusterName) == 1 && clusterName[0] != "" {
		env = append(env, map[string]any{"name": "RHIZA_CLUSTER_NAME", "value": clusterName[0]})
	}
	mount := []any{map[string]any{"name": V1Alpha2BootstrapVolume, "mountPath": V1Alpha2BootstrapDataDir}}
	init := func(name string, args []string) map[string]any {
		return map[string]any{"name": name, "image": image, "command": []string{"/usr/local/bin/rhiza-ha-init"}, "args": args, "env": env, "resources": V1Alpha2ManagedResources(true), "volumeMounts": mount, "terminationMessagePath": "/dev/termination-log", "terminationMessagePolicy": "File", "securityContext": V1Alpha2ManagedContainerSecurity()}
	}
	return []map[string]any{
		init(V1Alpha2PrepareIdentityContainer, []string{"prepare-identity", "--cr-uid", crUID, "--generation", "0", "--pod-uid", "$(POD_UID)", "--identity-file", V1Alpha2BootstrapIdentityPath, "--termination-message", "/dev/termination-log"}),
		init(V1Alpha2AwaitBootstrapContainer, []string{"await-bootstrap-plan", "--cr-uid", crUID, "--generation", "0", "--pod-uid", "$(POD_UID)", "--identity-file", V1Alpha2BootstrapIdentityPath}),
	}, nil
}

type v1alpha2BootstrapOwner struct {
	APIVersion, Kind, Name, UID string
	Controller                  *bool
}
type v1alpha2BootstrapMetadata struct {
	Name, Namespace, UID, ResourceVersion string
	Generation                            int64
	DeletionTimestamp                     *string
	OwnerReferences                       []v1alpha2BootstrapOwner
}

func bootstrapOwner(meta v1alpha2BootstrapMetadata, api, kind, name, uid string) bool {
	count := 0
	for _, owner := range meta.OwnerReferences {
		if owner.Controller != nil && *owner.Controller {
			count++
			if owner.APIVersion != api || owner.Kind != kind || owner.Name != name || owner.UID != uid {
				return false
			}
		}
	}
	return count == 1
}

func bootstrapInitMatches(raw, expected json.RawMessage) bool {
	var actual []map[string]json.RawMessage
	if json.Unmarshal(raw, &actual) != nil || len(actual) != 2 {
		return false
	}
	var want []map[string]json.RawMessage
	if json.Unmarshal(expected, &want) != nil || !normalizeManagedResourceContainers(actual, want) {
		return false
	}
	for _, c := range actual {
		if raw, ok := c["imagePullPolicy"]; ok {
			var policy, image string
			if json.Unmarshal(raw, &policy) != nil || json.Unmarshal(c["image"], &image) != nil || policy != defaultImagePullPolicy(image) {
				return false
			}
			delete(c, "imagePullPolicy")
		}
		var mounts []map[string]json.RawMessage
		if json.Unmarshal(c["volumeMounts"], &mounts) != nil {
			return false
		}
		filtered := mounts[:0]
		for _, m := range mounts {
			var name, path string
			_ = json.Unmarshal(m["name"], &name)
			_ = json.Unmarshal(m["mountPath"], &path)
			if strings.HasPrefix(name, "kube-api-access-") && path == "/var/run/secrets/kubernetes.io/serviceaccount" && sameJSON(m["readOnly"], json.RawMessage("true")) {
				continue
			}
			filtered = append(filtered, m)
		}
		c["volumeMounts"], _ = json.Marshal(filtered)
	}
	canonical, _ := json.Marshal(actual)
	return sameJSON(canonical, expected)
}

func bootstrapServiceAccountProjection(raw json.RawMessage) bool {
	var p struct {
		DefaultMode *int                         `json:"defaultMode"`
		Sources     []map[string]json.RawMessage `json:"sources"`
	}
	if decodeV1Alpha2(raw, &p) != nil || p.DefaultMode != nil && *p.DefaultMode != 420 || len(p.Sources) != 3 {
		return false
	}
	var token struct {
		ExpirationSeconds int64  `json:"expirationSeconds"`
		Path              string `json:"path"`
	}
	var config struct {
		Name  string                       `json:"name"`
		Items []struct{ Key, Path string } `json:"items"`
	}
	var downward struct {
		Items []struct {
			Path     string                                 `json:"path"`
			FieldRef struct{ APIVersion, FieldPath string } `json:"fieldRef"`
		} `json:"items"`
	}
	if len(p.Sources[0]) != 1 || decodeV1Alpha2(p.Sources[0]["serviceAccountToken"], &token) != nil || token.Path != "token" || token.ExpirationSeconds <= 0 {
		return false
	}
	if len(p.Sources[1]) != 1 || decodeV1Alpha2(p.Sources[1]["configMap"], &config) != nil || config.Name != "kube-root-ca.crt" || len(config.Items) != 1 || config.Items[0].Key != "ca.crt" || config.Items[0].Path != "ca.crt" {
		return false
	}
	if len(p.Sources[2]) != 1 || decodeV1Alpha2(p.Sources[2]["downwardAPI"], &downward) != nil || len(downward.Items) != 1 || downward.Items[0].Path != "namespace" || downward.Items[0].FieldRef.FieldPath != "metadata.namespace" || downward.Items[0].FieldRef.APIVersion != "v1" {
		return false
	}
	return true
}

// CollectV1Alpha2BootstrapMembers reads a complete live Pod list and verifies
// each selected Pod's controller chain; it does not authorize application I/O.
func CollectV1Alpha2BootstrapMembers(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, deploymentName, deploymentUID, image string, count, peerPort int, profiles ...V1Alpha2RuntimeProfile) ([]V1Alpha2BootstrapMember, error) {
	if len(profiles) > 1 {
		return nil, fmt.Errorf("multiple managed profiles")
	}
	if kube == nil || count < 3 || count > 64 || peerPort < 1 || peerPort > 65535 || !validInitString(deploymentUID) {
		return nil, fmt.Errorf("invalid bootstrap collection configuration")
	}
	clusterPath, err := (&V1Alpha2StatusStore{Kube: kube}).path(ref)
	if err != nil {
		return nil, err
	}
	var liveCluster json.RawMessage
	if err := kube.Get(ctx, clusterPath, &liveCluster); err != nil {
		return nil, err
	}
	cluster, err := DecodeV1Alpha2Cluster(liveCluster)
	if err != nil {
		return nil, err
	}
	var crMeta v1alpha2BootstrapMetadata
	metaBytes, _ := json.Marshal(cluster.Metadata)
	if json.Unmarshal(metaBytes, &crMeta) != nil || crMeta.Name != ref.Name || crMeta.Namespace != ref.Namespace || crMeta.UID != ref.UID || crMeta.ResourceVersion == "" || crMeta.DeletionTimestamp != nil || cluster.Spec.GenesisIntent == nil || *cluster.Spec.GenesisIntent != "Create" || int(*cluster.Spec.Replicas) != count {
		return nil, fmt.Errorf("invalid bootstrap cluster")
	}
	init, err := V1Alpha2BootstrapInitContainers(image, ref.UID, ref.Name)
	if err != nil {
		return nil, err
	}
	podSecurity := V1Alpha2ManagedPodSecurity()
	if cluster.Spec.ManagedPVC() {
		podSecurity = managedStatefulPodSecurity()
		configureStatefulIdentity(init)
	}
	security, _ := json.Marshal(podSecurity)
	expected, _ := json.Marshal(init)
	var expectedMain map[string]any
	var expectedProfileVolume json.RawMessage
	var expectedSQLSecretVolume json.RawMessage
	if len(profiles) == 1 {
		pod, err := V1Alpha2ManagedSQLPodSpec(ref, profiles[0], cluster.Spec.Workload.PodTemplate.Spec.Containers, runtimeProfileKey(cluster.Spec.RuntimeProfileRef))
		if err != nil {
			return nil, err
		}
		expectedMain = pod["containers"].([]map[string]any)[0]
		if profiles[0].GuardOnly != nil {
			expected, _ = json.Marshal(pod["initContainers"])
		}
		vols := pod["volumes"].([]any)
		expectedProfileVolume, _ = json.Marshal(vols[len(vols)-1])
		if profiles[0].GuardOnly != nil && profiles[0].GuardOnly.Version == GuardOnlyVersion {
			for _, raw := range vols {
				if asObject(raw)["name"] == V1Alpha2GuardSQLSecretVolume {
					expectedSQLSecretVolume, _ = json.Marshal(raw)
				}
			}
			if len(expectedSQLSecretVolume) == 0 {
				return nil, fmt.Errorf("missing SQL Secret projection")
			}
		}
	}
	base := "/apis/apps/v1/namespaces/" + ref.Namespace
	var dep struct {
		APIVersion, Kind string
		Metadata         v1alpha2BootstrapMetadata
	}
	kind, resource := cluster.Spec.managedWorkload()
	if err := kube.Get(ctx, base+"/"+resource+"/"+deploymentName, &dep); err != nil {
		return nil, err
	}
	if dep.APIVersion != "apps/v1" || dep.Kind != kind || dep.Metadata.Name != deploymentName || dep.Metadata.Namespace != ref.Namespace || dep.Metadata.UID != deploymentUID || dep.Metadata.ResourceVersion == "" || dep.Metadata.DeletionTimestamp != nil || !bootstrapOwner(dep.Metadata, V1Alpha2APIVersion, "RhizaCluster", ref.Name, ref.UID) {
		return nil, fmt.Errorf("invalid bootstrap deployment")
	}
	type pod struct {
		APIVersion, Kind string
		Metadata         v1alpha2BootstrapMetadata
		Spec             struct {
			ServiceAccountName            string
			ServiceAccount                string
			AutomountServiceAccountToken  *bool
			HostNetwork, HostPID, HostIPC bool
			TopologySpreadConstraints     json.RawMessage
			InitContainers                json.RawMessage
			SecurityContext               json.RawMessage
			Containers                    []struct {
				Name, Image        string
				Command, Args, Env json.RawMessage
				ReadinessProbe     json.RawMessage
				LivenessProbe      json.RawMessage
				VolumeMounts       []struct {
					Name, MountPath string
					ReadOnly        bool
				}
				SecurityContext json.RawMessage
			}
			Volumes []json.RawMessage
		}
		Status struct {
			PodIP                 string
			InitContainerStatuses []struct {
				Name  string
				State struct {
					Terminated *struct {
						ExitCode int
						Message  string
					}
					Waiting *json.RawMessage
					Running *json.RawMessage
				}
				LastState json.RawMessage
			}
			ContainerStatuses []struct {
				State struct {
					Waiting    json.RawMessage
					Running    json.RawMessage
					Terminated json.RawMessage
				}
				LastState    json.RawMessage
				RestartCount int
				Started      *bool
			}
		}
	}
	var pods []pod
	version, token := "", ""
	seenTokens := map[string]bool{}
	for {
		path := "/api/v1/namespaces/" + ref.Namespace + "/pods?labelSelector=" + url.QueryEscape("rhiza.mrchypark.dev/cluster-uid="+ref.UID)
		if token != "" {
			path += "&continue=" + url.QueryEscape(token)
		}
		var page struct {
			APIVersion, Kind string
			Metadata         struct{ ResourceVersion, Continue string }
			Items            []pod
		}
		if err := kube.Get(ctx, path, &page); err != nil {
			return nil, err
		}
		if page.APIVersion != "v1" || page.Kind != "PodList" || page.Metadata.ResourceVersion == "" || version != "" && page.Metadata.ResourceVersion != version || page.Items == nil {
			return nil, fmt.Errorf("invalid bootstrap pod list")
		}
		version = page.Metadata.ResourceVersion
		pods = append(pods, page.Items...)
		token = page.Metadata.Continue
		if token == "" {
			break
		}
		if seenTokens[token] {
			return nil, fmt.Errorf("repeated bootstrap continuation")
		}
		seenTokens[token] = true
	}
	if len(pods) != count {
		return nil, fmt.Errorf("bootstrap identities not ready")
	}
	allowedAuxVolumes := make(map[string]bool, len(cluster.Spec.Workload.PodTemplate.Spec.Volumes))
	for _, rawVol := range cluster.Spec.Workload.PodTemplate.Spec.Volumes {
		var vol struct {
			Name string `json:"name"`
		}
		if json.Unmarshal(rawVol, &vol) == nil && vol.Name != "" {
			allowedAuxVolumes[vol.Name] = true
		}
	}
	seenUID, seenKey, seenEndpoint := map[string]bool{}, map[quepaxa.PublicKey]bool{}, map[string]bool{}
	members := make([]V1Alpha2BootstrapMember, 0, count)
	for _, p := range pods {
		if p.Metadata.Namespace != ref.Namespace || p.Metadata.UID == "" || p.Metadata.Name == "" || p.Metadata.ResourceVersion == "" || p.Metadata.DeletionTimestamp != nil || seenUID[p.Metadata.UID] {
			return nil, fmt.Errorf("invalid bootstrap pod")
		}
		// Native PodList items may omit TypeMeta (unlike kubectl's enriched
		// output). Verify an exact live Pod instead of weakening type checks.
		if p.APIVersion == "" && p.Kind == "" {
			var live pod
			if err := kube.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/pods/"+url.PathEscape(p.Metadata.Name), &live); err != nil {
				return nil, err
			}
			if live.Metadata.UID != p.Metadata.UID || live.Metadata.ResourceVersion != p.Metadata.ResourceVersion || live.Metadata.Name != p.Metadata.Name || live.Metadata.Namespace != ref.Namespace || live.Metadata.DeletionTimestamp != nil {
				return nil, fmt.Errorf("bootstrap pod changed after list")
			}
			p = live
		}
		if p.APIVersion != "v1" || p.Kind != "Pod" {
			return nil, fmt.Errorf("invalid bootstrap pod type")
		}
		var binding ManagedStatefulPodBinding
		if cluster.Spec.ManagedPVC() {
			if !statefulOrdinal(deploymentName, p.Metadata.Name, int32(count)) || !bootstrapOwner(p.Metadata, "apps/v1", "StatefulSet", deploymentName, deploymentUID) {
				return nil, fmt.Errorf("invalid StatefulSet voter owner")
			}
			binding, err = ManagedStatefulPod(ctx, kube, ref, deploymentUID, p.Metadata.Name, p.Metadata.UID)
			if err != nil {
				return nil, err
			}
		} else {
			var rsOwner *v1alpha2BootstrapOwner
			for i := range p.Metadata.OwnerReferences {
				o := &p.Metadata.OwnerReferences[i]
				if o.Controller != nil && *o.Controller {
					if rsOwner != nil {
						return nil, fmt.Errorf("ambiguous pod owner")
					}
					rsOwner = o
				}
			}
			if rsOwner == nil || rsOwner.Kind != "ReplicaSet" || rsOwner.APIVersion != "apps/v1" || rsOwner.Name == "" || rsOwner.UID == "" {
				return nil, fmt.Errorf("invalid pod owner")
			}
			var rs struct {
				APIVersion, Kind string
				Metadata         v1alpha2BootstrapMetadata
			}
			if err := kube.Get(ctx, base+"/replicasets/"+rsOwner.Name, &rs); err != nil {
				return nil, err
			}
			if rs.APIVersion != "apps/v1" || rs.Kind != "ReplicaSet" || rs.Metadata.Name != rsOwner.Name || rs.Metadata.Namespace != ref.Namespace || rs.Metadata.UID != rsOwner.UID || rs.Metadata.ResourceVersion == "" || rs.Metadata.DeletionTimestamp != nil || !bootstrapOwner(rs.Metadata, "apps/v1", "Deployment", deploymentName, deploymentUID) {
				return nil, fmt.Errorf("invalid replica set owner")
			}
		}
		if !bootstrapInitMatches(p.Spec.InitContainers, expected) {
			return nil, fmt.Errorf("unexpected bootstrap init template")
		}
		topology, _ := json.Marshal(V1Alpha2ManagedTopology(ref.UID))
		if p.Spec.HostNetwork || p.Spec.HostPID || p.Spec.HostIPC || !sameJSON(p.Spec.SecurityContext, security) || !sameJSON(p.Spec.TopologySpreadConstraints, topology) || len(p.Spec.Containers) != len(cluster.Spec.Workload.PodTemplate.Spec.Containers) {
			return nil, fmt.Errorf("invalid managed pod security")
		}
		if expectedMain != nil && (p.Spec.ServiceAccountName != V1Alpha2ManagedHostServiceAccount || p.Spec.ServiceAccount != "" && p.Spec.ServiceAccount != V1Alpha2ManagedHostServiceAccount || p.Spec.AutomountServiceAccountToken == nil || !*p.Spec.AutomountServiceAccountToken) {
			return nil, fmt.Errorf("invalid managed host service account")
		}
		dataVolumes, tmpVolumes, profileVolumes, sqlSecretVolumes := 0, 0, 0, 0
		projectionName := ""
		seenAuxVolumes := map[string]bool{}
		for _, raw := range p.Spec.Volumes {
			if cluster.Spec.ManagedPVC() && managedClaimVolume(raw, p.Metadata.Name) {
				dataVolumes++
				continue
			}
			if expectedMain != nil && sameJSON(raw, expectedProfileVolume) {
				profileVolumes++
				continue
			}
			if len(expectedSQLSecretVolume) != 0 && sameJSON(raw, expectedSQLSecretVolume) {
				sqlSecretVolumes++
				continue
			}
			var aux struct {
				Name string `json:"name"`
			}
			if json.Unmarshal(raw, &aux) == nil && allowedAuxVolumes[aux.Name] {
				if seenAuxVolumes[aux.Name] {
					return nil, fmt.Errorf("duplicate bootstrap auxiliary volume")
				}
				seenAuxVolumes[aux.Name] = true
				continue
			}
			var v struct {
				Name      string          `json:"name"`
				EmptyDir  json.RawMessage `json:"emptyDir"`
				Projected json.RawMessage `json:"projected"`
			}
			if decodeV1Alpha2(raw, &v) != nil {
				return nil, fmt.Errorf("invalid bootstrap volume")
			}
			if !cluster.Spec.ManagedPVC() && v.Name == V1Alpha2BootstrapVolume && sameJSON(v.EmptyDir, json.RawMessage(`{"sizeLimit":"`+V1Alpha2ManagedDataSizeLimit+`"}`)) && len(v.Projected) == 0 {
				dataVolumes++
				continue
			}
			if v.Name == "tmp" && sameJSON(v.EmptyDir, json.RawMessage(`{"sizeLimit":"64Mi"}`)) && len(v.Projected) == 0 {
				tmpVolumes++
				continue
			}
			if !strings.HasPrefix(v.Name, "kube-api-access-") || !bootstrapServiceAccountProjection(v.Projected) || len(v.EmptyDir) != 0 {
				return nil, fmt.Errorf("invalid bootstrap volume")
			}
			if projectionName != "" {
				return nil, fmt.Errorf("duplicate service account volume")
			}
			projectionName = v.Name
		}
		if dataVolumes != 1 || tmpVolumes > 1 || expectedMain != nil && profileVolumes != 1 || len(expectedSQLSecretVolume) != 0 && sqlSecretVolumes != 1 || len(seenAuxVolumes) != len(allowedAuxVolumes) {
			return nil, fmt.Errorf("invalid bootstrap volume")
		}
		if expectedMain != nil {
			if projectionName == "" {
				return nil, fmt.Errorf("missing managed host token projection")
			}
			var inits []struct {
				VolumeMounts []struct {
					Name, MountPath string
					ReadOnly        bool
				}
			}
			if json.Unmarshal(p.Spec.InitContainers, &inits) != nil {
				return nil, fmt.Errorf("invalid managed init mounts")
			}
			for _, init := range inits {
				tokens := 0
				for _, m := range init.VolumeMounts {
					if m.Name == projectionName && m.MountPath == "/var/run/secrets/kubernetes.io/serviceaccount" && m.ReadOnly {
						tokens++
					}
				}
				if tokens != 1 {
					return nil, fmt.Errorf("missing managed init token mount")
				}
			}
		}
		for i, c := range p.Spec.Containers {
			want := cluster.Spec.Workload.PodTemplate.Spec.Containers[i]
			if c.Name != want.Name || c.Image != want.Image || expectedMain == nil && len(c.SecurityContext) > 0 && !sameJSON(c.SecurityContext, json.RawMessage(`{}`)) {
				return nil, fmt.Errorf("invalid managed main container")
			}
			if expectedMain != nil {
				if len(c.LivenessProbe) > 0 && !sameJSON(c.LivenessProbe, json.RawMessage(`null`)) {
					return nil, fmt.Errorf("managed bootstrap must not have a liveness probe")
				}
				for key, raw := range map[string]json.RawMessage{"command": c.Command, "args": c.Args, "env": c.Env, "securityContext": c.SecurityContext, "readinessProbe": c.ReadinessProbe} {
					if len(raw) == 0 && expectedMain[key] == nil {
						continue
					}
					want, _ := json.Marshal(expectedMain[key])
					if key == "env" && len(profiles) > 0 && profiles[0].EmbeddedRuntime {
						if !embeddedEnvironmentJSONEqual(raw, want) {
							return nil, fmt.Errorf("invalid managed main contract")
						}
						continue
					}
					if key == "readinessProbe" && len(profiles) > 0 && profiles[0].EmbeddedRuntime {
						if !embeddedReadinessJSONEqual(raw, want) {
							return nil, fmt.Errorf("invalid managed main contract")
						}
						continue
					}
					if !sameJSON(raw, want) {
						return nil, fmt.Errorf("invalid managed main contract")
					}
				}
			}
			data, tmpMounts, projected, profileMounts, sqlMounts := 0, 0, 0, 0, 0
			matchedAux := make([]bool, len(want.VolumeMounts))
			auxCount := 0
			for _, m := range c.VolumeMounts {
				if len(expectedSQLSecretVolume) != 0 && m.Name == V1Alpha2GuardSQLSecretVolume && m.MountPath == V1Alpha2GuardSQLSecretPath && m.ReadOnly {
					sqlMounts++
					continue
				}
				if expectedMain != nil && m.Name == V1Alpha2ManagedRuntimeProfileVolume && m.MountPath == "/etc/rhiza/managed" && m.ReadOnly {
					profileMounts++
					continue
				}
				if m.Name == V1Alpha2BootstrapVolume && m.MountPath == V1Alpha2BootstrapDataDir && !m.ReadOnly {
					data++
					continue
				}
				if m.Name == "tmp" && m.MountPath == "/tmp" && !m.ReadOnly {
					tmpMounts++
					continue
				}
				if projectionName != "" && m.Name == projectionName && m.MountPath == "/var/run/secrets/kubernetes.io/serviceaccount" && m.ReadOnly {
					projected++
					continue
				}
				matched := false
				for idx, wm := range want.VolumeMounts {
					if !matchedAux[idx] && m.Name == wm.Name && m.MountPath == wm.MountPath && m.ReadOnly == wm.ReadOnly {
						matchedAux[idx] = true
						matched = true
						auxCount++
						break
					}
				}
				if matched {
					continue
				}
				return nil, fmt.Errorf("invalid managed main mount")
			}
			if data != 1 || tmpMounts > 1 || projected > 1 || len(expectedSQLSecretVolume) != 0 && sqlMounts != 1 || auxCount != len(want.VolumeMounts) || expectedMain != nil && (profileMounts != 1 || projected != 1) {
				return nil, fmt.Errorf("invalid managed main mounts")
			}
		}
		if len(p.Status.InitContainerStatuses) != 2 || p.Status.InitContainerStatuses[0].Name != V1Alpha2PrepareIdentityContainer || p.Status.InitContainerStatuses[0].State.Terminated == nil || p.Status.InitContainerStatuses[0].State.Terminated.ExitCode != 0 || p.Status.InitContainerStatuses[1].Name != V1Alpha2AwaitBootstrapContainer || p.Status.InitContainerStatuses[1].State.Terminated != nil || (p.Status.InitContainerStatuses[1].State.Waiting == nil) == (p.Status.InitContainerStatuses[1].State.Running == nil) {
			return nil, fmt.Errorf("bootstrap init not gated")
		}
		for _, s := range p.Status.ContainerStatuses {
			if len(s.State.Running) > 0 || len(s.State.Terminated) > 0 || s.RestartCount != 0 || s.Started != nil && *s.Started || len(s.LastState) > 0 && !sameJSON(s.LastState, json.RawMessage(`{}`)) {
				return nil, fmt.Errorf("bootstrap main already started")
			}
		}
		report, err := DecodeV1Alpha2BootstrapIdentity(p.Status.InitContainerStatuses[0].State.Terminated.Message)
		if err != nil {
			return nil, err
		}
		key := report.PublicKey
		ip := net.ParseIP(p.Status.PodIP)
		if ip == nil || ip.IsUnspecified() {
			return nil, fmt.Errorf("invalid bootstrap pod IP")
		}
		registrationUID := p.Metadata.UID
		if cluster.Spec.ManagedPVC() {
			if report.RegistrationUID == "" || report.ClaimUID != binding.ClaimUID || peerPort != binding.PeerPort {
				return nil, fmt.Errorf("invalid managed bootstrap claim or endpoint")
			}
			ip = net.ParseIP(binding.PeerIP)
			registrationUID = report.RegistrationUID
		} else if report.RegistrationUID != "" || report.ClaimUID != "" {
			return nil, fmt.Errorf("unexpected persistent identity report")
		}
		endpoint := "quic://" + net.JoinHostPort(ip.String(), strconv.Itoa(peerPort))
		if seenKey[key] || seenEndpoint[endpoint] {
			return nil, fmt.Errorf("duplicate bootstrap identity")
		}
		id, err := types.ManagedNodeID(registrationUID)
		if err != nil {
			return nil, err
		}
		seenUID[p.Metadata.UID], seenKey[key], seenEndpoint[endpoint] = true, true, true
		members = append(members, V1Alpha2BootstrapMember{PodUID: registrationUID, Member: quepaxa.Member{ID: id, PeerURL: endpoint, PublicKey: key}})
	}
	sort.Slice(members, func(i, j int) bool {
		return strings.Compare(string(members[i].Member.ID), string(members[j].Member.ID)) < 0
	})
	return members, nil
}

// Kubernetes defaults fieldRef.apiVersion to v1 when it is omitted.
func normalizeEmbeddedEnvValueFrom(value any) {
	source, ok := value.(map[string]any)
	if !ok {
		return
	}
	field, ok := source["fieldRef"].(map[string]any)
	if !ok {
		return
	}
	if _, ok := field["apiVersion"]; !ok || field["apiVersion"] == "" {
		field["apiVersion"] = "v1"
	}
}

func embeddedEnvironmentJSONEqual(actual, expected json.RawMessage) bool {
	normalize := func(raw json.RawMessage) ([]byte, error) {
		var env []map[string]any
		if err := json.Unmarshal(raw, &env); err != nil {
			return nil, err
		}
		for _, entry := range env {
			if _, hasSource := entry["valueFrom"]; !hasSource {
				if _, hasValue := entry["value"]; !hasValue {
					entry["value"] = ""
				}
			}
			normalizeEmbeddedEnvValueFrom(entry["valueFrom"])
		}
		return json.Marshal(env)
	}
	a, errA := normalize(actual)
	b, errB := normalize(expected)
	return errA == nil && errB == nil && sameJSON(a, b)
}

func embeddedReadinessJSONEqual(actual, expected json.RawMessage) bool {
	normalize := func(raw json.RawMessage) ([]byte, error) {
		var probe map[string]any
		if err := json.Unmarshal(raw, &probe); err != nil || probe == nil {
			return nil, fmt.Errorf("invalid probe")
		}
		for key, value := range map[string]any{"initialDelaySeconds": float64(0), "periodSeconds": float64(10), "timeoutSeconds": float64(1), "successThreshold": float64(1), "failureThreshold": float64(3)} {
			if _, ok := probe[key]; !ok {
				probe[key] = value
			}
		}
		httpGet, ok := probe["httpGet"].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("missing httpGet")
		}
		for key, value := range map[string]any{"path": "/", "scheme": "HTTP"} {
			if _, ok := httpGet[key]; !ok || httpGet[key] == "" {
				httpGet[key] = value
			}
		}
		if httpGet["host"] == "" {
			delete(httpGet, "host")
		}
		return json.Marshal(probe)
	}
	a, errA := normalize(actual)
	b, errB := normalize(expected)
	return errA == nil && errB == nil && sameJSON(a, b)
}

// V1Alpha2BootstrapMember binds a public bootstrap identity to its actual Pod.
type V1Alpha2BootstrapMember struct {
	PodUID string         `json:"podUID"`
	Member quepaxa.Member `json:"member"`
}

// V1Alpha2BootstrapPlan is immutable genesis history, not current membership.
type V1Alpha2BootstrapPlan struct {
	ClusterID       types.ClusterID             `json:"clusterID"`
	Members         []V1Alpha2BootstrapMember   `json:"members"`
	PhysicalBinding string                      `json:"physicalBinding"`
	EvidenceFormat  string                      `json:"evidenceFormat"`
	Durability      types.ObjectStoreDurability `json:"durability"`
	Reconfiguration bool                        `json:"reconfiguration"`
}

// DecodeV1Alpha2BootstrapReport accepts only the bounded version-one public
// termination message. It is discovery data, not authorization.
func DecodeV1Alpha2BootstrapReport(message string) (quepaxa.PublicKey, error) {
	report, err := DecodeV1Alpha2BootstrapIdentity(message)
	return report.PublicKey, err
}

type V1Alpha2BootstrapIdentity struct {
	PublicKey                 quepaxa.PublicKey
	RegistrationUID, ClaimUID string
}

// DecodeV1Alpha2BootstrapIdentity returns the disk binding for managed PVCs.
// Callers must match it against a fresh API observation.
func DecodeV1Alpha2BootstrapIdentity(message string) (V1Alpha2BootstrapIdentity, error) {
	var result V1Alpha2BootstrapIdentity
	if len(message) == 0 || len(message) > 512 {
		return result, fmt.Errorf("invalid bootstrap report size")
	}
	decoder := json.NewDecoder(bytes.NewBufferString(message))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return result, fmt.Errorf("invalid bootstrap report")
	}
	var version int
	var publicKey string
	seen := map[string]bool{}
	for decoder.More() {
		token, err := decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok || seen[key] {
			return result, fmt.Errorf("invalid bootstrap report field")
		}
		seen[key] = true
		switch key {
		case "version":
			err = decoder.Decode(&version)
		case "registrationUID":
			err = decoder.Decode(&result.RegistrationUID)
		case "claimUID":
			err = decoder.Decode(&result.ClaimUID)
		case "publicKey":
			err = decoder.Decode(&publicKey)
		default:
			return result, fmt.Errorf("unknown bootstrap report field")
		}
		if err != nil {
			return result, fmt.Errorf("invalid bootstrap report field")
		}
	}
	end, err := decoder.Token()
	if err != nil || end != json.Delim('}') || !seen["version"] || !seen["publicKey"] || version != 1 {
		return result, fmt.Errorf("invalid bootstrap report")
	}
	if _, err := decoder.Token(); err != io.EOF {
		return result, fmt.Errorf("trailing bootstrap report data")
	}
	if seen["registrationUID"] != seen["claimUID"] || seen["registrationUID"] && (!validRepairText(result.RegistrationUID, 128) || !validRepairText(result.ClaimUID, 128)) {
		return result, fmt.Errorf("invalid persistent identity report")
	}
	decoded, err := base64.StdEncoding.Strict().DecodeString(publicKey)
	if err != nil || len(decoded) != len(result.PublicKey) || base64.StdEncoding.EncodeToString(decoded) != publicKey {
		return result, fmt.Errorf("invalid bootstrap public key")
	}
	copy(result.PublicKey[:], decoded)
	if result.PublicKey == (quepaxa.PublicKey{}) {
		return result, fmt.Errorf("invalid bootstrap public key")
	}
	return result, nil
}
