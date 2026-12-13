package operator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

var pvcSize = regexp.MustCompile("^[1-9][0-9]{0,5}(Mi|Gi|Ti)$")
var pvcID = regexp.MustCompile("^[0-9a-f]{64}$")

func validatePVCSpec(s V1Alpha2ClusterSpec) error {
	v := s.PersistentVolume
	if !pvcSize.MatchString(v.Size) || v.StorageClassName != "" && !validV1Alpha2ProfileSecretName(v.StorageClassName) {
		return fmt.Errorf("invalid persistent volume size or storage class")
	}
	if s.GenesisIntent == nil || s.RuntimeProfileRef == nil || s.ApplicationProtocol != "" || (s.AutomaticRecovery != "" && s.AutomaticRecovery != "OFF") {
		return fmt.Errorf("persistent voters require Create, runtimeProfileRef, fixed membership and automaticRecovery OFF")
	}
	spec := s.Workload.PodTemplate.Spec
	if len(spec.Containers) != 1 || len(spec.Volumes) != 0 || len(spec.Containers[0].VolumeMounts) != 0 {
		return fmt.Errorf("persistent voters require one embedded application and operator-owned mounts")
	}
	for _, e := range spec.Containers[0].Env {
		if strings.HasPrefix(e.Name, "RHIZA_") {
			return fmt.Errorf("persistent voter environment is operator-owned")
		}
	}
	return nil
}

func decodePVCProfile(data []byte, name string) (V1Alpha2RuntimeProfile, error) {
	// Only these fields are consumed. Storage configuration is supplied by
	// RHIZA_OBJSTORE_* Secret keys to the second init container, never here.
	var p struct {
		InitImage         string
		PeerPort          int
		ProfileSecretName string
	}
	if len(data) > 65536 || !uniqueManagedProfileJSON(json.NewDecoder(bytes.NewReader(data))) || decodeV1Alpha2(data, &p) != nil || p.ProfileSecretName != name || strings.TrimSpace(p.InitImage) == "" || p.PeerPort < 1 || p.PeerPort > 65535 {
		return V1Alpha2RuntimeProfile{}, fmt.Errorf("invalid persistent runtime profile")
	}
	return V1Alpha2RuntimeProfile{InitImage: p.InitImage, PeerPort: p.PeerPort, ProfileSecretName: p.ProfileSecretName}, nil
}

func pvcPodSpec(ref V1Alpha2ClusterRef, s V1Alpha2ClusterSpec, p V1Alpha2RuntimeProfile, name string) map[string]any {
	spec := s.Workload.PodTemplate.Spec
	raw, _ := json.Marshal(spec)
	var pod map[string]any
	_ = json.Unmarshal(raw, &pod)
	pod["automountServiceAccountToken"] = false
	pod["securityContext"] = map[string]any{"runAsUser": 65532, "runAsGroup": 65532, "runAsNonRoot": true, "fsGroup": 65532}
	pod["volumes"] = []any{
		map[string]any{"name": "handoff", "emptyDir": map[string]any{"medium": "Memory"}},
		map[string]any{"name": "roster", "configMap": map[string]any{"name": name + "-roster", "optional": true}},
	}
	security := map[string]any{"allowPrivilegeEscalation": false, "capabilities": map[string]any{"drop": []string{"ALL"}}}
	disk := V1Alpha2VolumeMount{Name: "data", MountPath: "/data"}
	handoff := V1Alpha2VolumeMount{Name: "handoff", MountPath: "/handoff"}
	app := pod["containers"].([]any)[0].(map[string]any)
	app["securityContext"] = security
	app["volumeMounts"] = []V1Alpha2VolumeMount{disk, {Name: "handoff", MountPath: "/handoff", ReadOnly: true}}
	env, _ := app["env"].([]any)
	app["env"] = append(env, map[string]string{"name": "RHIZA_APP_MODE", "value": "direct"}, map[string]string{"name": "RHIZA_PVC_CONFIG", "value": "/handoff/config.json"})
	init := func(cmd string, mounts ...V1Alpha2VolumeMount) map[string]any {
		return map[string]any{
			"name": cmd, "command": []string{"/usr/local/bin/rhiza-ha-init"}, "args": []string{cmd}, "image": p.InitImage,
			"volumeMounts": mounts, "securityContext": security,
			"env": []any{
				map[string]any{"name": "POD_NAME", "valueFrom": map[string]any{"fieldRef": map[string]string{"fieldPath": "metadata.name"}}},
				map[string]any{"name": "POD_NAMESPACE", "valueFrom": map[string]any{"fieldRef": map[string]string{"fieldPath": "metadata.namespace"}}},
				map[string]string{"name": "RHIZA_CLUSTER_UID", "value": ref.UID},
				map[string]string{"name": "RHIZA_DATA_DIR", "value": "/data/rhiza"},
				map[string]string{"name": "RHIZA_PVC_ROSTER", "value": "/roster/roster.json"},
				map[string]string{"name": "RHIZA_PVC_SERVICE", "value": name},
				map[string]string{"name": "RHIZA_PVC_PEER_PORT", "value": strconv.Itoa(p.PeerPort)},
			}}
	}
	await := init("await-pvc", disk, handoff, V1Alpha2VolumeMount{Name: "roster", MountPath: "/roster", ReadOnly: true})
	await["envFrom"] = []any{map[string]any{"secretRef": map[string]string{"name": p.ProfileSecretName}}}
	await["env"] = append(await["env"].([]any), map[string]any{
		"name": "RHIZA_PVC_PEER_TOKEN", "valueFrom": map[string]any{"secretKeyRef": map[string]string{"name": p.ProfileSecretName, "key": "RHIZA_PVC_PEER_TOKEN"}},
	})
	pod["initContainers"] = []any{init("prepare-pvc", disk), await}
	return pod
}

func pvcStatefulSetSpec(ref V1Alpha2ClusterRef, s V1Alpha2ClusterSpec, p V1Alpha2RuntimeProfile, name string, selector map[string]string) map[string]any {
	claim := map[string]any{"accessModes": []string{"ReadWriteOnce"}, "resources": map[string]any{"requests": map[string]string{"storage": s.PersistentVolume.Size}}}
	if sc := s.PersistentVolume.StorageClassName; sc != "" {
		claim["storageClassName"] = sc
	}
	labels := map[string]string{}
	meta := map[string]any{"labels": labels}
	if m := s.Workload.PodTemplate.Metadata; m != nil {
		for k, v := range m.Labels {
			labels[k] = v
		}
		meta["annotations"] = m.Annotations
	}
	for k, v := range selector {
		labels[k] = v
	}
	return map[string]any{
		"serviceName": name, "replicas": *s.Replicas, "podManagementPolicy": "Parallel",
		"selector":                             map[string]any{"matchLabels": selector},
		"template":                             map[string]any{"metadata": meta, "spec": pvcPodSpec(ref, s, p, name)},
		"persistentVolumeClaimRetentionPolicy": map[string]string{"whenDeleted": "Retain", "whenScaled": "Retain"},
		"volumeClaimTemplates":                 []any{map[string]any{"metadata": map[string]any{"name": "data", "labels": selector}, "spec": claim}},
	}
}

func collectPVCRoster(ctx context.Context, k *Kubernetes, ns, name, uid string, n int32) (string, error) {
	var roster []string
	seen := map[string]bool{}
	for i := int32(0); i < n; i++ {
		pn := fmt.Sprintf("%s-%d", name, i)
		var pod struct {
			Metadata v1alpha2BootstrapMetadata
			Status   struct {
				InitContainerStatuses []struct {
					Name  string
					State struct {
						Terminated *struct {
							ExitCode *int
							Message  string
						}
					}
				}
			}
		}
		if err := k.Get(ctx, "/api/v1/namespaces/"+ns+"/pods/"+pn, &pod); err != nil {
			if apiNotFound(err) {
				return "", nil
			}
			return "", err
		}
		m := pod.Metadata
		if m.Name != pn || m.Namespace != ns || m.UID == "" || m.DeletionTimestamp != nil || !bootstrapOwner(m, "apps/v1", "StatefulSet", name, uid) {
			return "", fmt.Errorf("persistent voter Pod ownership mismatch")
		}
		id := ""
		for _, c := range pod.Status.InitContainerStatuses {
			t := c.State.Terminated
			if c.Name == "prepare-pvc" && t != nil && t.ExitCode != nil && *t.ExitCode == 0 {
				id = strings.TrimSpace(t.Message)
				if !pvcID.MatchString(id) || seen[id] {
					return "", fmt.Errorf("invalid or duplicate persistent voter identity")
				}
			}
		}
		if id == "" {
			return "", nil
		}
		seen[id] = true
		roster = append(roster, id)
	}
	data, err := json.Marshal(roster)
	return string(data), err
}

// Retained StatefulSet claims are not necessarily controller-owned. Before
// creation, never adopt an existing claim. Once bound, pin each UID by ordinal.
func inspectPVCClaims(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, name string, n int32, beforeCreate bool) ([]string, error) {
	var ids []string
	seen := make(map[string]bool)
	for i := int32(0); i < n; i++ {
		claimName := fmt.Sprintf("data-%s-%d", name, i)
		var claim struct {
			Metadata struct {
				Name, Namespace, UID string
				DeletionTimestamp    *string
				Labels               map[string]string
			}
			Status struct{ Phase string }
		}
		err := k.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/persistentvolumeclaims/"+claimName, &claim)
		if apiNotFound(err) {
			if beforeCreate {
				continue
			}
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if beforeCreate {
			return nil, fmt.Errorf("refusing preexisting persistent claim at ordinal %d", i)
		}
		m := claim.Metadata
		if m.Namespace != ref.Namespace || m.Name != claimName || m.UID == "" || seen[m.UID] || m.DeletionTimestamp != nil || m.Labels["rhiza.mrchypark.dev/cluster-uid"] != ref.UID {
			return nil, fmt.Errorf("persistent claim identity mismatch at ordinal %d", i)
		}
		if claim.Status.Phase != "Bound" {
			return nil, nil
		}
		seen[m.UID] = true
		ids = append(ids, m.UID)
	}
	return ids, nil
}

// Freeze the ordinal-to-disk mapping by resourceVersion before exposing it to
// init containers. A lost projection can only be rebuilt from this same map.
func reconcilePVC(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, c V1Alpha2Cluster, p V1Alpha2RuntimeProfile) error {
	if !c.Spec.FixedPVC() || c.Spec.Replicas == nil || *c.Spec.Replicas < 3 || *c.Spec.Replicas > 64 {
		return fmt.Errorf("invalid fixed PVC roster")
	}
	path, err := (&V1Alpha2StatusStore{Kube: k}).path(ref)
	if err != nil {
		return err
	}
	name, err := V1Alpha2GenesisDeploymentName(ref.UID)
	if err != nil {
		return err
	}
	core := "/api/v1/namespaces/" + ref.Namespace
	apps := "/apis/apps/v1/namespaces/" + ref.Namespace
	meta := func(n string) map[string]any {
		return map[string]any{"name": n, "namespace": ref.Namespace, "ownerReferences": []any{map[string]any{"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster", "name": ref.Name, "uid": ref.UID, "controller": true}}}
	}
	owned := func(m v1alpha2BootstrapMetadata, n string) bool {
		return m.UID != "" && m.Name == n && m.Namespace == ref.Namespace && m.DeletionTimestamp == nil && bootstrapOwner(m, V1Alpha2APIVersion, "RhizaCluster", ref.Name, ref.UID)
	}
	var status struct {
		Roster string   `json:"persistentRoster,omitempty"`
		Claims []string `json:"persistentClaims,omitempty"`
	}
	if len(c.Status) > 0 && decodeV1Alpha2(c.Status, &status) != nil {
		return fmt.Errorf("unexpected persistent cluster status")
	}
	if (status.Roster == "") != (status.Claims == nil) || status.Claims != nil && len(status.Claims) != int(*c.Spec.Replicas) {
		return fmt.Errorf("incomplete persistent roster binding")
	}
	if status.Roster != "" {
		var ids []string
		if json.Unmarshal([]byte(status.Roster), &ids) != nil || len(ids) != int(*c.Spec.Replicas) {
			return fmt.Errorf("invalid stored persistent roster")
		}
		seen := make(map[string]bool)
		for _, id := range ids {
			if !pvcID.MatchString(id) || seen[id] {
				return fmt.Errorf("invalid stored persistent voter identity")
			}
			seen[id] = true
		}
	}
	var cm struct {
		Metadata  v1alpha2BootstrapMetadata
		Immutable bool
		Data      map[string]string
	}
	cmName := name + "-roster"
	err = k.Get(ctx, core+"/configmaps/"+cmName, &cm)
	missing := apiNotFound(err)
	if err != nil && !missing {
		return err
	}
	if !missing && (status.Roster == "" || !owned(cm.Metadata, cmName) || !cm.Immutable || cm.Data["roster.json"] != status.Roster) {
		return fmt.Errorf("persistent roster projection mismatch")
	}
	selector := map[string]string{"rhiza.mrchypark.dev/cluster-uid": ref.UID}
	var svc struct {
		Metadata v1alpha2BootstrapMetadata
		Spec     struct {
			ClusterIP                string
			PublishNotReadyAddresses bool
			Selector                 map[string]string
		}
	}
	err = k.Get(ctx, core+"/services/"+name, &svc)
	if apiNotFound(err) {
		return k.Post(ctx, core+"/services", map[string]any{"apiVersion": "v1", "kind": "Service", "metadata": meta(name), "spec": map[string]any{"clusterIP": "None", "publishNotReadyAddresses": true, "selector": selector, "ports": []any{map[string]any{"name": "peer", "protocol": "UDP", "port": p.PeerPort}}}}, nil)
	}
	if err != nil {
		return err
	}
	if !owned(svc.Metadata, name) || svc.Spec.ClusterIP != "None" || !svc.Spec.PublishNotReadyAddresses || len(svc.Spec.Selector) != 1 || svc.Spec.Selector["rhiza.mrchypark.dev/cluster-uid"] != ref.UID {
		return fmt.Errorf("persistent peer service mismatch")
	}
	var sts struct {
		Metadata v1alpha2BootstrapMetadata
		Spec     struct {
			ServiceName         string
			Replicas            int32
			PodManagementPolicy string
		}
	}
	err = k.Get(ctx, apps+"/statefulsets/"+name, &sts)
	if apiNotFound(err) {
		if status.Roster != "" {
			return fmt.Errorf("persistent StatefulSet lost after registration")
		}
		if _, err := inspectPVCClaims(ctx, k, ref, name, *c.Spec.Replicas, true); err != nil {
			return err
		}
		return k.Post(ctx, apps+"/statefulsets", map[string]any{"apiVersion": "apps/v1", "kind": "StatefulSet", "metadata": meta(name), "spec": pvcStatefulSetSpec(ref, c.Spec, p, name, selector)}, nil)
	}
	if err != nil {
		return err
	}
	if !owned(sts.Metadata, name) || sts.Spec.ServiceName != name || sts.Spec.Replicas != *c.Spec.Replicas || sts.Spec.PodManagementPolicy != "Parallel" {
		return fmt.Errorf("persistent StatefulSet mismatch")
	}
	claims, err := inspectPVCClaims(ctx, k, ref, name, *c.Spec.Replicas, false)
	if err != nil {
		return err
	}
	if status.Roster != "" && !slices.Equal(status.Claims, claims) {
		return fmt.Errorf("persistent voter claim changed or unavailable")
	}
	if status.Roster == "" {
		if claims == nil {
			return nil
		}
		status.Claims = claims
		status.Roster, err = collectPVCRoster(ctx, k, ref.Namespace, name, sts.Metadata.UID, *c.Spec.Replicas)
		if err != nil || status.Roster == "" {
			return err
		}
		c.Status, err = json.Marshal(status)
		if err != nil {
			return err
		}
		return k.Put(ctx, path+"/status", c, nil)
	}
	if missing {
		return k.Post(ctx, core+"/configmaps", map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "metadata": meta(cmName), "immutable": true, "data": map[string]string{"roster.json": status.Roster}}, nil)
	}
	return nil
}
