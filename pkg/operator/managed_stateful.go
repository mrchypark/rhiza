package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"reflect"
	"strconv"
	"strings"
)

// The authority field deploymentUID binds the concrete workload UID in both
// cases. Select its kind from immutable intent, never from an observed owner.
func (s V1Alpha2ClusterSpec) managedWorkload() (kind, resource string) {
	if s.ManagedPVC() {
		return "StatefulSet", "statefulsets"
	}
	return "Deployment", "deployments"
}

func managedClaimName(pod string) string { return V1Alpha2BootstrapVolume + "-" + pod }

func managedStatefulPodSecurity() map[string]any {
	security := V1Alpha2ManagedPodSecurity()
	// Avoid recursively granting group access to private voter files on remount.
	security["fsGroupChangePolicy"] = "OnRootMismatch"
	return security
}

func configureStatefulIdentity(init []map[string]any) {
	init[0]["args"] = append(init[0]["args"].([]string), "--managed-pvc", "--namespace", "$(POD_NAMESPACE)", "--cr-name", "$(RHIZA_CLUSTER_NAME)", "--pod-name", "$(POD_NAME)")
}

// A StatefulSet's embedded claims acquire PVC API defaults before the
// controller creates any claims. Compare all other fields exactly.
func normalizeStatefulDefaults(spec, expected map[string]json.RawMessage) bool {
	type rawMap = map[string]json.RawMessage
	var claims []rawMap
	if json.Unmarshal(spec["volumeClaimTemplates"], &claims) != nil || len(claims) != 1 {
		return false
	}
	claim := claims[0]
	for key, value := range map[string]string{"kind": "PersistentVolumeClaim", "apiVersion": "v1"} {
		var s string
		if json.Unmarshal(claim[key], &s) == nil && s == value {
			delete(claim, key)
		}
	}
	if sameJSON(claim["status"], json.RawMessage("{\"phase\":\"Pending\"}")) || sameJSON(claim["status"], json.RawMessage("{}")) {
		delete(claim, "status")
	}
	var m rawMap
	if json.Unmarshal(claim["metadata"], &m) != nil {
		return false
	}
	if sameJSON(m["creationTimestamp"], json.RawMessage("null")) {
		delete(m, "creationTimestamp")
		claim["metadata"], _ = json.Marshal(m)
	}
	var want []rawMap
	if json.Unmarshal(expected["volumeClaimTemplates"], &want) != nil || len(want) != 1 {
		return false
	}
	var gotSpec, wantSpec rawMap
	if json.Unmarshal(claim["spec"], &gotSpec) != nil || json.Unmarshal(want[0]["spec"], &wantSpec) != nil {
		return false
	}
	var gotRes, wantRes struct{ Requests struct{ Storage string } }
	if decodeV1Alpha2(gotSpec["resources"], &gotRes) != nil || decodeV1Alpha2(wantSpec["resources"], &wantRes) != nil {
		return false
	}
	got, ok := managedQuantity(gotRes.Requests.Storage)
	required, valid := managedQuantity(wantRes.Requests.Storage)
	if !ok || !valid || got.Cmp(required) != 0 {
		return false
	}
	gotSpec["resources"] = wantSpec["resources"]
	claim["spec"], _ = json.Marshal(gotSpec)
	spec["volumeClaimTemplates"], _ = json.Marshal(claims)
	return true
}

func statefulOrdinal(name, pod string, replicas int32) bool {
	suffix, ok := strings.CutPrefix(pod, name+"-")
	n, err := strconv.Atoi(suffix)
	return ok && err == nil && n >= 0 && n < int(replicas) && strconv.Itoa(n) == suffix
}

func managedClaimVolume(raw json.RawMessage, pod string) bool {
	var v struct {
		Name                  string
		PersistentVolumeClaim struct {
			ClaimName string
			ReadOnly  bool
		}
	}
	return decodeV1Alpha2(raw, &v) == nil && v.Name == V1Alpha2BootstrapVolume &&
		v.PersistentVolumeClaim.ClaimName == managedClaimName(pod) && !v.PersistentVolumeClaim.ReadOnly
}

func readManagedClaim(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, pod string, storage V1Alpha2PersistentVolume) (string, error) {
	name := managedClaimName(pod)
	var claim struct {
		APIVersion, Kind string
		Metadata         struct {
			Name, Namespace, UID, ResourceVersion string
			DeletionTimestamp                     *string
			Labels                                map[string]string
		}
		Spec struct {
			StorageClassName, VolumeName, VolumeMode string
			AccessModes                              []string
			Resources                                managedResourceList
		}
		Status struct{ Phase string }
	}
	if err := k.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/persistentvolumeclaims/"+name, &claim); err != nil {
		return "", fmt.Errorf("read managed PVC: %w", err)
	}
	m, spec := claim.Metadata, claim.Spec
	got, ok := managedQuantity(spec.Resources.Requests["storage"])
	want, valid := managedQuantity(storage.Size)
	if claim.APIVersion != "v1" || claim.Kind != "PersistentVolumeClaim" || m.Namespace != ref.Namespace ||
		m.Name != name || m.UID == "" || m.ResourceVersion == "" || m.DeletionTimestamp != nil ||
		m.Labels[v1alpha2ReplicaClusterLabel] != ref.UID || m.Labels[v1alpha2ReplicaGenerationLabel] != "0" ||
		claim.Status.Phase != "Bound" || spec.VolumeName == "" || spec.VolumeMode != "Filesystem" ||
		len(spec.AccessModes) != 1 || spec.AccessModes[0] != "ReadWriteOnce" ||
		(storage.StorageClassName != "" && spec.StorageClassName != storage.StorageClassName) ||
		!ok || !valid || got.Cmp(want) != 0 {
		return "", fmt.Errorf("managed PVC binding mismatch")
	}
	return m.UID, nil
}

// ValidateManagedStatefulPod verifies the direct Pod -> StatefulSet -> cluster
// chain for a managed voter. This is not evidence of quorum membership.
func ValidateManagedStatefulPod(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, workloadUID, podName, podUID string) error {
	_, err := ManagedStatefulPod(ctx, kube, ref, workloadUID, podName, podUID)
	return err
}

// ManagedStatefulPodBinding is a live observation. The claim holds the
// registration, while the Service IP survives changes to the Pod's address.
type ManagedStatefulPodBinding struct {
	ClaimUID, PeerIP, WorkloadUID string
	PeerPort                      int
}

// ManagedStatefulPod may discover the StatefulSet UID before bootstrap.
// When supplied, workloadUID must match the live controller exactly.
func ManagedStatefulPod(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, workloadUID, podName, podUID string) (ManagedStatefulPodBinding, error) {
	var empty ManagedStatefulPodBinding
	path, err := (&V1Alpha2StatusStore{Kube: kube}).path(ref)
	if err != nil {
		return empty, err
	}
	var raw json.RawMessage
	if err = kube.Get(ctx, path, &raw); err != nil {
		return empty, err
	}
	cluster, err := DecodeV1Alpha2ClusterBootstrapProbe(raw)
	if err != nil || !cluster.ManagedPVC() {
		return empty, fmt.Errorf("managed PVC requires a persistent volume and application protocol")
	}
	var meta v1alpha2BootstrapMetadata
	b, _ := json.Marshal(cluster.Metadata)
	if json.Unmarshal(b, &meta) != nil || meta.Namespace != ref.Namespace || meta.Name != ref.Name || meta.UID != ref.UID || meta.DeletionTimestamp != nil || meta.ResourceVersion == "" {
		return empty, fmt.Errorf("managed PVC cluster identity mismatch")
	}
	name, err := V1Alpha2GenesisDeploymentName(ref.UID)
	if err != nil {
		return empty, err
	}
	if podUID == "" || !statefulOrdinal(name, podName, 64) {
		return empty, fmt.Errorf("invalid managed StatefulSet Pod reference")
	}
	var sts struct {
		APIVersion, Kind string
		Metadata         v1alpha2BootstrapMetadata
		Spec             struct {
			Replicas                         int32
			ServiceName, PodManagementPolicy string
		}
	}
	if err = kube.Get(ctx, "/apis/apps/v1/namespaces/"+ref.Namespace+"/statefulsets/"+name, &sts); err != nil {
		return empty, err
	}
	m := sts.Metadata
	if sts.APIVersion != "apps/v1" || sts.Kind != "StatefulSet" || m.Name != name || m.Namespace != ref.Namespace ||
		m.UID == "" || (workloadUID != "" && m.UID != workloadUID) || m.ResourceVersion == "" || m.DeletionTimestamp != nil ||
		!bootstrapOwner(m, V1Alpha2APIVersion, "RhizaCluster", ref.Name, ref.UID) || sts.Spec.ServiceName != name+"-peer" ||
		sts.Spec.PodManagementPolicy != "Parallel" || !statefulOrdinal(name, podName, sts.Spec.Replicas) {
		return empty, fmt.Errorf("managed StatefulSet identity mismatch")
	}
	workloadUID = m.UID
	var p struct {
		APIVersion, Kind string
		Metadata         v1alpha2BootstrapMetadata
		Spec             struct{ Volumes []json.RawMessage }
	}
	if err = kube.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/pods/"+podName, &p); err != nil {
		return empty, err
	}
	m = p.Metadata
	if p.APIVersion != "v1" || p.Kind != "Pod" || m.Name != podName || m.Namespace != ref.Namespace ||
		m.UID != podUID || m.ResourceVersion == "" || m.DeletionTimestamp != nil ||
		!bootstrapOwner(m, "apps/v1", "StatefulSet", name, workloadUID) {
		return empty, fmt.Errorf("managed StatefulSet Pod identity mismatch")
	}
	for _, raw := range p.Spec.Volumes {
		if managedClaimVolume(raw, podName) {
			claim, err := readManagedClaim(ctx, kube, ref, podName, *cluster.PersistentVolume)
			if err != nil {
				return empty, err
			}
			ip, port, err := managedPeerService(ctx, kube, ref, podName, 0)
			if err != nil {
				return empty, err
			}
			return ManagedStatefulPodBinding{ClaimUID: claim, PeerIP: ip, WorkloadUID: workloadUID, PeerPort: port}, nil
		}
	}
	return empty, fmt.Errorf("missing ordinal managed PVC")
}

// A zero port only observes an existing Service; Host credentials never
// create Services. A nonzero port is supplied only by the initializer.
func managedPeerService(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, pod string, port int) (string, int, error) {
	name, err := V1Alpha2GenesisDeploymentName(ref.UID)
	if err != nil {
		return "", 0, err
	}
	selector := map[string]string{v1alpha2ReplicaClusterLabel: ref.UID, v1alpha2ReplicaGenerationLabel: "0"}
	service := name + "-peer"
	if pod != "" {
		if !statefulOrdinal(name, pod, 64) {
			return "", 0, fmt.Errorf("invalid managed peer ordinal")
		}
		service = pod + "-peer"
		selector["statefulset.kubernetes.io/pod-name"] = pod
	}
	core := "/api/v1/namespaces/" + ref.Namespace
	var live struct {
		APIVersion, Kind string
		Metadata         v1alpha2BootstrapMetadata
		Spec             struct {
			ClusterIP, Type          string
			PublishNotReadyAddresses bool
			Selector                 map[string]string
			Ports                    []struct {
				Protocol         string
				Port, TargetPort int
			}
		}
	}
	err = k.Get(ctx, core+"/services/"+service, &live)
	if apiNotFound(err) && port > 0 {
		meta := map[string]any{"name": service, "namespace": ref.Namespace, "ownerReferences": []any{map[string]any{"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster", "name": ref.Name, "uid": ref.UID, "controller": true}}}
		spec := map[string]any{"type": "ClusterIP", "publishNotReadyAddresses": true, "selector": selector, "ports": []any{map[string]any{"name": "peer", "protocol": "UDP", "port": port, "targetPort": port}}}
		if pod == "" {
			spec["clusterIP"] = "None"
		}
		err = k.Post(ctx, core+"/services", map[string]any{"apiVersion": "v1", "kind": "Service", "metadata": meta, "spec": spec}, &live)
	}
	if err != nil {
		return "", 0, err
	}
	m, spec := live.Metadata, live.Spec
	ip := net.ParseIP(spec.ClusterIP)
	if live.Kind != "Service" || live.APIVersion != "v1" || m.UID == "" || m.ResourceVersion == "" || m.DeletionTimestamp != nil || m.Namespace != ref.Namespace || m.Name != service ||
		!bootstrapOwner(m, V1Alpha2APIVersion, "RhizaCluster", ref.Name, ref.UID) || spec.Type != "ClusterIP" ||
		(pod == "" && spec.ClusterIP != "None") || (pod != "" && (ip == nil || ip.IsUnspecified())) ||
		!spec.PublishNotReadyAddresses || !reflect.DeepEqual(spec.Selector, selector) || len(spec.Ports) != 1 || spec.Ports[0].Protocol != "UDP" ||
		spec.Ports[0].Port != spec.Ports[0].TargetPort || spec.Ports[0].Port < 1 || spec.Ports[0].Port > 65535 || (port > 0 && spec.Ports[0].Port != port) {
		return "", 0, fmt.Errorf("managed StatefulSet peer service mismatch")
	}
	return spec.ClusterIP, spec.Ports[0].Port, nil
}

func prepareManagedStateful(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, s V1Alpha2ClusterSpec, name string, labels map[string]string, desired map[string]any, port int) error {
	core := "/api/v1/namespaces/" + ref.Namespace
	service := name + "-peer"
	if _, _, err := managedPeerService(ctx, k, ref, "", port); err != nil {
		return err
	}
	for i := int32(0); i < *s.Replicas; i++ {
		if _, _, err := managedPeerService(ctx, k, ref, fmt.Sprintf("%s-%d", name, i), port); err != nil {
			return err
		}
	}
	var existing json.RawMessage
	err := k.Get(ctx, "/apis/apps/v1/namespaces/"+ref.Namespace+"/statefulsets/"+name, &existing)
	if apiNotFound(err) {
		for i := int32(0); i < *s.Replicas; i++ {
			claim := managedClaimName(fmt.Sprintf("%s-%d", name, i))
			err := k.Get(ctx, core+"/persistentvolumeclaims/"+claim, &existing)
			if err == nil {
				return fmt.Errorf("refusing existing managed PVC at ordinal %d", i)
			}
			if !apiNotFound(err) {
				return err
			}
		}
	} else if err != nil {
		return err
	}
	claim := map[string]any{"accessModes": []string{"ReadWriteOnce"}, "volumeMode": "Filesystem", "resources": map[string]any{"requests": map[string]string{"storage": s.PersistentVolume.Size}}}
	if sc := s.PersistentVolume.StorageClassName; sc != "" {
		claim["storageClassName"] = sc
	}
	spec := desired["spec"].(map[string]any)
	delete(spec, "strategy")
	spec["serviceName"] = service
	spec["podManagementPolicy"] = "Parallel"
	spec["updateStrategy"] = map[string]string{"type": "OnDelete"}
	spec["persistentVolumeClaimRetentionPolicy"] = map[string]string{"whenDeleted": "Retain", "whenScaled": "Retain"}
	spec["volumeClaimTemplates"] = []any{map[string]any{"metadata": map[string]any{"name": V1Alpha2BootstrapVolume, "labels": labels}, "spec": claim}}
	return nil
}
