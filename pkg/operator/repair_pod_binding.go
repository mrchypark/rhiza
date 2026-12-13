package operator

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
)

var ErrV1Alpha2RepairPodUnavailable = errors.New("repair Pod is unavailable")

func repairPodUnavailable(err error) error {
	return fmt.Errorf("%w: %v", ErrV1Alpha2RepairPodUnavailable, err)
}

func repairPodReadError(err error) error {
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.StatusCode == 404 {
		return repairPodUnavailable(err)
	}
	return err
}

// V1Alpha2RepairPodBinding is the live controller identity established by a
// repair Pod's owner chain. Resource versions are not identity: routine
// controller updates do not change the owner chain.
type V1Alpha2RepairPodBinding struct {
	Namespace       string `json:"namespace"`
	PodName         string `json:"podName"`
	PodUID          string `json:"podUID"`
	PodIP           string `json:"podIP"`
	ReplicaSetName  string `json:"replicaSetName"`
	ReplicaSetUID   string `json:"replicaSetUID"`
	StatefulSetName string `json:"statefulSetName,omitempty"`
	ClaimUID        string `json:"claimUID,omitempty"`
	DeploymentUID   string `json:"deploymentUID"`
	ClusterUID      string `json:"clusterUID"`
	Generation      int64  `json:"generation"`
}

// ValidateV1Alpha2RepairPodBinding retains the full existing Pod/key/endpoint
// and workload→RhizaCluster validation, returning the exact
// live owner identities for immutable repair-origin comparison.
func ValidateV1Alpha2RepairPodBinding(ctx context.Context, store *V1Alpha2StatusStore, ref V1Alpha2ClusterRef, p V1Alpha2RepairPlan) (V1Alpha2RepairPodBinding, error) {
	return validateV1Alpha2RepairPodBinding(ctx, newV1Alpha2GetCache(store.Kube), ref, p)
}

func validateV1Alpha2RepairPodBinding(ctx context.Context, cache *v1alpha2GetCache, ref V1Alpha2ClusterRef, p V1Alpha2RepairPlan) (V1Alpha2RepairPodBinding, error) {
	var zero V1Alpha2RepairPodBinding
	var pod struct {
		APIVersion, Kind string
		Metadata         v1alpha2BootstrapMetadata
		Status           struct {
			PodIP                 string
			InitContainerStatuses []struct {
				Name  string
				State struct {
					Terminated *struct {
						ExitCode int
						Message  string
					}
				}
			}
		}
	}
	if err := cache.get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/pods/"+url.PathEscape(p.Replacement.PodName), &pod); err != nil {
		return zero, repairPodReadError(err)
	}
	u, err := url.Parse(p.Replacement.PeerURL)
	if err != nil {
		return zero, repairPodUnavailable(err)
	}
	if pod.APIVersion != "v1" || pod.Kind != "Pod" || pod.Metadata.Namespace != ref.Namespace || pod.Metadata.Name != p.Replacement.PodName || pod.Metadata.UID == "" || pod.Metadata.ResourceVersion == "" || pod.Metadata.DeletionTimestamp != nil || net.ParseIP(pod.Status.PodIP) == nil {
		return zero, repairPodUnavailable(fmt.Errorf("repair Pod identity or endpoint mismatch"))
	}
	if len(pod.Status.InitContainerStatuses) == 0 || pod.Status.InitContainerStatuses[0].Name != V1Alpha2PrepareIdentityContainer || pod.Status.InitContainerStatuses[0].State.Terminated == nil || pod.Status.InitContainerStatuses[0].State.Terminated.ExitCode != 0 {
		return zero, repairPodUnavailable(fmt.Errorf("repair Pod identity is not prepared"))
	}
	report, err := DecodeV1Alpha2BootstrapIdentity(pod.Status.InitContainerStatuses[0].State.Terminated.Message)
	if err != nil || report.PublicKey != p.Replacement.PublicKey {
		return zero, repairPodUnavailable(fmt.Errorf("repair Pod public key mismatch"))
	}
	var owner *v1alpha2BootstrapOwner
	for i := range pod.Metadata.OwnerReferences {
		o := &pod.Metadata.OwnerReferences[i]
		if o.Controller != nil && *o.Controller {
			if owner != nil {
				return zero, repairPodUnavailable(fmt.Errorf("ambiguous repair Pod owner"))
			}
			owner = o
		}
	}
	if owner == nil || owner.APIVersion != "apps/v1" || owner.Name == "" || owner.UID == "" {
		return zero, repairPodUnavailable(fmt.Errorf("invalid repair Pod owner"))
	}
	binding := V1Alpha2RepairPodBinding{Namespace: ref.Namespace, PodName: p.Replacement.PodName, PodUID: pod.Metadata.UID, PodIP: pod.Status.PodIP, DeploymentUID: p.DeploymentUID, ClusterUID: ref.UID, Generation: p.Generation}
	if owner.Kind == "StatefulSet" {
		if owner.UID != p.DeploymentUID {
			return zero, repairPodUnavailable(fmt.Errorf("repair StatefulSet owner changed"))
		}
		disk, err := ManagedStatefulPod(ctx, cache.kube, ref, p.DeploymentUID, pod.Metadata.Name, pod.Metadata.UID)
		if err != nil {
			return zero, repairPodReadError(err)
		}
		if report.RegistrationUID == "" || report.RegistrationUID != p.Replacement.PodUID || report.ClaimUID != disk.ClaimUID || disk.PeerIP != u.Hostname() || strconv.Itoa(disk.PeerPort) != u.Port() {
			return zero, repairPodUnavailable(fmt.Errorf("PVC registration or peer Service mismatch"))
		}
		// Repair origin is immutable across a same-claim Pod restart. The
		// actual Pod UID was checked separately against the live StatefulSet.
		binding.PodUID, binding.PodIP, binding.ClaimUID = report.RegistrationUID, disk.PeerIP, disk.ClaimUID
		binding.StatefulSetName = owner.Name
		return binding, nil
	}
	if owner.Kind != "ReplicaSet" {
		return zero, repairPodUnavailable(fmt.Errorf("invalid repair Pod owner"))
	}
	if report.RegistrationUID != "" || report.ClaimUID != "" || pod.Metadata.UID != p.Replacement.PodUID || !net.ParseIP(pod.Status.PodIP).Equal(net.ParseIP(u.Hostname())) {
		return zero, repairPodUnavailable(fmt.Errorf("repair Pod identity or endpoint mismatch"))
	}
	var rs struct {
		APIVersion, Kind string
		Metadata         v1alpha2BootstrapMetadata
	}
	base := "/apis/apps/v1/namespaces/" + ref.Namespace
	if err := cache.get(ctx, base+"/replicasets/"+url.PathEscape(owner.Name), &rs); err != nil {
		return zero, repairPodReadError(err)
	}
	if rs.APIVersion != "apps/v1" || rs.Kind != "ReplicaSet" || rs.Metadata.Name != owner.Name || rs.Metadata.ResourceVersion == "" || rs.Metadata.UID != owner.UID || rs.Metadata.Namespace != ref.Namespace || rs.Metadata.DeletionTimestamp != nil {
		return zero, repairPodUnavailable(fmt.Errorf("repair ReplicaSet binding changed"))
	}
	var deploymentOwner *v1alpha2BootstrapOwner
	for i := range rs.Metadata.OwnerReferences {
		o := &rs.Metadata.OwnerReferences[i]
		if o.Controller != nil && *o.Controller {
			if deploymentOwner != nil {
				return zero, repairPodUnavailable(fmt.Errorf("ambiguous repair ReplicaSet owner"))
			}
			deploymentOwner = o
		}
	}
	if deploymentOwner == nil || deploymentOwner.APIVersion != "apps/v1" || deploymentOwner.Kind != "Deployment" || deploymentOwner.Name == "" || deploymentOwner.UID == "" || deploymentOwner.UID != p.DeploymentUID {
		return zero, repairPodUnavailable(fmt.Errorf("repair Deployment owner changed"))
	}
	var deployment struct {
		APIVersion, Kind string
		Metadata         v1alpha2BootstrapMetadata
	}
	if err := cache.get(ctx, base+"/deployments/"+url.PathEscape(deploymentOwner.Name), &deployment); err != nil {
		return zero, repairPodReadError(err)
	}
	if deployment.APIVersion != "apps/v1" || deployment.Kind != "Deployment" || deployment.Metadata.Name != deploymentOwner.Name || deployment.Metadata.ResourceVersion == "" || deployment.Metadata.UID != p.DeploymentUID || deployment.Metadata.Namespace != ref.Namespace || deployment.Metadata.DeletionTimestamp != nil || !bootstrapOwner(deployment.Metadata, V1Alpha2APIVersion, "RhizaCluster", ref.Name, ref.UID) {
		return zero, repairPodUnavailable(fmt.Errorf("repair Deployment binding changed"))
	}
	binding.ReplicaSetName, binding.ReplicaSetUID = owner.Name, owner.UID
	return binding, nil
}

// validateV1Alpha2RepairPodIdentity accepts the stable init identity after a
// same-Pod restart. The initial repair authorization's stricter main-container
// gate remains in repair_v1alpha2.go.
func validateV1Alpha2RepairPodIdentity(ctx context.Context, store *V1Alpha2StatusStore, ref V1Alpha2ClusterRef, p V1Alpha2RepairPlan) error {
	return validateV1Alpha2RepairPodIdentityWithCache(ctx, newV1Alpha2GetCache(store.Kube), ref, p)
}

func validateV1Alpha2RepairPodIdentityWithCache(ctx context.Context, cache *v1alpha2GetCache, ref V1Alpha2ClusterRef, p V1Alpha2RepairPlan) error {
	_, err := validateV1Alpha2RepairPodBinding(ctx, cache, ref, p)
	return err
}
