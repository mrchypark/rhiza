package operator

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"

	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
)

type V1Alpha2RepairPodRequest = V1Alpha2RepairMember

type V1Alpha2ManagedPodObservation struct {
	Member V1Alpha2RepairPodRequest
	// Set only after verifying the live StatefulSet, Pod and PVC binding.
	StatefulSetName string
	// Candidate means the mandatory identity init completed but main never ran.
	Candidate bool
}

// ObserveV1Alpha2ManagedPods discovers only the installed workload's Pods.
// Absence is consensus replacement input, never physical-death evidence.
func ObserveV1Alpha2ManagedPods(ctx context.Context, store *V1Alpha2StatusStore, ref V1Alpha2ClusterRef, peerPort int) ([]V1Alpha2ManagedPodObservation, error) {
	if store == nil || store.Kube == nil || peerPort < 1 || peerPort > 65535 {
		return nil, fmt.Errorf("invalid managed discovery binding")
	}
	initial, err := LoadV1Alpha2ApplicationInit(ctx, store, ref)
	if err != nil {
		return nil, err
	}
	p := initial.Assignment().Plan
	base := "/api/v1/namespaces/" + url.PathEscape(ref.Namespace) + "/pods"
	query := url.Values{"labelSelector": {"rhiza.mrchypark.dev/cluster-uid=" + ref.UID}, "limit": {"128"}}
	version := ""
	seen := map[string]bool{}
	cache := newV1Alpha2GetCache(store.Kube)
	var result []V1Alpha2ManagedPodObservation
	for pages := 0; ; pages++ {
		if pages >= 16 {
			return nil, fmt.Errorf("managed Pod discovery exceeds bounded page budget")
		}
		var page struct {
			APIVersion, Kind string
			Metadata         struct{ ResourceVersion, Continue string }
			Items            []struct{ Metadata v1alpha2BootstrapMetadata }
		}
		if err := cache.get(ctx, base+"?"+query.Encode(), &page); err != nil {
			return nil, err
		}
		if page.APIVersion != "v1" || page.Kind != "PodList" || page.Metadata.ResourceVersion == "" || version != "" && version != page.Metadata.ResourceVersion || page.Items == nil {
			return nil, fmt.Errorf("invalid managed Pod list")
		}
		version = page.Metadata.ResourceVersion
		for _, item := range page.Items {
			if item.Metadata.Name == "" || item.Metadata.UID == "" || item.Metadata.Namespace != ref.Namespace || seen[item.Metadata.UID] {
				return nil, fmt.Errorf("invalid or repeated managed Pod list identity")
			}
			seen[item.Metadata.UID] = true
			// Native list items can omit TypeMeta; require it on the direct GET.
			var pod struct {
				APIVersion, Kind string
				Metadata         v1alpha2BootstrapMetadata
				Status           struct {
					Phase                 string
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
					ContainerStatuses []struct {
						RestartCount int
						State        struct{ Running, Terminated *struct{} }
					}
				}
			}
			if err := cache.get(ctx, base+"/"+url.PathEscape(item.Metadata.Name), &pod); err != nil {
				var apiErr *APIError
				if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
					continue
				}
				return nil, err
			}
			if pod.APIVersion != "v1" || pod.Kind != "Pod" || pod.Metadata.Name != item.Metadata.Name || pod.Metadata.UID != item.Metadata.UID || pod.Metadata.Namespace != ref.Namespace || pod.Metadata.ResourceVersion == "" {
				continue
			}
			if pod.Metadata.DeletionTimestamp != nil || pod.Status.Phase == "Failed" || pod.Status.Phase == "Succeeded" {
				continue
			}
			if net.ParseIP(pod.Status.PodIP) == nil || len(pod.Status.InitContainerStatuses) == 0 || pod.Status.InitContainerStatuses[0].Name != V1Alpha2PrepareIdentityContainer || pod.Status.InitContainerStatuses[0].State.Terminated == nil || pod.Status.InitContainerStatuses[0].State.Terminated.ExitCode != 0 {
				continue
			}
			report, err := DecodeV1Alpha2BootstrapIdentity(pod.Status.InitContainerStatuses[0].State.Terminated.Message)
			if err != nil {
				return nil, err
			}
			uid, ip := pod.Metadata.UID, pod.Status.PodIP
			if report.RegistrationUID != "" {
				// This is a discovery hint only; validate the PVC, Service and
				// live owner chain below before considering it a voter.
				var port int
				ip, port, err = managedPeerService(ctx, store.Kube, ref, pod.Metadata.Name, 0)
				if err != nil {
					return nil, err
				}
				if port != peerPort {
					return nil, fmt.Errorf("unexpected managed peer service port")
				}
				uid = report.RegistrationUID
			}
			id, err := opcontract.ManagedNodeID(uid)
			if err != nil {
				return nil, err
			}
			member := V1Alpha2RepairPodRequest{PodName: pod.Metadata.Name, PodUID: uid, NodeID: id, PublicKey: report.PublicKey, PeerURL: "quic://" + net.JoinHostPort(ip, strconv.Itoa(peerPort))}
			bindingPlan := V1Alpha2RepairPlan{ClusterUID: ref.UID, Generation: p.Generation, DeploymentUID: p.DeploymentUID, Replacement: member}
			binding, err := validateV1Alpha2RepairPodBinding(ctx, cache, ref, bindingPlan)
			if err != nil {
				var apiErr *APIError
				if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
					continue
				}
				return nil, err
			}
			candidate := uid == pod.Metadata.UID
			for _, main := range pod.Status.ContainerStatuses {
				if main.RestartCount != 0 || main.State.Running != nil || main.State.Terminated != nil {
					candidate = false
				}
			}
			result = append(result, V1Alpha2ManagedPodObservation{Member: member, Candidate: candidate, StatefulSetName: binding.StatefulSetName})
		}
		if page.Metadata.Continue == "" {
			break
		}
		query.Set("continue", page.Metadata.Continue)
	}
	slices.SortFunc(result, func(a, b V1Alpha2ManagedPodObservation) int {
		if a.Member.NodeID < b.Member.NodeID {
			return -1
		}
		if a.Member.NodeID > b.Member.NodeID {
			return 1
		}
		return 0
	})
	return result, nil
}
