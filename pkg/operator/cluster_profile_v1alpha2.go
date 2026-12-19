package operator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

var runtimeProfileKeyPattern = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

func runtimeProfileKey(ref *V1Alpha2RuntimeProfileRef) string {
	if ref == nil || ref.Key == "" {
		return V1Alpha2ManagedRuntimeProfileKey
	}
	return ref.Key
}

func validRuntimeProfileKey(key string) bool {
	return len(key) <= 253 && runtimeProfileKeyPattern.MatchString(key)
}

// ParseV1Alpha2WatchNamespaces keeps the control namespace separate from the
// watched namespaces. An exclusive * selects Kubernetes' all-namespace list.
func ParseV1Alpha2WatchNamespaces(raw, ownNamespace string) ([]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		raw = ownNamespace
	}
	if raw == "*" {
		return []string{"*"}, nil
	}
	var names []string
	seen := map[string]bool{}
	for _, name := range strings.Split(raw, ",") {
		name = strings.TrimSpace(name)
		if !validNamespace(name) || seen[name] {
			return nil, fmt.Errorf("watch namespaces must be distinct namespace names or an exclusive *")
		}
		seen[name] = true
		names = append(names, name)
	}
	return names, nil
}

// LoadV1Alpha2ClusterRuntimeProfile never falls back to another cluster's credentials.
func LoadV1Alpha2ClusterRuntimeProfile(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef) (V1Alpha2RuntimeProfile, error) {
	return loadClusterProfile(ctx, kube, ref, nil)
}

func loadClusterProfile(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, persistent *V1Alpha2Cluster) (V1Alpha2RuntimeProfile, error) {
	var empty V1Alpha2RuntimeProfile
	base, err := (&V1Alpha2StatusStore{Kube: kube}).path(ref)
	if err != nil {
		return empty, err
	}
	var object map[string]json.RawMessage
	if err := kube.Get(ctx, base, &object); err != nil {
		return empty, fmt.Errorf("runtime profile cluster unavailable")
	}
	raw, _ := json.Marshal(object)
	cluster, err := DecodeV1Alpha2Cluster(raw)
	if err != nil {
		return empty, fmt.Errorf("invalid runtime profile cluster")
	}
	var meta v1alpha2BootstrapMetadata
	b, _ := json.Marshal(cluster.Metadata)
	if json.Unmarshal(b, &meta) != nil || meta.Name != ref.Name || meta.Namespace != ref.Namespace || meta.UID != ref.UID || meta.ResourceVersion == "" || meta.DeletionTimestamp != nil {
		return empty, fmt.Errorf("runtime profile cluster identity mismatch")
	}
	profileRef := cluster.Spec.RuntimeProfileRef
	if profileRef == nil {
		return empty, fmt.Errorf("cluster runtimeProfileRef is required")
	}
	var secret struct {
		APIVersion, Kind string
		Metadata         v1alpha2BootstrapMetadata
		Data             map[string][]byte
		Immutable        bool
	}
	if err := kube.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/secrets/"+profileRef.Name, &secret); err != nil {
		return empty, fmt.Errorf("cluster runtime profile Secret unavailable")
	}
	if secret.APIVersion != "v1" || secret.Kind != "Secret" || secret.Metadata.Name != profileRef.Name || secret.Metadata.Namespace != ref.Namespace || secret.Metadata.UID == "" || secret.Metadata.ResourceVersion == "" || secret.Metadata.DeletionTimestamp != nil {
		return empty, fmt.Errorf("cluster runtime profile requires a live same-namespace Secret")
	}
	data := secret.Data[runtimeProfileKey(profileRef)]
	if cluster.Spec.FixedPVC() {
		if persistent == nil || !secret.Immutable || len(secret.Data["RHIZA_PVC_PEER_TOKEN"]) < 32 {
			return empty, fmt.Errorf("persistent voters require namespaced initialization and an immutable Secret")
		}
		*persistent = cluster
		return decodePVCProfile(data, profileRef.Name)
	}
	profile, err := DecodeV1Alpha2RuntimeProfile(bytes.NewReader(data))
	if err != nil {
		return empty, fmt.Errorf("cluster runtime profile Secret identity or contents mismatch")
	}
	if profile.ProfileSecretName == "" {
		profile.ProfileSecretName = profileRef.Name
	}
	if profile.ApplicationProtocol == "" {
		profile.ApplicationProtocol = cluster.Spec.ApplicationProtocol
	}
	if profile.ProfileSecretName != profileRef.Name || profile.ApplicationProtocol != cluster.Spec.ApplicationProtocol {
		return empty, fmt.Errorf("cluster runtime profile Secret identity or contents mismatch")
	}
	return profile, nil
}

// RunV1Alpha2NamespacedInitialization uses one control namespace/leader Lease
// while reconciling each cluster with that cluster's own Secret and client scope.
func RunV1Alpha2NamespacedInitialization(ctx context.Context, kube *Kubernetes, interval time.Duration, namespaces []string) error {
	if kube == nil {
		return fmt.Errorf("invalid initializer client")
	}
	validated, err := ParseV1Alpha2WatchNamespaces(strings.Join(namespaces, ","), kube.Namespace)
	if err != nil {
		return err
	}
	return runV1Alpha2Initialization(ctx, kube, interval, func() error {
		return initializeV1Alpha2Namespaces(ctx, kube, validated)
	})
}

func initializeV1Alpha2Namespaces(ctx context.Context, kube *Kubernetes, namespaces []string) error {
	var failures []error
	for _, namespace := range namespaces {
		listing := *kube
		listing.Namespace = namespace
		if namespace == "*" {
			listing.Namespace = ""
		}
		err := initializeV1Alpha2ListWith(ctx, &listing, func(ref V1Alpha2ClusterRef) error {
			scoped := *kube
			scoped.Namespace = ref.Namespace
			var persistent V1Alpha2Cluster
			profile, err := loadClusterProfile(ctx, &scoped, ref, &persistent)
			if err != nil {
				return err
			}
			if persistent.Spec.FixedPVC() {
				return reconcilePVC(ctx, &scoped, ref, persistent, profile)
			}
			return reconcileV1Alpha2ManagedCluster(ctx, &scoped, ref, profile)
		})
		if err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}
