package operator

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"
)

const guardAccessReviewPath = "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews"

// A successful review is a point-in-time check, never an authorization token.
// GET and UPDATE may be name-restricted; CREATE is checked on the collection.
func guardAccess(ctx context.Context, k *Kubernetes, group, resource, verb, name string) error {
	if k == nil || !validNamespace(k.Namespace) {
		return fmt.Errorf("missing guard access review namespace")
	}
	attrs := object{"namespace": k.Namespace, "group": group, "version": "v1", "resource": resource, "verb": verb}
	if group == "rhiza.mrchypark.dev" {
		attrs["version"] = "v1alpha2"
	}
	if name != "" {
		attrs["name"] = name
	}
	if resource == "rhizaclusters/status" {
		attrs["resource"] = "rhizaclusters"
		attrs["subresource"] = "status"
	}
	review := object{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "spec": object{"resourceAttributes": attrs}}
	var reply struct {
		APIVersion, Kind string
		Status           struct {
			Allowed, Denied bool
			EvaluationError string
		}
	}
	if err := k.Post(ctx, guardAccessReviewPath, review, &reply); err != nil {
		return fmt.Errorf("review %s %s: %w", verb, resource, err)
	}
	if reply.APIVersion != review["apiVersion"] || reply.Kind != review["kind"] || !reply.Status.Allowed || reply.Status.Denied || reply.Status.EvaluationError != "" {
		return fmt.Errorf("guard access not established for %s %s in %s", verb, resource, k.Namespace)
	}
	return nil
}

// VerifyGuardPinAccess runs in the staged host's prepare-identity container
// under the same ServiceAccount as the application, never via impersonation.
func VerifyGuardPinAccess(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef) error {
	if k == nil || k.Namespace != ref.Namespace || ref.UID == "" || !strings.HasPrefix(ref.Name, guardTargetPrefix) {
		return fmt.Errorf("invalid staged host identity")
	}
	return guardAccess(ctx, k, "", "configmaps", "get", guardPinName(ref))
}

// VerifyGuardHostAccess runs under the target Pod's actual ServiceAccount
// before its identity report can participate in a recovery reservation.
func VerifyGuardHostAccess(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, secretName string) error {
	if !validV1Alpha2ProfileSecretName(secretName) {
		return fmt.Errorf("invalid SQL Secret identity")
	}
	if err := VerifyGuardPinAccess(ctx, k, ref); err != nil {
		return err
	}
	return guardAccess(ctx, k, "", "secrets", "get", secretName)
}

func (g *guardWriters) verifyActivationAccess(ctx context.Context) error {
	k, ref := g.kube, g.target.Target.Ref
	if k == nil || !g.profile.HasGuardProfile() || k.Namespace != ref.Namespace || !validNamespace(g.profile.Service) || ref.Name == "" || ref.UID == "" {
		return fmt.Errorf("missing guard access scope")
	}
	pin, handoff := guardPinName(ref), guardHandoffName(ref)
	checks := []struct{ group, resource, verb, name string }{
		{"", "configmaps", "create", ""},
		{"", "configmaps", "get", pin},
		{"", "configmaps", "get", handoff},
		{"", "services", "update", g.profile.Service},
		{"rhiza.mrchypark.dev", "rhizaclusters/status", "update", ref.Name},
	}
	if g.target.Spec.PodDisruptionBudgetEnabled() {
		checks = append(checks,
			struct{ group, resource, verb, name string }{"policy", "poddisruptionbudgets", "create", ""},
			struct{ group, resource, verb, name string }{"policy", "poddisruptionbudgets", "get", g.target.Deployment + "-pdb"},
		)
	}
	for _, item := range checks {
		if err := guardAccess(ctx, k, item.group, item.resource, item.verb, item.name); err != nil {
			return err
		}
	}
	// Both immutable objects must have vacant names before the source is sealed.
	for _, name := range []string{pin, handoff} {
		var cm object
		err := k.Get(ctx, "/api/v1/namespaces/"+k.Namespace+"/configmaps/"+name, &cm)
		if err == nil {
			return fmt.Errorf("recovery ConfigMap %s already exists", name)
		}
		if !apiNotFound(err) {
			return fmt.Errorf("check recovery ConfigMap %s: %w", name, err)
		}
	}
	return nil
}

// Re-establish the exact target writer cohort, then review access using a fresh
// API-server-authenticated, Pod-bound token for each target Pod. The operator's
// own SSAR is not evidence about the target ServiceAccount.
func (g *guardWriters) verifyTargetHostLiveAccess(ctx context.Context) error {
	if g == nil || g.kube == nil || validateGuardProfile(g.profile) != nil {
		return fmt.Errorf("missing target ServiceAccount binding")
	}
	pods, err := g.verifyWriters(ctx, g.target)
	if err != nil {
		return err
	}
	var sa struct {
		APIVersion, Kind string
		Metadata         v1alpha2BootstrapMetadata
	}
	ref := g.target.Target.Ref
	if err := g.kube.Get(ctx, "/api/v1/namespaces/"+ref.Namespace+"/serviceaccounts/"+V1Alpha2ManagedHostServiceAccount, &sa); err != nil || sa.APIVersion != "v1" || sa.Kind != "ServiceAccount" || sa.Metadata.Namespace != ref.Namespace || sa.Metadata.Name != V1Alpha2ManagedHostServiceAccount || sa.Metadata.UID == "" || sa.Metadata.DeletionTimestamp != nil {
		return fmt.Errorf("target ServiceAccount identity unavailable")
	}
	for _, pod := range pods {
		name, uid := str(nested(pod, "metadata", "name")), str(nested(pod, "metadata", "uid"))
		owners := list(nested(pod, "metadata", "ownerReferences"))
		if len(owners) != 1 {
			return fmt.Errorf("target Pod owner unavailable")
		}
		replicaSet := str(asObject(owners[0])["name"])
		if err := reviewBoundGuardHost(ctx, g.kube, ref, g.profile, sa.Metadata.UID, name, uid, replicaSet, g.target.Deployment); err != nil {
			return err
		}
	}
	return nil
}

type guardTokenTransport struct {
	base  http.RoundTripper
	token string
}

func (t guardTokenTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	copyReq := r.Clone(r.Context())
	copyReq.Header = r.Header.Clone()
	copyReq.Header.Set("Authorization", "Bearer "+t.token)
	return t.base.RoundTrip(copyReq)
}

// reviewBoundGuardHost authenticates a new Pod-bound token using the API
// server's SelfSubjectReview before issuing the target principal's SSARs.
func reviewBoundGuardHost(ctx context.Context, k *Kubernetes, ref V1Alpha2ClusterRef, profile V1Alpha2RuntimeProfile, saUID, podName, podUID, replicaSet, deployment string) error {
	invalid := fmt.Errorf("target ServiceAccount authorization unavailable")
	if k == nil || k.Namespace != ref.Namespace || !validNamespace(ref.Namespace) || !validV1Alpha2ProfileSecretName(ref.Name) || !validV1Alpha2ProfileSecretName(podName) || !validV1Alpha2ProfileSecretName(replicaSet) || !validV1Alpha2ProfileSecretName(deployment) || podUID == "" || saUID == "" || validateGuardProfile(profile) != nil {
		return invalid
	}
	var issued struct {
		APIVersion, Kind string
		Status           struct{ Token, ExpirationTimestamp string }
	}
	request := object{"apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest", "spec": object{"expirationSeconds": 600, "boundObjectRef": object{"apiVersion": "v1", "kind": "Pod", "name": podName, "uid": podUID}}}
	path := "/api/v1/namespaces/" + ref.Namespace + "/serviceaccounts/" + V1Alpha2ManagedHostServiceAccount + "/token"
	if err := k.Post(ctx, path, request, &issued); err != nil || issued.APIVersion != "authentication.k8s.io/v1" || issued.Kind != "TokenRequest" || issued.Status.Token == "" {
		return invalid
	}
	expires, err := time.Parse(time.RFC3339, issued.Status.ExpirationTimestamp)
	if err != nil || !expires.After(time.Now()) {
		return invalid
	}
	baseClient := k.Client
	if baseClient == nil {
		baseClient = http.DefaultClient
	}
	client := *baseClient
	base := client.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	client.Transport = guardTokenTransport{base: base, token: issued.Status.Token}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	target := *k
	target.Client = &client
	var identity struct {
		APIVersion, Kind string
		Status           struct {
			UserInfo struct {
				Username, UID string
				Extra         map[string][]string
			}
		}
	}
	selfReview := object{"apiVersion": "authentication.k8s.io/v1", "kind": "SelfSubjectReview"}
	if err := target.Post(ctx, "/apis/authentication.k8s.io/v1/selfsubjectreviews", selfReview, &identity); err != nil || identity.APIVersion != "authentication.k8s.io/v1" || identity.Kind != "SelfSubjectReview" {
		return invalid
	}
	u := identity.Status.UserInfo
	if u.Username != "system:serviceaccount:"+ref.Namespace+":"+V1Alpha2ManagedHostServiceAccount || u.UID != saUID || len(u.Extra["authentication.kubernetes.io/pod-name"]) != 1 || u.Extra["authentication.kubernetes.io/pod-name"][0] != podName || len(u.Extra["authentication.kubernetes.io/pod-uid"]) != 1 || u.Extra["authentication.kubernetes.io/pod-uid"][0] != podUID {
		return invalid
	}
	if err := VerifyGuardPinAccess(ctx, &target, ref); err != nil {
		return err
	}
	// Startup validates Pod/ReplicaSet/Deployment ownership; ordinary managed
	// admission reads the RhizaCluster and updates its status. Include the
	// managed-host Role's list capability used by membership discovery.
	for _, item := range []struct{ group, resource, verb, name string }{
		{"rhiza.mrchypark.dev", "rhizaclusters", "get", ref.Name},
		{"rhiza.mrchypark.dev", "rhizaclusters/status", "get", ref.Name},
		{"rhiza.mrchypark.dev", "rhizaclusters/status", "update", ref.Name},
		{"", "pods", "get", podName},
		{"", "pods", "list", ""},
		{"apps", "replicasets", "get", replicaSet},
		{"apps", "deployments", "get", deployment},
	} {
		if err := guardAccess(ctx, &target, item.group, item.resource, item.verb, item.name); err != nil {
			return err
		}
	}
	return nil
}
