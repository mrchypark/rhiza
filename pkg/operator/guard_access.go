package operator

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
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

func (g *guardWriters) verifyActivationAccess(ctx context.Context) error {
	k, ref := g.kube, g.target.Target.Ref
	if k == nil || g.profile.GuardOnly == nil || k.Namespace != ref.Namespace || !validNamespace(g.profile.GuardOnly.Service) || ref.Name == "" || ref.UID == "" {
		return fmt.Errorf("missing guard access scope")
	}
	pin := guardPinName(ref)
	for _, item := range []struct{ group, resource, verb, name string }{
		{"", "configmaps", "create", ""},
		{"", "configmaps", "get", pin},
		{"", "services", "update", g.profile.GuardOnly.Service},
		{"rhiza.mrchypark.dev", "rhizaclusters/status", "update", ref.Name},
		{"policy", "poddisruptionbudgets", "create", ""},
		{"policy", "poddisruptionbudgets", "get", g.target.Deployment + "-pdb"},
	} {
		if err := guardAccess(ctx, k, item.group, item.resource, item.verb, item.name); err != nil {
			return err
		}
	}
	// Even the right permissions cannot overwrite a pre-existing immutable pin.
	var cm object
	err := k.Get(ctx, "/api/v1/namespaces/"+k.Namespace+"/configmaps/"+pin, &cm)
	var api *APIError
	if errors.As(err, &api) && api.StatusCode == http.StatusNotFound {
		return nil
	}
	return fmt.Errorf("could not establish empty recovery pin name")
}
