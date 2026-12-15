package operator

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

type boundGateChecks struct {
	testBeforeAckGuards
	review func(context.Context) error
}

func (g boundGateChecks) verifyActivationAccess(context.Context) error         { return nil }
func (g boundGateChecks) verifyTargetHostLiveAccess(ctx context.Context) error { return g.review(ctx) }

func TestBoundGuardHostReviewsLiveTargetIdentity(t *testing.T) {
	allowed, indeterminate, wrongUID, wrongSA, wrongSAUID, denyAnchor, badToken := true, false, false, false, false, false, false
	deniedReview := ""
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/namespaces/ns/serviceaccounts/rhiza-managed-host/token":
			if r.Header.Get("Authorization") != "Bearer operator-token" {
				t.Error("TokenRequest principal changed")
			}
			var req object
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
				return
			}
			if nested(req, "spec", "boundObjectRef", "name") != "target-pod" || nested(req, "spec", "boundObjectRef", "uid") != "target-uid" {
				t.Error("token not bound to exact target Pod")
			}
			token := "target-token"
			if badToken {
				token = "wrong-token"
			}
			_ = json.NewEncoder(w).Encode(object{"apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest", "status": object{"token": token, "expirationTimestamp": time.Now().Add(time.Minute).UTC().Format(time.RFC3339)}})
		case "/apis/authentication.k8s.io/v1/selfsubjectreviews":
			if r.Header.Get("Authorization") != "Bearer target-token" {
				http.Error(w, "unauthorized", 401)
				return
			}
			uid := "target-uid"
			if wrongUID {
				uid = "replaced"
			}
			sa := "system:serviceaccount:ns:rhiza-managed-host"
			if wrongSA {
				sa = "system:serviceaccount:ns:other"
			}
			saUID := "sa-uid"
			if wrongSAUID {
				saUID = "recreated-sa"
			}
			_ = json.NewEncoder(w).Encode(object{"apiVersion": "authentication.k8s.io/v1", "kind": "SelfSubjectReview", "status": object{"userInfo": object{"username": sa, "uid": saUID, "extra": object{"authentication.kubernetes.io/pod-name": []string{"target-pod"}, "authentication.kubernetes.io/pod-uid": []string{uid}}}}})
		case guardAccessReviewPath:
			if r.Header.Get("Authorization") != "Bearer target-token" {
				t.Error("SSAR not performed by target")
				http.Error(w, "unauthorized", 401)
				return
			}
			var req object
			_ = json.NewDecoder(r.Body).Decode(&req)
			attrs := asObject(nested(req, "spec", "resourceAttributes"))
			resource, name, verb, sub := str(attrs["resource"]), str(attrs["name"]), str(attrs["verb"]), str(attrs["subresource"])
			key := resource + "/" + sub + "/" + verb + "/" + name
			permit := attrs["namespace"] == "ns" && (resource == "configmaps" && strings.HasPrefix(name, "rhiza-anchor-") && verb == "get" && !denyAnchor || resource == "secrets" && name == "sql-only" && verb == "get" && allowed || resource == "rhizaclusters" && name == guardTargetPrefix+"one" && ((sub == "" && verb == "get") || (sub == "status" && (verb == "get" || verb == "update"))) || resource == "pods" && (verb == "get" && name == "target-pod" || verb == "list" && name == "") || resource == "replicasets" && verb == "get" && name == "target-rs" || resource == "deployments" && verb == "get" && name == "target-deployment") && key != deniedReview
			status := object{"allowed": permit}
			if indeterminate {
				status["evaluationError"] = "unknown"
			}
			req["status"] = status
			_ = json.NewEncoder(w).Encode(req)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	file := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(file, []byte("operator-token"), 0600); err != nil {
		t.Fatal(err)
	}
	k := &Kubernetes{BaseURL: server.URL, Namespace: "ns", Client: server.Client(), TokenFile: file}
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: guardTargetPrefix + "one", UID: "new-uid"}
	check := func(want bool) {
		t.Helper()
		err := reviewBoundGuardHost(context.Background(), k, ref, testGuardProfile(), "sa-uid", "target-pod", "target-uid", "target-rs", "target-deployment")
		if (err == nil) != want {
			t.Fatalf("allowed=%t err=%v", want, err)
		}
	}
	check(true)
	allowed = false
	check(false)
	// Embedded applications must prove the same Pod-bound pin and runtime
	// permissions but must not depend on access to the reference SQL Secret.
	embedded := testGuardProfile()
	embedded.EmbeddedRuntime = true
	embedded.GuardOnly.SQLSecret = nil
	checkEmbedded := func(want bool) {
		t.Helper()
		err := reviewBoundGuardHost(t.Context(), k, ref, embedded, "sa-uid", "target-pod", "target-uid", "target-rs", "target-deployment")
		if (err == nil) != want {
			t.Fatalf("embedded allowed=%t err=%v", want, err)
		}
	}
	checkEmbedded(true)
	denyAnchor = true
	checkEmbedded(false)
	denyAnchor = false
	deniedReview = "pods//get/target-pod"
	checkEmbedded(false)
	deniedReview = ""
	allowed = true
	wrongUID = true
	check(false)
	wrongUID = false
	wrongSA = true
	check(false)
	wrongSA = false
	wrongSAUID = true
	check(false)
	wrongSAUID = false
	denyAnchor = true
	check(false)
	denyAnchor = false
	for _, key := range []string{"rhizaclusters//get/" + ref.Name, "rhizaclusters/status/get/" + ref.Name, "rhizaclusters/status/update/" + ref.Name, "pods//get/target-pod", "pods//list/", "replicasets//get/target-rs", "deployments//get/target-deployment"} {
		deniedReview = key
		check(false)
	}
	deniedReview = ""
	indeterminate = true
	check(false)
	indeterminate = false
	badToken = true
	check(false)
	badToken = false

	// The target passed its init-time review, then Secret permission is
	// revoked. The same target-authenticated check must block the actual seal.
	check(true)
	deniedReview = "rhizaclusters/status/update/" + ref.Name
	store, source, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
	a, err := LoadV1Alpha2Admission(t.Context(), store, source)
	if err != nil {
		t.Fatal(err)
	}
	target := stagedBeforeAckTarget(t, a.status)
	target.Ref.Name = ref.Name
	old := target.Assignment
	target.Assignment, err = NewV1Alpha2ApplicationInitPlan(target.Ref, "logical", old.DeploymentUID, old.AssignmentID, old.PhysicalBinding, old.BootstrapPlanDigest, old.EvidenceFormat)
	if err != nil {
		t.Fatal(err)
	}
	target.Assignment.ApplicationProtocol = old.ApplicationProtocol
	service := incidentService(source.UID, object{guardManual: source.UID})
	control := incidentClient(t, func(w http.ResponseWriter, r *http.Request) { _ = json.NewEncoder(w).Encode(service) })
	gateCalls := 0
	checks := boundGateChecks{testBeforeAckGuards: func(context.Context, V1Alpha2GuardScope) error { return nil }, review: func(ctx context.Context) error {
		gateCalls++
		return reviewBoundGuardHost(ctx, k, ref, testGuardProfile(), "sa-uid", "target-pod", "target-uid", "target-rs", "target-deployment")
	}}
	g := &guardIntent{version: GuardOnlyVersion, kube: control, path: incidentPath, sourceSpec: a.status.object["spec"], sourceAuthority: a.Authority(), guardChecks: checks}
	if err := g.bind(service, source, nil); err != nil {
		t.Fatal(err)
	}
	req := V1Alpha2BeforeAckRequest{Source: source, SourcePrefix: prefix, RequestID: g.requestID(source), Target: target, Guards: g}
	if _, err := ExecuteV1Alpha2BeforeAckRecovery(t.Context(), store, bucket, req); err == nil || gateCalls != 1 || !strings.Contains(err.Error(), "rhizaclusters") {
		t.Fatalf("revoked target status permission not checked: calls=%d err=%v", gateCalls, err)
	}
	archive, err := recovery.NewAppendOnlyManager(bucket, prefix, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if err := archive.CheckUnsealed(t.Context()); err != nil {
		t.Fatalf("source sealed: %v", err)
	}
}
