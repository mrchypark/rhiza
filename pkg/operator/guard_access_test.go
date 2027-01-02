package operator

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestGuardAccessBeforeSeal(t *testing.T) {
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: guardTargetPrefix + "test", UID: "target"}
	profile := testGuardProfile()
	pin := guardPinName(ref)
	handoff := guardHandoffName(ref)
	for _, tc := range []struct {
		name, deny   string
		host, ok     bool
		disablePDB   bool
	}{
		{"operator complete", "", false, true, false},
		{"operator no create", "configmaps/create/", false, false, false},
		{"operator pin only", "configmaps/get/" + handoff, false, false, false},
		{"operator handoff occupied", handoff, false, false, false},
		{"operator handoff unavailable", "handoff-unavailable", false, false, false},
		{"operator cannot route", "services/update/public-sql", false, false, false},
		{"operator no pdb create", "poddisruptionbudgets/create/", false, false, false},
		{"operator no pdb get", "poddisruptionbudgets/get/candidate-pdb", false, false, false},
		{"operator pdb disabled skips pdb create", "poddisruptionbudgets/create/", false, true, true},
		{"operator pdb disabled skips pdb get", "poddisruptionbudgets/get/candidate-pdb", false, true, true},
		{"operator review unavailable", "unavailable", false, false, false},
		{"operator uncertain", "uncertain", false, false, false},
		{"operator pin occupied", pin, false, false, false},
		{"host complete", "", true, true, false},
		{"host cannot read", "configmaps/get/" + pin, true, false, false},
		{"host cannot read SQL secret", "secrets/get/sql-only", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token := "operator"
			if tc.host {
				token = "host"
			}
			tokenPath := filepath.Join(t.TempDir(), "token")
			if err := os.WriteFile(tokenPath, []byte(token), 0600); err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+token {
					t.Error("reviewed wrong principal")
				}
				const cm = "/api/v1/namespaces/ns/configmaps/"
				if !tc.host && r.Method == http.MethodGet && (r.URL.Path == cm+pin || r.URL.Path == cm+handoff) {
					if r.URL.Path == cm+handoff && tc.deny == "handoff-unavailable" {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					if r.URL.Path == cm+tc.deny {
						_ = json.NewEncoder(w).Encode(object{})
						return
					}
					http.NotFound(w, r)
					return
				}
				if r.Method != http.MethodPost || r.URL.Path != guardAccessReviewPath || tc.deny == "unavailable" {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				var req object
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
					return
				}
				attrs := asObject(nested(req, "spec", "resourceAttributes"))
				key := str(attrs["resource"]) + "/" + str(attrs["verb"]) + "/" + str(attrs["name"])
				if tc.disablePDB && str(attrs["resource"]) == "poddisruptionbudgets" {
					t.Errorf("unexpected PDB SSAR when podDisruptionBudget.enabled=false: %s", key)
				}
				if attrs["namespace"] != ref.Namespace || tc.host && key != "configmaps/get/"+pin && key != "secrets/get/sql-only" {
					t.Errorf("wrong scope: %s", key)
				}
				req["status"] = object{"allowed": key != tc.deny}
				if tc.deny == "uncertain" {
					req["status"] = object{"allowed": true, "evaluationError": "unresolved authorizer"}
				}
				_ = json.NewEncoder(w).Encode(req)
			}))
			defer srv.Close()
			k := &Kubernetes{Namespace: ref.Namespace, BaseURL: srv.URL, Client: srv.Client(), TokenFile: tokenPath}
			var err error
			if tc.host {
				err = VerifyGuardHostAccess(t.Context(), k, ref, "sql-only")
			} else {
				targetStage := guardStage{Target: V1Alpha2BeforeAckTarget{Ref: ref}, Deployment: "candidate"}
				if tc.disablePDB {
					disabled := false
					targetStage.Spec.PodDisruptionBudget = &V1Alpha2PodDisruptionBudgetSpec{Enabled: &disabled}
				}
				g := guardWriters{kube: k, profile: profile, target: targetStage}
				err = g.verifyActivationAccess(t.Context())
			}
			if (err == nil) != tc.ok {
				t.Fatalf("allowed=%v error=%v", tc.ok, err)
			}
		})
	}
}

func TestGuardPinReviewOnlyForStagedHost(t *testing.T) {
	p := testGuardProfile()
	for _, name := range []string{"source", guardTargetPrefix + "staged"} {
		ref := V1Alpha2ClusterRef{Namespace: "ns", Name: name, UID: "uid"}
		pod, err := V1Alpha2ManagedSQLPodSpec(ref, p, []V1Alpha2Container{{Name: "app", Image: p.WriterImage}})
		if err != nil {
			t.Fatal(err)
		}
		args := pod["initContainers"].([]map[string]any)[0]["args"].([]string)
		if slices.Contains(args, "--verify-guard-pin-access") != (name != "source") {
			t.Fatalf("guard pin preflight: %s", name)
		}
	}
}
