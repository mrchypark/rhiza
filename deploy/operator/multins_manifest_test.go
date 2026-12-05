package operator_test

import (
	"bytes"
	"io"
	"os"
	"slices"
	"testing"

	"gopkg.in/yaml.v3"
)

func multiNamespaceDocuments(t *testing.T, name string) []map[string]any {
	t.Helper()
	b, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	decoder := yaml.NewDecoder(bytes.NewReader(b))
	var docs []map[string]any
	for {
		var doc map[string]any
		if err := decoder.Decode(&doc); err == io.EOF {
			return docs
		} else if err != nil {
			t.Fatal(err)
		}
		docs = append(docs, doc)
	}
}

func multiNamespaceRuleGrants(rule map[string]any, resource, verb string) bool {
	resources, _ := rule["resources"].([]any)
	verbs, _ := rule["verbs"].([]any)
	return slices.Contains(resources, any(resource)) && slices.Contains(verbs, any(verb))
}

func TestClusterCRDRuntimeProfileRef(t *testing.T) {
	crd := multiNamespaceDocuments(t, "cluster-crd.yaml")[0]
	version := crd["spec"].(map[string]any)["versions"].([]any)[0].(map[string]any)
	schema := version["schema"].(map[string]any)["openAPIV3Schema"].(map[string]any)
	spec := schema["properties"].(map[string]any)["spec"].(map[string]any)
	ref := spec["properties"].(map[string]any)["runtimeProfileRef"].(map[string]any)
	if !slices.Equal(ref["required"].([]any), []any{"name"}) {
		t.Fatal("runtime profile must require a Secret name")
	}
	props := ref["properties"].(map[string]any)
	if len(props) != 2 || props["namespace"] != nil || props["key"].(map[string]any)["default"] != "runtime.json" {
		t.Fatal("runtime profile must be a same-namespace name/key reference")
	}
	found := false
	for _, raw := range spec["x-kubernetes-validations"].([]any) {
		rule := raw.(map[string]any)
		found = found || rule["message"] == "runtimeProfileRef is creation-only and immutable"
	}
	if !found {
		t.Fatal("runtime profile reference must be immutable")
	}
}

func TestMultiNamespaceRBACScopes(t *testing.T) {
	target := multiNamespaceDocuments(t, "../operator-managed/watch-rbac.yaml")
	if len(target) != 1 || target[0]["kind"] != "ClusterRole" {
		t.Fatal("target permissions must define a role without granting it")
	}
	secretGet := false
	for _, raw := range target[0]["rules"].([]any) {
		rule := raw.(map[string]any)
		secretGet = secretGet || multiNamespaceRuleGrants(rule, "secrets", "get")
		if multiNamespaceRuleGrants(rule, "secrets", "list") || multiNamespaceRuleGrants(rule, "secrets", "watch") || multiNamespaceRuleGrants(rule, "secrets", "create") || multiNamespaceRuleGrants(rule, "secrets", "delete") || multiNamespaceRuleGrants(rule, "leases", "create") {
			t.Fatal("target role must not enumerate Secrets or create target-namespace leases")
		}
	}
	if !secretGet {
		t.Fatal("operator needs selected Secret reads")
	}
	for _, doc := range multiNamespaceDocuments(t, "../operator-managed/target-namespace.example.yaml") {
		if doc["kind"] == "ClusterRoleBinding" {
			t.Fatal("selected namespace example must not grant all-namespace access")
		}
		if doc["kind"] != "Role" {
			continue
		}
		for _, raw := range doc["rules"].([]any) {
			rule := raw.(map[string]any)
			if slices.Contains(rule["resources"].([]any), any("secrets")) || multiNamespaceRuleGrants(rule, "rhizaclusters", "update") {
				t.Fatal("Host must not read Secrets or update a main CR")
			}
			if multiNamespaceRuleGrants(rule, "rhizaclusters/status", "update") && !slices.Equal(rule["resourceNames"].([]any), []any{"database"}) {
				t.Fatal("target example status permission must bind the installed CR name")
			}
		}
	}
	all := multiNamespaceDocuments(t, "../operator-managed/watch-all.example.yaml")
	if len(all) != 1 || all[0]["kind"] != "ClusterRoleBinding" {
		t.Fatal("all-namespace grant must remain an explicit separate installation")
	}
}
