package operator_test

import (
	"slices"
	"testing"
)

// Status writes must stay separate from user intent. In particular, a missing
// status subresource makes even a correctly spelled /scale mapping unsafe.
func TestManagedStatusSubresources(t *testing.T) {
	for _, file := range []string{"cluster-crd.yaml", "crd.yaml"} {
		t.Run(file, func(t *testing.T) {
			spec := multiNamespaceDocuments(t, file)[0]["spec"].(map[string]any)
			version := spec["versions"].([]any)[0].(map[string]any)
			subresources, _ := version["subresources"].(map[string]any)
			if _, ok := subresources["status"].(map[string]any); !ok {
				t.Fatal("missing status subresource")
			}
			schema := version["schema"].(map[string]any)["openAPIV3Schema"].(map[string]any)
			status := schema["properties"].(map[string]any)["status"].(map[string]any)
			if status["type"] != "object" || status["x-kubernetes-preserve-unknown-fields"] != true {
				t.Fatal("status must preserve opaque evidence across updates")
			}
			if file == "crd.yaml" {
				if _, ok := subresources["scale"]; ok {
					t.Fatal("a recovery request must not be scalable")
				}
				return
			}

			// A workload can temporarily have zero Pods. That observation
			// cannot represent a certified zero-voter membership.
			fields := status["properties"].(map[string]any)
			for field, min := range map[string]int{"replicas": 0, "appliedVoterCount": 3} {
				value, _ := fields[field].(map[string]any)
				if value["type"] != "integer" || value["format"] != "int32" || value["minimum"] != min || value["maximum"] != 64 {
					t.Errorf("status.%s must be int32 in [%d,64], got %v", field, min, value)
				}
			}
			selector := fields["selector"].(map[string]any)
			if selector["type"] != "string" {
				t.Fatal("scale selector must be a string")
			}
			const uid = "rhiza.mrchypark.dev/cluster-uid=abc"
			assertPattern(t, selector, uid+",rhiza.mrchypark.dev/generation=0", uid)
		})
	}
}

func TestManagedRolesCannotOverwriteScaleIntent(t *testing.T) {
	for _, file := range []string{"rbac.yaml", "../operator-managed/watch-rbac.yaml", "../operator-managed/target-namespace.example.yaml", "../operator-managed/managed-pvc-rbac.example.yaml"} {
		for _, doc := range multiNamespaceDocuments(t, file) {
			if doc["kind"] != "Role" && doc["kind"] != "ClusterRole" {
				continue
			}
			for _, raw := range doc["rules"].([]any) {
				rule := raw.(map[string]any)
				has := func(key, want string) bool {
					values := rule[key].([]any)
					return slices.Contains(values, any("*")) || slices.Contains(values, any(want))
				}
				if !has("apiGroups", "rhiza.mrchypark.dev") || !(has("resources", "rhizaclusters") || has("resources", "rhizaclusters/scale") || has("resources", "*/scale")) {
					continue
				}
				if has("verbs", "update") || has("verbs", "patch") {
					t.Errorf("%s: operator and host must not change the requested cluster size: %v", file, rule)
				}
			}
		}
	}
}
