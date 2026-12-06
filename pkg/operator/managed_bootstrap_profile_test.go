package operator

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"gopkg.in/yaml.v3"
)

// This checks the shipped schema, not fakeStatus or a running API server.
func TestManagedBootstrapCRDDurabilitySchema(t *testing.T) {
	type schema struct {
		Type        string
		Enum        []string
		Required    []string
		Properties  map[string]schema
		MinItems    int `yaml:"minItems"`
		MaxItems    int `yaml:"maxItems"`
		Validations []struct {
			Rule string
		} `yaml:"x-kubernetes-validations"`
	}
	var document struct {
		Spec struct {
			Versions []struct {
				Name   string
				Schema struct {
					Root schema `yaml:"openAPIV3Schema"`
				}
			}
		}
	}
	raw, err := os.ReadFile("../../deploy/operator/cluster-crd.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	var status schema
	versions := 0
	for _, version := range document.Spec.Versions {
		if version.Name == "v1alpha2" {
			status = version.Schema.Root.Properties["status"]
			versions++
		}
	}
	if versions != 1 {
		t.Fatalf("expected one v1alpha2 schema, got %d", versions)
	}
	plan := status.Properties["bootstrapPlan"]
	durability := plan.Properties["durability"]
	if durability.Type != "string" {
		t.Fatalf("durability type changed: %q", durability.Type)
	}
	for _, test := range []struct {
		value any
		allow bool
	}{
		{"before-ack", true}, {"async", true}, {"", false},
		{"unknown", false}, {"Async", false}, {nil, false}, {1, false},
	} {
		t.Run(fmt.Sprint(test.value), func(t *testing.T) {
			value, isString := test.value.(string)
			allowed := isString && slices.Contains(durability.Enum, value)
			if allowed != test.allow {
				t.Fatalf("parsed CRD durability enum=%v accepts %v: got %t want %t", durability.Enum, test.value, allowed, test.allow)
			}
		})
	}
	if !slices.Equal(durability.Enum, []string{"before-ack", "async"}) {
		t.Errorf("unexpected durability enum: %v", durability.Enum)
	}
	if plan.Type != "object" || !slices.Equal(plan.Required, []string{"clusterID", "members", "physicalBinding", "evidenceFormat", "durability", "reconfiguration"}) {
		t.Fatalf("bootstrap plan required fields changed: %v", plan.Required)
	}
	members := plan.Properties["members"]
	if members.Type != "array" || members.MinItems != 3 || members.MaxItems != 64 || plan.Properties["reconfiguration"].Type != "boolean" {
		t.Fatal("bootstrap membership bounds or reconfiguration type changed")
	}
	const immutable = `!has(oldSelf.bootstrapPlan) || (has(self.bootstrapPlan) && self.bootstrapPlan == oldSelf.bootstrapPlan)`
	const bound = `!has(self.bootstrapPlan) || (has(self.genesis) && has(self.authority) && has(self.applicationInit))`
	for _, want := range []string{immutable, bound} {
		if !slices.ContainsFunc(status.Validations, func(rule struct{ Rule string }) bool { return rule.Rule == want }) {
			t.Fatalf("bootstrap plan validation removed: %s", want)
		}
	}
}

func phase9ClusterWithProtocol(protocol string) string {
	const marker = `,"applicationProtocol":"rhiza-managed-request-append-only/v1"`
	if protocol == "" {
		return strings.Replace(phase8Cluster, marker, "", 1)
	}
	return strings.Replace(phase8Cluster, marker, `,"applicationProtocol":"`+protocol+`"`, 1)
}

func TestManagedProfileCRDEnumRetiresExperimentalProtocols(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/operator/cluster-crd.yaml")
	if err != nil {
		t.Fatal(err)
	}
	const enum = "enum: [rhiza-managed-request-append-only/v1, rhiza-managed-request-graph-append-only/v1]"
	if strings.Count(string(raw), enum) != 2 {
		t.Fatal("cluster and assigned-plan protocol enums must advertise only final append-only execution profiles")
	}
	for _, retired := range []string{types.ManagedApplicationProtocolSQLKV, "rhiza-managed-request/v1", "rhiza-managed-request-graph/v1"} {
		if strings.Contains(string(raw), retired) {
			t.Fatalf("CRD still advertises retired experimental protocol %q", retired)
		}
	}
}

func phase9GraphRuntimeProfile() V1Alpha2RuntimeProfile {
	profile := phase9RuntimeProfile()
	profile.ApplicationProtocol = sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol
	profile.EvidenceFormat = sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol
	return profile
}

func TestManagedBootstrapKnownProfilesCreateOnce(t *testing.T) {
	for _, profile := range []V1Alpha2RuntimeProfile{phase9RuntimeProfile(), phase9GraphRuntimeProfile()} {
		t.Run(profile.EvidenceFormat, func(t *testing.T) {
			s, kube := phase9Setup(t, phase9ClusterWithProtocol(profile.ApplicationProtocol), profile)
			first, err := ReconcileV1Alpha2ManagedInitialization(t.Context(), kube, phase2Ref, profile)
			if err != nil {
				t.Fatal(err)
			}
			plan, err := first.BootstrapPlan()
			if err != nil || len(plan.Members) != 3 || plan.EvidenceFormat != profile.EvidenceFormat || first.Authority().Generation != 0 || first.Authority().Binding.DeploymentUID != "deployment" || s.posts != 1 || s.puts != 1 {
				t.Fatalf("normal genesis failed: plan=%+v err=%v posts=%d puts=%d", plan, err, s.posts, s.puts)
			}
			var cluster struct {
				Status struct {
					ApplicationInit V1Alpha2ApplicationInitAssignment
				}
			}
			if err := json.Unmarshal([]byte(s.cluster), &cluster); err != nil || cluster.Status.ApplicationInit.Plan.ApplicationProtocol != profile.ApplicationProtocol {
				t.Fatalf("explicit protocol not preserved: %v", err)
			}
			if _, err := ReconcileV1Alpha2ManagedInitialization(t.Context(), kube, phase2Ref, profile); err != nil || s.posts != 1 || s.puts != 1 {
				t.Fatalf("repeat changed genesis: %v posts=%d puts=%d", err, s.posts, s.puts)
			}
		})
	}
}

func TestManagedBootstrapProfileInstalledMismatchBeforeWrites(t *testing.T) {
	for _, test := range []struct {
		name string
		live string
		edit func(*V1Alpha2RuntimeProfile)
	}{
		{"legacy live mixed installed", "", func(*V1Alpha2RuntimeProfile) {}},
		{"mixed live legacy installed", types.ManagedApplicationProtocolSQLKV, func(p *V1Alpha2RuntimeProfile) { *p = phase9RuntimeProfile() }},
		{"retired request protocol", sqlpolicy.ManagedRequestApplicationProtocol, func(p *V1Alpha2RuntimeProfile) {
			p.ApplicationProtocol, p.EvidenceFormat = sqlpolicy.ManagedRequestApplicationProtocol, sqlpolicy.ManagedRequestApplicationProtocol
		}},
		{"retired graph protocol", sqlpolicy.ManagedGraphRequestApplicationProtocol, func(p *V1Alpha2RuntimeProfile) {
			p.ApplicationProtocol, p.EvidenceFormat = sqlpolicy.ManagedGraphRequestApplicationProtocol, sqlpolicy.ManagedGraphRequestApplicationProtocol
		}},
		{"unknown protocol", "unknown/v1", func(p *V1Alpha2RuntimeProfile) { p.ApplicationProtocol = "unknown/v1" }},
		{"wrong evidence", sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol, func(p *V1Alpha2RuntimeProfile) { p.EvidenceFormat = V1Alpha2ManagedSQLEvidenceFormat }},
		{"missing image", sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol, func(p *V1Alpha2RuntimeProfile) { p.InitImage = "" }},
		{"local storage", sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol, func(p *V1Alpha2RuntimeProfile) { p.Storage.ObjStoreDir = "local" }},
		{"invalid Secret", sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol, func(p *V1Alpha2RuntimeProfile) { p.ProfileSecretName = "invalid/name" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			profile := phase9GraphRuntimeProfile()
			test.edit(&profile)
			s, kube := phase9Setup(t, phase9ClusterWithProtocol(test.live), profile)
			if _, err := ReconcileV1Alpha2ManagedInitialization(t.Context(), kube, phase2Ref, profile); err == nil || s.posts != 0 || s.puts != 0 {
				t.Fatalf("invalid profile wrote: err=%v posts=%d puts=%d", err, s.posts, s.puts)
			}
		})
	}
	profile := phase9GraphRuntimeProfile()
	s, kube := phase9Setup(t, phase9ClusterWithProtocol(profile.ApplicationProtocol), profile)
	s.runtimeProfile.InitImage = "different:v1"
	if _, err := ReconcileV1Alpha2ManagedInitialization(t.Context(), kube, phase2Ref, profile); err == nil || s.posts != 0 || s.puts != 0 {
		t.Fatalf("different installed Secret wrote: %v posts=%d puts=%d", err, s.posts, s.puts)
	}
	b, err := json.Marshal(V1Alpha2RuntimeProfile{})
	if err != nil || strings.Contains(string(b), "ApplicationProtocol") {
		t.Fatalf("legacy profile serialization changed: %s %v", b, err)
	}
}
