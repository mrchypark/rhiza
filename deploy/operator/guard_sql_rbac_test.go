package operator_test

import (
	"io"
	"os"
	"reflect"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestGuardHostSQLSecretRBACIsNameScoped(t *testing.T) {
	f, err := os.Open("guard-only-rbac.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	d := yaml.NewDecoder(f)
	found := false
	for {
		var doc struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Name string `yaml:"name"`
			} `yaml:"metadata"`
			Rules []struct {
				Resources     []string `yaml:"resources"`
				ResourceNames []string `yaml:"resourceNames"`
				Verbs         []string `yaml:"verbs"`
			} `yaml:"rules"`
		}
		if err := d.Decode(&doc); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if doc.Kind != "Role" || doc.Metadata.Name != "rhiza-guard-pin-reader" {
			continue
		}
		for _, rule := range doc.Rules {
			if !reflect.DeepEqual(rule.Resources, []string{"secrets"}) {
				continue
			}
			if found || !reflect.DeepEqual(rule.ResourceNames, []string{"rhiza-sql-client-credential"}) || !reflect.DeepEqual(rule.Verbs, []string{"get"}) {
				t.Fatalf("unscoped Secret rule: %+v", rule)
			}
			found = true
		}
	}
	if !found {
		t.Fatal("missing named SQL Secret get grant")
	}
}

func TestGuardControllerPodBoundTokenRBACIsNameScoped(t *testing.T) {
	f, err := os.Open("guard-only-rbac.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	d := yaml.NewDecoder(f)
	found := false
	for {
		var doc struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Name string `yaml:"name"`
			} `yaml:"metadata"`
			Rules []struct {
				Resources     []string `yaml:"resources"`
				ResourceNames []string `yaml:"resourceNames"`
				Verbs         []string `yaml:"verbs"`
			} `yaml:"rules"`
		}
		if err := d.Decode(&doc); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if doc.Kind != "Role" || doc.Metadata.Name != "rhiza-guard-controller" {
			continue
		}
		for _, rule := range doc.Rules {
			if !reflect.DeepEqual(rule.Resources, []string{"serviceaccounts/token"}) {
				continue
			}
			if found || !reflect.DeepEqual(rule.ResourceNames, []string{"rhiza-managed-host"}) || !reflect.DeepEqual(rule.Verbs, []string{"create"}) {
				t.Fatalf("unscoped TokenRequest rule: %+v", rule)
			}
			found = true
		}
	}
	if !found {
		t.Fatal("missing name-scoped target TokenRequest grant")
	}
}
