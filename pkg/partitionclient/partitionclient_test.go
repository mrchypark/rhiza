package partitionclient

import (
	"context"
	"encoding/json"
	"errors"
	"os/exec"
	"strings"
	"testing"
)

type stubServiceGetter struct {
	payload map[string]any
	err     error
}

func (s stubServiceGetter) Get(_ context.Context, _ string, out any) error {
	if s.err != nil {
		return s.err
	}
	b, err := json.Marshal(s.payload)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, out)
}

func TestNewLearnerAndNativeKey(t *testing.T) {
	if _, err := NewLearner("A", "items", nil); err == nil {
		t.Fatal("expected error for nil source")
	}
	k, err := NativeKey("tenant-a", "user-1")
	if err != nil || !strings.HasPrefix(k, "rhiza:kv1:") {
		t.Fatalf("NativeKey = (%q, %v), want rhiza:kv1: prefix", k, err)
	}
}

func TestNewGuardedLearnerValidation(t *testing.T) {
	_, err := NewGuardedLearner("A", "items", GuardConfig{
		Kubernetes: stubServiceGetter{},
		Namespace:  "default",
		Endpoint:   "http://rhiza-sql:8080/partition",
		Token:      "tok",
		ServiceUID: "svc-1",
		SourceUID:  "src-1",
		Durability: "async",
	})
	if err == nil {
		t.Fatal("expected async consent error")
	}
	_, err = NewGuardedLearner("A", "items", GuardConfig{
		Kubernetes: stubServiceGetter{err: errors.New("boom")},
		Namespace:  "BAD_NS",
		Endpoint:   "http://rhiza-sql:8080/partition",
		Token:      "tok",
		ServiceUID: "svc-1",
		SourceUID:  "src-1",
	})
	if err == nil {
		t.Fatal("expected invalid namespace error")
	}
}

func TestPartitionClientExcludesCloudAndOperatorDeps(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", ".").Output()
	if err != nil {
		t.Fatalf("go list -deps: %v", err)
	}
	forbidden := []string{
		"internal/objstore",
		"pkg/operator",
		"pkg/managedsql",
		"pkg/node",
		"aws-sdk-go-v2",
		"cloud.google.com/go",
		"azure-sdk-for-go",
		"google.golang.org/grpc",
		"apache/arrow-go",
	}
	deps := string(out)
	for _, f := range forbidden {
		if strings.Contains(deps, f) {
			t.Fatalf("pkg/partitionclient unexpectedly depends on %q", f)
		}
	}
}
