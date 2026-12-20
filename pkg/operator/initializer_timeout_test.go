package operator

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestInitializeV1Alpha2ListWithContextBoundsStalledCluster(t *testing.T) {
	prevTimeout := v1alpha2ClusterReconcileTimeout
	v1alpha2ClusterReconcileTimeout = 50 * time.Millisecond
	defer func() { v1alpha2ClusterReconcileTimeout = prevTimeout }()

	prevLog := log.Writer()
	var buf bytes.Buffer
	log.SetOutput(&buf)
	defer log.SetOutput(prevLog)

	stalled := namespacedProfileCluster(t, "default", "11111111-1111-1111-1111-111111111111", "")
	stalled["metadata"].(map[string]any)["name"] = "stalled"
	healthy := namespacedProfileCluster(t, "default", "22222222-2222-2222-2222-222222222222", "")
	healthy["metadata"].(map[string]any)["name"] = "healthy"
	items := []map[string]any{stalled, healthy}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"apiVersion": V1Alpha2APIVersion,
			"kind":       "RhizaClusterList",
			"metadata":   map[string]any{"resourceVersion": "20"},
			"items":      items,
		})
	}))
	defer server.Close()

	kube := profileTestKube(t, server, "default")

	var seen []string
	err := initializeV1Alpha2ListWithContext(context.Background(), kube, func(ctx context.Context, ref V1Alpha2ClusterRef) error {
		seen = append(seen, ref.Name)
		if ref.Name == "stalled" {
			<-ctx.Done()
			return ctx.Err()
		}
		if _, ok := ctx.Deadline(); !ok {
			t.Fatalf("cluster %s missing per-reconcile deadline", ref.Name)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("initializeV1Alpha2ListWithContext returned unexpected error: %v", err)
	}
	if len(seen) != 2 || seen[0] != "stalled" || seen[1] != "healthy" {
		t.Fatalf("expected [stalled healthy], got %v", seen)
	}
	if !strings.Contains(buf.String(), "initializer cluster default/stalled timed out after") {
		t.Fatalf("expected timeout log line, got %q", buf.String())
	}
}
