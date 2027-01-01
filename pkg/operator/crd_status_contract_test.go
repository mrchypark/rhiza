package operator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestOperatorCRDsMatchExactly(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "operator", "cluster-crd.yaml"))
	if err != nil {
		t.Fatalf("read deploy/operator/cluster-crd.yaml: %v", err)
	}
	helm, err := os.ReadFile(filepath.Join("..", "..", "deploy", "helm", "rhiza-operator", "crds", "cluster-crd.yaml"))
	if err != nil {
		t.Fatalf("read helm cluster-crd.yaml: %v", err)
	}
	if !bytes.Equal(raw, helm) {
		t.Fatal("deploy/operator/cluster-crd.yaml and deploy/helm/rhiza-operator/crds/cluster-crd.yaml differ")
	}
}

func crdRequiredList(t *testing.T, crdText, sectionMarker string) []string {
	t.Helper()
	idx := strings.Index(crdText, sectionMarker)
	if idx < 0 {
		t.Fatalf("section %q not found in cluster-crd.yaml", sectionMarker)
	}
	rest := crdText[idx:]
	reqIdx := strings.Index(rest, "required: [")
	if reqIdx < 0 {
		t.Fatalf("required list not found after %q", sectionMarker)
	}
	line := rest[reqIdx+len("required: ["):]
	end := strings.IndexByte(line, ']')
	if end < 0 {
		t.Fatalf("unterminated required list after %q", sectionMarker)
	}
	var keys []string
	for _, part := range strings.Split(line[:end], ",") {
		k := strings.TrimSpace(part)
		if k != "" {
			keys = append(keys, k)
		}
	}
	return keys
}

func assertJSONHasRequiredKeys(t *testing.T, name string, value any, required []string) {
	t.Helper()
	b, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal %s: %v", name, err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("unmarshal %s: %v", name, err)
	}
	for _, key := range required {
		if _, ok := m[key]; !ok {
			t.Errorf("%s JSON is missing CRD-required key %q (got %s)", name, key, string(b))
		}
	}
}

func TestCRDStatusRequiredFieldsMatchGoStructs(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "deploy", "operator", "cluster-crd.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	crd := string(data)
	now := time.Now().UTC()

	cases := []struct {
		name   string
		marker string
		value  any
	}{
		{
			name:   "guardCompletion",
			marker: "recoveryHistory:",
			value: guardCompletion{
				SourceUID:   "src",
				TargetUID:   "dst",
				OperationID: "op",
				Anchor:      strings.Repeat("a", 64),
				CompletedAt: now,
			},
		},
		{
			name:   "V1Alpha2ReplicaStep",
			marker: "replicaStep:",
			value: V1Alpha2ReplicaStep{
				Generation:                1,
				DeploymentUID:             "dep",
				DeploymentResourceVersion: "1",
				ConfigID:                  1,
				From:                      3,
				To:                        4,
				ExpiresAt:                 now,
			},
		},
		{
			name:   "V1Alpha2ReplicaCheck",
			marker: "replicaCheck:",
			value: V1Alpha2ReplicaCheck{
				ID:                        "chk",
				DeploymentResourceVersion: "1",
				ExpiresAt:                 now,
			},
		},
		{
			name:   "V1Alpha2RepairRecord",
			marker: "repair:",
			value: V1Alpha2RepairRecord{
				State: "Closed",
			},
		},
		{
			name:   "V1Alpha2RepairPlan",
			marker: "plan:\n",
			value: V1Alpha2RepairPlan{
				OperationID:         "op",
				ClusterUID:          "uid",
				Generation:          1,
				DeploymentUID:       "dep",
				StorageID:           "st",
				ExpectedConfigID:    1,
				ExpectedAbortSlot:   0,
				OldNodeID:           "old",
				OldWALIdentity:      "wal",
				BootstrapPlanDigest: strings.Repeat("a", 64),
				FinalVoterIDs:       nil,
			},
		},
		{
			name:   "V1Alpha2RepairMember",
			marker: "replacement:\n",
			value: V1Alpha2RepairMember{
				PodName: "pod",
				PodUID:  "uid",
				NodeID:  "node",
				PeerURL: "quic://10.0.0.1:9090",
			},
		},
		{
			name:   "V1Alpha2RepairCompletion",
			marker: "completion:\n",
			value: V1Alpha2RepairCompletion{
				OperationID:      "op",
				PlanDigest:       strings.Repeat("a", 64),
				ExpectedConfigID: 1,
				Kind:             "Terminal",
				ConfigID:         2,
				Slot:             1,
				Hash:             strings.Repeat("b", 64),
			},
		},
		{
			name:   "V1Alpha2RetiredStatus",
			marker: "retired:\n",
			value: V1Alpha2RetiredStatus{
				RetiredAt:         now,
				SuccessorUID:      "successor-uid",
				DeploymentCleaned: false,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := crdRequiredList(t, crd, tc.marker)
			assertJSONHasRequiredKeys(t, tc.name, tc.value, req)
		})
	}
}

type contractRoundTripFunc func(*http.Request) (*http.Response, error)

func (fn contractRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return fn(r)
}

func TestUpdateV1Alpha2AdmissionStatusPreserves422Error(t *testing.T) {
	ctx := context.Background()
	f, old := repairTestSetup(t)
	orig := f.store.Kube.Client.Transport
	f.store.Kube.Client.Transport = contractRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/status") {
			return phase2Response(http.StatusUnprocessableEntity, `{"kind":"Status","message":"status.recoveryHistory.manual: Required value","code":422}`), nil
		}
		return orig.RoundTrip(r)
	})
	_, obs, err := updateV1Alpha2AdmissionStatus(ctx, f.store, old, func(status, _ map[string]json.RawMessage) {
		status["replicas"] = json.RawMessage("3")
	})
	if obs != V1Alpha2CASUnknown || !errors.Is(err, ErrV1Alpha2StatusOutcomeUnknown) {
		t.Fatalf("unexpected obs=%s err=%v", obs, err)
	}
	if !strings.Contains(err.Error(), "HTTP 422") {
		t.Fatalf("expected HTTP 422 to be preserved in error, got: %v", err)
	}
}
