package managedruntime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
)

func TestGuardEmbeddedAppHandler(t *testing.T) {
	var cfg managedsql.Config
	cfg.Runtime.AdminToken = "test-token"
	cfg.Runtime.ClusterID = "cluster"
	cfg.Runtime.NodeID = "voter"
	cfg.Runtime.ObjStoreDurability = "before-ack"
	calls := 0
	rt := &Runtime{guard: newGuardProbe(cfg, func(ctx context.Context, q managedsql.QueryRequest) (managedsql.QueryResponse, error) {
		calls++
		if q.SQL != "SELECT 1" || q.Consistency != "linearizable" {
			t.Fatal("unsafe probe query")
		}
		return managedsql.QueryResponse{AppliedSlot: 10, ConsensusTip: 11}, nil
	})}
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	h := WithGuardHandler(managedApp{runtime: rt}, next)
	get := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("Authorization", "Bearer test-token")
		h.ServeHTTP(w, r)
		return w
	}
	nonce := strings.Repeat("1", 64)
	path := "/recovery/probe?nonce=" + nonce
	if get("/readyz").Code != 503 || get(path+"&exclude=id").Code != 403 || get(path+"&nonce="+nonce).Code != 403 || calls != 0 {
		t.Fatal("ignored app readiness or accepted unsupported probe")
	}
	resp := get(path)
	var proof network.RecoveryProbe
	if resp.Code != 200 || json.Unmarshal(resp.Body.Bytes(), &proof) != nil || !network.VerifyRecoveryProbe(proof, nonce, cfg.Runtime.AdminToken) ||
		proof.Status.ClusterID != "cluster" || proof.Status.NodeID != "voter" || proof.Status.Durability != "before-ack" || proof.Status.AppliedTip != 10 || proof.Status.CertifiedTip != 11 || calls != 1 {
		t.Fatal("signed result differs from runtime identity or query")
	}
}

func TestGuardEmbeddedRuntimeRejectsRoleConfusion(t *testing.T) {
	t.Setenv(operator.GenerationGuardEnv, operator.GuardOnlyVersion)
	req := RuntimeRequest{Kube: &operator.Kubernetes{}, Ref: operator.V1Alpha2ClusterRef{Name: "source", Namespace: "ns", UID: "uid"}, PodName: "pod", PodUID: "id", IdentityPath: "identity", BootstrapPath: "bootstrap", RepairPath: "repair"}
	if validate(req) == nil {
		t.Fatal("guard without profile")
	}
	req.Profile.GuardOnly = &operator.V1Alpha2GuardOnlyProfile{Version: operator.GuardOnlyVersion}
	if validate(req) == nil {
		t.Fatal("reference guard admitted as app")
	}
	req.Profile.EmbeddedRuntime = true
	req.Profile.GuardOnly.TrustedEmbeddedSQL = true
	if err := validate(req); err != nil {
		t.Fatal(err)
	}
	t.Setenv(operator.GenerationGuardEnv, "")
	if validate(req) == nil {
		t.Fatal("missing guard environment")
	}
	// Even a caller starting the common loop separately cannot run ordinary
	// membership replacement on this fixed writer set.
	RunReplacementLoop(t.Context(), nil, managedsql.Config{ExperimentalGenerationGuard: true})
}
