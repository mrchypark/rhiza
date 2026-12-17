package managedbootstrap

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

type guardBootstrapStatusFixture struct {
	obj   map[string]any
	rv    int
	store *operator.V1Alpha2StatusStore
	ref   operator.V1Alpha2ClusterRef
	plan  operator.V1Alpha2ApplicationInitPlan
	boot  operator.V1Alpha2BootstrapPlan
}

func newGuardBootstrapStatusFixture(t *testing.T) (*guardBootstrapStatusFixture, operator.V1Alpha2RuntimeProfile) {
	t.Helper()
	const protocol = sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
	ref := operator.V1Alpha2ClusterRef{Name: "cluster", Namespace: "ns", UID: "guard-uid"}
	profile := operator.V1Alpha2RuntimeProfile{
		GuardOnly: &operator.V1Alpha2GuardOnlyProfile{
			Version: operator.GuardOnlyVersion, WriterImage: "app@sha256:" + strings.Repeat("a", 64), Service: "guard-service",
			Policy: operator.AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1},
		},
		ApplicationProtocol: protocol,
		InitImage:           "init@sha256:" + strings.Repeat("b", 64),
		PeerPort:            19090,
		EvidenceFormat:      protocol,
		ProfileSecretName:   "runtime",
		EmbeddedRuntime:     true,
		Storage: types.ExecutionConfig{
			ObjStoreProvider: "s3", ObjStoreEndpoint: "http://127.0.0.1:9000", ObjStoreBucket: "bucket",
			ObjStoreRegion: "us-east-1", ObjStoreInsecure: true, ObjStoreAccessKey: "test", ObjStoreSecretKey: "test",
			ObjStoreDurability: types.ObjectStoreDurabilityBeforeAck, AdminToken: "admin-token", EnableReconfiguration: true,
		},
	}
	clusterID, err := types.ManagedClusterID(ref.UID, 0)
	if err != nil {
		t.Fatal(err)
	}
	bootMembers := make([]operator.V1Alpha2BootstrapMember, 0, 3)
	members := make([]quepaxa.Member, 0, 3)
	for i := 0; i < 3; i++ {
		podUID := "pod-" + strconv.Itoa(i)
		id, err := types.ManagedNodeID(podUID)
		if err != nil {
			t.Fatal(err)
		}
		member := quepaxa.Member{ID: id, PeerURL: "quic://127.0.0.1:" + strconv.Itoa(19091+i), PublicKey: quepaxa.PublicKey(network.PeerPublicKey(clusterID, id, "token-"+strconv.Itoa(i)))}
		members = append(members, member)
		bootMembers = append(bootMembers, operator.V1Alpha2BootstrapMember{PodUID: podUID, Member: member})
	}
	depName, err := operator.V1Alpha2GenesisDeploymentName(ref.UID)
	if err != nil {
		t.Fatal(err)
	}
	plan, bootstrap, err := operator.BuildV1Alpha2RuntimePlan(ref, "logical", "deployment-uid", profile, bootMembers)
	if err != nil {
		t.Fatal(err)
	}
	obj := map[string]any{
		"apiVersion": operator.V1Alpha2APIVersion, "kind": "RhizaCluster",
		"metadata": map[string]any{"name": ref.Name, "namespace": ref.Namespace, "uid": ref.UID, "resourceVersion": "1"},
		"spec": map[string]any{
			"logicalID": "logical", "genesisIntent": "Create", "applicationProtocol": protocol, "replicas": 3,
			"workload": map[string]any{"podTemplate": map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "app", "image": profile.GuardOnly.WriterImage}}}}},
		},
		"status": map[string]any{},
	}
	f := &guardBootstrapStatusFixture{obj: obj, rv: 1, ref: ref, plan: plan, boot: bootstrap}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/" + ref.Namespace + "/rhizaclusters/" + ref.Name
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == path:
			_ = json.NewEncoder(w).Encode(f.obj)
		case r.Method == http.MethodGet && r.URL.Path == "/apis/apps/v1/namespaces/"+ref.Namespace+"/deployments/"+depName:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": "apps/v1", "kind": "Deployment",
				"metadata": map[string]any{
					"name": depName, "namespace": ref.Namespace, "uid": "deployment-uid", "resourceVersion": "1",
					"labels":          map[string]string{"rhiza.mrchypark.dev/cluster-uid": ref.UID, "rhiza.mrchypark.dev/generation": "0"},
					"ownerReferences": []any{map[string]any{"apiVersion": operator.V1Alpha2APIVersion, "kind": "RhizaCluster", "name": ref.Name, "uid": ref.UID, "controller": true}},
				},
			})
		case r.Method == http.MethodPut && r.URL.Path == path+"/status":
			var next map[string]any
			if json.NewDecoder(r.Body).Decode(&next) != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			f.rv++
			if meta, ok := next["metadata"].(map[string]any); ok {
				meta["resourceVersion"] = strconv.Itoa(f.rv)
			}
			f.obj = next
			_ = json.NewEncoder(w).Encode(f.obj)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("token"), 0600); err != nil {
		t.Fatal(err)
	}
	kube := &operator.Kubernetes{BaseURL: srv.URL, Namespace: ref.Namespace, Client: srv.Client(), TokenFile: tokenFile}
	f.store = &operator.V1Alpha2StatusStore{Kube: kube}
	if _, err := operator.InitializeV1Alpha2AuthorityWithBootstrap(t.Context(), f.store, ref, depName, plan, bootstrap); err != nil {
		t.Fatalf("initialize guard fixture: %v", err)
	}
	init, err := operator.LoadV1Alpha2ApplicationInit(t.Context(), f.store, ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, observation, err := operator.CommitV1Alpha2ApplicationInit(t.Context(), f.store, init, init.Assignment().Plan, json.RawMessage(`{"schema":"empty"}`)); err != nil || observation != operator.V1Alpha2CASApplied {
		t.Fatalf("consume guard fixture init: %s %v", observation, err)
	}
	return f, profile
}

func (f *guardBootstrapStatusFixture) status(t *testing.T) map[string]any {
	t.Helper()
	status, ok := f.obj["status"].(map[string]any)
	if !ok {
		t.Fatal("fixture status missing")
	}
	return status
}

func (f *guardBootstrapStatusFixture) admission(t *testing.T) operator.V1Alpha2AdmissionSnapshot {
	t.Helper()
	a, err := operator.LoadV1Alpha2Admission(t.Context(), f.store, f.ref)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestGuardScaleRepairAuthorizationUsesLiveRosterAndStep(t *testing.T) {
	f, _ := newGuardBootstrapStatusFixture(t)
	extra, err := types.ManagedNodeID("pod-3")
	if err != nil {
		t.Fatal(err)
	}
	key := quepaxa.PublicKey(network.PeerPublicKey(f.boot.ClusterID, extra, "token-3"))
	peerURL := "quic://127.0.0.1:19094"
	ids := []types.NodeID{extra}
	for _, member := range f.boot.Members {
		ids = append(ids, types.NodeID(member.Member.ID))
	}
	slices.Sort(ids)
	plan := operator.V1Alpha2RepairPlan{
		Sequence: operator.V1Alpha2RepairAdd, OperationID: "guard-enroll-1", ClusterUID: f.ref.UID, Generation: 0,
		DeploymentUID: f.plan.DeploymentUID, StorageID: f.plan.StorageID, ExpectedConfigID: 1, ExpectedAbortSlot: 0,
		OldNodeID: f.boot.Members[0].Member.ID, OldWALIdentity: "registered-old-wal",
		Replacement:         operator.V1Alpha2RepairMember{PodName: "pod-3", PodUID: "pod-3", NodeID: extra, PublicKey: key, PeerURL: peerURL},
		BootstrapPlanDigest: f.plan.BootstrapPlanDigest, FinalVoterIDs: slices.Clone(ids),
	}
	step := map[string]any{"generation": 0, "deploymentUID": f.plan.DeploymentUID, "deploymentResourceVersion": "91", "configID": 1, "from": 3, "to": 4, "expiresAt": time.Now().Add(time.Minute).UTC()}
	status := f.status(t)
	status["replicaStep"] = step
	status["repair"] = map[string]any{"plan": plan, "state": "Closed"}
	learner := &quepaxa.Member{ID: extra, PublicKey: key, PeerURL: peerURL}
	if !guardScaleRepairAllowed(f.admission(t), plan, "pod-3", extra, learner) {
		t.Fatal("exact active upscale Closed repair was rejected")
	}
	if guardScaleRepairAllowed(f.admission(t), plan, "other-pod", extra, learner) {
		t.Fatal("unrelated pod identity was accepted")
	}

	// Current member restart after terminal history: no active step, but the
	// certified roster already contains this exact replacement identity.
	completion := operator.V1Alpha2RepairCompletion{OperationID: plan.OperationID, PlanDigest: plan.Digest(), ExpectedConfigID: 1, ExpectedAbortSlot: 0, Kind: "Abort", ConfigID: 1, Slot: 1, Hash: strings.Repeat("a", 64)}
	delete(status, "replicaStep")
	status["appliedVoterCount"] = 4
	status["appliedVoterIDs"] = ids
	status["repair"] = map[string]any{"plan": plan, "state": "Aborted", "completion": completion}
	if !guardScaleRepairAllowed(f.admission(t), plan, "pod-3", extra, learner) {
		t.Fatal("completed current-member same-Pod restart was rejected")
	}

	// Terminal history no longer authorizes a different/new identity.
	baseIDs := make([]types.NodeID, 0, 3)
	for _, member := range f.boot.Members {
		baseIDs = append(baseIDs, types.NodeID(member.Member.ID))
	}
	slices.Sort(baseIDs)
	status["appliedVoterCount"] = 3
	status["appliedVoterIDs"] = baseIDs
	if guardScaleRepairAllowed(f.admission(t), plan, "pod-3", extra, learner) {
		t.Fatal("new identity accepted without active scale step")
	}

	// Ordinary ADD-first replacement remains outside GuardOnly scale repair.
	ordinary := plan
	ordinary.Sequence = operator.V1Alpha2RepairAddThenRemove
	ordinary.FinalVoterIDs = nil
	for _, id := range baseIDs {
		if id != types.NodeID(plan.OldNodeID) {
			ordinary.FinalVoterIDs = append(ordinary.FinalVoterIDs, id)
		}
	}
	ordinary.FinalVoterIDs = append(ordinary.FinalVoterIDs, extra)
	slices.Sort(ordinary.FinalVoterIDs)
	status["replicaStep"] = step
	status["repair"] = map[string]any{"plan": ordinary, "state": "Closed"}
	if guardScaleRepairAllowed(f.admission(t), ordinary, "pod-3", extra, learner) {
		t.Fatal("ordinary replacement repair accepted under GuardOnly")
	}
}

func TestManagedRepairConfigGuardOnlyRequiresReconfiguration(t *testing.T) {
	t.Setenv(operator.GenerationGuardEnv, operator.GuardOnlyVersion)
	_, profile := newGuardBootstrapStatusFixture(t)
	profile.Storage.EnableReconfiguration = false
	dir := t.TempDir()
	_, _, err := ManagedRepairConfig(t.Context(), nil, operator.V1Alpha2ClusterRef{}, "pod", "pod-uid", filepath.Join(dir, "identity"), filepath.Join(dir, "bootstrap"), filepath.Join(dir, "repair"), profile)
	if err == nil || !strings.Contains(err.Error(), "requires reconfiguration") {
		t.Fatalf("guarded repair without reconfiguration: %v", err)
	}
}
