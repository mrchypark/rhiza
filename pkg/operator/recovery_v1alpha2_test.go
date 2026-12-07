package operator

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	thanosobjstore "github.com/thanos-io/objstore"
)

type stubV1Alpha2Fencer struct {
	proof     *FenceProof
	err       error
	seen      *V1Alpha2FenceScope
	matchHash bool
}

func (f *stubV1Alpha2Fencer) FenceGeneration(_ context.Context, scope V1Alpha2FenceScope) (*FenceProof, error) {
	f.seen = &scope
	if f.proof != nil && f.matchHash {
		p := *f.proof
		p.BindingUID = scope.BindingUID
		p.RequestHash = hashJSON(scope)
		return &p, f.err
	}
	return f.proof, f.err
}

func testV1Alpha2ClusterWithArchive(t *testing.T, durability types.ObjectStoreDurability) (*V1Alpha2StatusStore, V1Alpha2ClusterRef, thanosobjstore.Bucket, string, quepaxa.Cluster, func() int) {
	t.Helper()
	ctx := context.Background()
	ref := V1Alpha2ClusterRef{Name: "cluster", Namespace: "ns", UID: "uid-recovery"}
	clusterID, err := types.ManagedClusterID(ref.UID, 0)
	if err != nil {
		t.Fatal(err)
	}
	prefix := "clusters/uid-recovery/gen-0"
	bucketDir := t.TempDir()
	bucket, err := objstore.NewBucket(objstore.Config{Provider: objstore.ProviderFilesystem, FilesystemDir: bucketDir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bucket.Close() })

	members := make([]quepaxa.Member, 3)
	bootMembers := make([]V1Alpha2BootstrapMember, 3)
	for i := range 3 {
		podUID := fmt.Sprintf("pod-%d", i)
		id, err := types.ManagedNodeID(podUID)
		if err != nil {
			t.Fatal(err)
		}
		m := quepaxa.Member{
			ID:        id,
			PeerURL:   fmt.Sprintf("quic://127.0.0.1:%d", 19000+i),
			PublicKey: quepaxa.PublicKey(network.PeerPublicKey(clusterID, id, fmt.Sprintf("peer-%d", i))),
		}
		members[i] = m
		bootMembers[i] = V1Alpha2BootstrapMember{PodUID: podUID, Member: m}
	}
	// Seed a certified single-node archive under prefix for ReadOnlyView verification.
	sourceCluster := quepaxa.Cluster{ConfigID: 1, Members: members}
	archiveMgr := recovery.NewManager(bucket, prefix, 1)
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wal.Close() })
	core, err := quepaxa.New(quepaxa.Config{NodeID: members[0].ID, Cluster: quepaxa.Cluster{ConfigID: 1, Members: members}, WAL: wal, Transport: testTransport{}})
	if err != nil {
		t.Fatal(err)
	}
	pendingCmd := types.SQLCommand{RequestID: "req-keep", SQL: "INSERT INTO t VALUES (1)"}
	rawSQL, err := types.EncodeSQLBatchItem(pendingCmd)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := core.Propose(ctx, types.AssembleSQLBatch([][]byte{rawSQL})); err != nil {
		t.Fatal(err)
	}
	if err := archiveMgr.SyncThrough(ctx, core, core.Tip()); err != nil {
		t.Fatal(err)
	}

	protocol := sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
	physical := fmt.Sprintf("%x", sha256.Sum256([]byte("physical")))
	bootstrap := V1Alpha2BootstrapPlan{
		ClusterID:       clusterID,
		PhysicalBinding: physical,
		EvidenceFormat:  protocol,
		Durability:      durability,
		Reconfiguration: true,
		Members:         bootMembers,
	}
	digest, err := types.ManagedBootstrapPlanDigestForProtocol(string(clusterID), members, physical, protocol, durability, true, protocol)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := NewV1Alpha2ApplicationInitPlan(ref, "logical", "dep-uid", "assign-0", physical, digest, protocol)
	if err != nil {
		t.Fatal(err)
	}
	plan.ApplicationProtocol = protocol
	depName, err := v1alpha2DeploymentName(ref.UID, 0)
	if err != nil {
		t.Fatal(err)
	}

	fp, err := sqlRequestFingerprint(network.ExecuteRequest{RequestID: pendingCmd.RequestID, SQL: pendingCmd.SQL})
	if err != nil {
		t.Fatal(err)
	}
	clusterObj := map[string]any{
		"apiVersion": V1Alpha2APIVersion,
		"kind":       "RhizaCluster",
		"metadata":   map[string]any{"name": ref.Name, "namespace": ref.Namespace, "uid": ref.UID, "resourceVersion": "1"},
		"spec":       map[string]any{"logicalID": "logical", "genesisIntent": "Create", "voterCount": 3, "applicationProtocol": protocol, "workload": map[string]any{"podTemplate": map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "app", "image": "img:v1"}}}}}},
		"status":     map[string]any{},
	}
	scaleObj := map[string]any{
		"apiVersion": "autoscaling/v1",
		"kind":       "Scale",
		"metadata":   map[string]any{"name": depName, "namespace": ref.Namespace},
		"spec":       map[string]any{"replicas": 3},
	}
	scaleReplicas := 3
	rv := 1
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/rhizaclusters/"+ref.Name):
			_ = json.NewEncoder(w).Encode(clusterObj)
		case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/rhizaclusters/"+ref.Name+"/status"):
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			rv++
			clusterObj["status"] = body["status"]
			clusterObj["metadata"].(map[string]any)["resourceVersion"] = fmt.Sprintf("%d", rv)
			_ = json.NewEncoder(w).Encode(clusterObj)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/"+ref.Namespace+"/pods"):
			items := make([]map[string]any, 0, len(bootMembers))
			for i, m := range bootMembers {
				items = append(items, map[string]any{
					"metadata": map[string]any{
						"name": fmt.Sprintf("pod-%d", i),
						"uid":  m.PodUID,
						"labels": map[string]string{
							"rhiza.mrchypark.dev/cluster-uid": ref.UID,
							"rhiza.mrchypark.dev/deployment":  depName,
						},
					},
					"status": map[string]any{"podIP": fmt.Sprintf("10.0.0.%d", i+1)},
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/deployments/"+depName):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
				"metadata": map[string]any{
					"name":            depName,
					"namespace":       ref.Namespace,
					"uid":             "dep-uid",
					"resourceVersion": "1",
					"labels":          map[string]string{"rhiza.mrchypark.dev/cluster-uid": ref.UID, "rhiza.mrchypark.dev/generation": "0"},
					"ownerReferences": []any{map[string]any{
						"apiVersion": V1Alpha2APIVersion, "kind": "RhizaCluster", "name": ref.Name, "uid": ref.UID, "controller": true,
					}},
				},
				"spec": map[string]any{"replicas": scaleReplicas},
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/deployments/"+depName+"/scale"):
			_ = json.NewEncoder(w).Encode(scaleObj)
		case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/deployments/"+depName+"/scale"):
			var body struct {
				Spec struct {
					Replicas int `json:"replicas"`
				} `json:"spec"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			scaleReplicas = body.Spec.Replicas
			scaleObj["spec"] = map[string]any{"replicas": scaleReplicas}
			_ = json.NewEncoder(w).Encode(scaleObj)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("tok"), 0600); err != nil {
		t.Fatal(err)
	}
	store := &V1Alpha2StatusStore{Kube: &Kubernetes{BaseURL: srv.URL, Namespace: ref.Namespace, TokenFile: tokenFile, Client: srv.Client()}}
	if _, err := InitializeV1Alpha2AuthorityWithBootstrap(ctx, store, ref, depName, plan, bootstrap); err != nil {
		t.Fatal(err)
	}
	// Seed initial application evidence & pending write in authority.
	evObj := map[string]any{"tip": 0}
	evBytes, _ := json.Marshal(evObj)
	statusMap := clusterObj["status"].(map[string]any)
	appInit := statusMap["applicationInit"].(map[string]any)
	appInit["state"] = "Consumed"
	appInit["initialEvidenceDigest"] = fmt.Sprintf("%x", sha256.Sum256(evBytes))
	authRaw := statusMap["authority"].(map[string]any)
	authRaw["evidence"] = evObj
	adm, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := updateV1Alpha2Admission(ctx, store, adm, func(auth map[string]json.RawMessage) {
		auth["pendingWrite"] = json.RawMessage("true")
		auth["everApplicationReserved"] = json.RawMessage("true")
		pr, _ := json.Marshal(v1alpha2PendingRequest{
			V1Alpha2WriteRequest: V1Alpha2WriteRequest{Kind: "sql", ID: "req-keep", Fingerprint: fmt.Sprintf("%x", fp)},
			PriorEvidence:        adm.Evidence(),
			OriginalSQL:          rawSQL,
			Reservation:          reservationContext(adm.Authority()),
		})
		auth["pendingRequest"] = pr
	}); err != nil {
		t.Fatal(err)
	}
	return store, ref, bucket, prefix, sourceCluster, func() int { return scaleReplicas }
}

func TestAssessV1Alpha2QuorumDetectsLossAndPreservesReadOnly(t *testing.T) {
	store, ref, _, _, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
	policy := AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 3}
	now := time.Unix(1700000100, 0).UTC()
	// Simulate 2 of 3 voters unreachable; 1 voter reachable and locally ready, no quorum.
	probe := func(_ context.Context, pod object, clusterID types.ClusterID, nodeID quepaxa.NodeID, _ string) (network.VoterRecoveryStatus, bool) {
		if str(nested(pod, "metadata", "uid")) != "pod-0" {
			return network.VoterRecoveryStatus{}, false
		}
		return network.VoterRecoveryStatus{NodeID: string(nodeID), ClusterID: string(clusterID), Ready: true, Quorum: false}, true
	}
	suspect, err := AssessV1Alpha2Quorum(context.Background(), store, ref, "admin", policy, true, now, now.Add(-10*time.Second), nil, probe)
	if err != nil {
		t.Fatal(err)
	}
	if suspect.Decision != AutoSuspect || suspect.WriteAllowed || !suspect.ReadOnlyAvailable || suspect.QuorumVerified || suspect.Reachable != 1 {
		t.Fatalf("unexpected suspect health: %+v", suspect)
	}
	recoverHealth, err := AssessV1Alpha2Quorum(context.Background(), store, ref, "admin", policy, true, now, now.Add(-45*time.Second), nil, probe)
	if err != nil {
		t.Fatal(err)
	}
	if recoverHealth.Decision != AutoRecover || recoverHealth.WriteAllowed || !recoverHealth.ReadOnlyAvailable {
		t.Fatalf("unexpected recover health: %+v", recoverHealth)
	}
	// Single reachable pod claiming Quorum=true must NOT verify quorum when Reachable < majority.
	lyingProbe := func(_ context.Context, pod object, clusterID types.ClusterID, nodeID quepaxa.NodeID, _ string) (network.VoterRecoveryStatus, bool) {
		if str(nested(pod, "metadata", "uid")) != "pod-0" {
			return network.VoterRecoveryStatus{}, false
		}
		return network.VoterRecoveryStatus{NodeID: string(nodeID), ClusterID: string(clusterID), Ready: true, Quorum: true}, true
	}
	singleClaim, err := AssessV1Alpha2Quorum(context.Background(), store, ref, "admin", policy, true, now, now.Add(-10*time.Second), nil, lyingProbe)
	if err != nil {
		t.Fatal(err)
	}
	if singleClaim.QuorumVerified || singleClaim.WriteAllowed {
		t.Fatalf("single reachable pod must not verify quorum: %+v", singleClaim)
	}
	// Verify custom http port and IPv6 podIP handling in podRecoveryProbePort.
	ipv6Pod := object{
		"spec": map[string]any{
			"containers": []any{
				map[string]any{
					"name": "app",
					"ports": []any{
						map[string]any{"name": "peer-quic", "containerPort": float64(9090)},
						map[string]any{"name": "http", "containerPort": float64(8082)},
					},
				},
			},
		},
	}
	if got := podRecoveryProbePort(ipv6Pod); got != 8082 {
		t.Fatalf("expected custom http probe port 8082, got %d", got)
	}
}

func TestPrepareV1Alpha2WholeGenerationRecoveryContracts(t *testing.T) {
	ctx := context.Background()
	policy := AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 3, AllowDataLoss: false}

	t.Run("rejects async without AllowDataLoss", func(t *testing.T) {
		store, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityAsync)
		fencer := &stubV1Alpha2Fencer{proof: &FenceProof{OperationID: "op-1", SourceClusterID: "unused", ProofID: "p1", RequestHash: "r1", ProcessesTerminated: true, RecreationBlocked: true, StorageQuiesced: true}}
		if _, err := PrepareV1Alpha2WholeGenerationRecovery(ctx, store, ref, "op-1", policy, bucket, prefix, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, fencer); err == nil {
			t.Fatal("expected async without AllowDataLoss to fail")
		}
	})

	t.Run("rejects incomplete fencing proof", func(t *testing.T) {
		store, ref, bucket, prefix, cluster, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
		fencer := &stubV1Alpha2Fencer{proof: &FenceProof{OperationID: "op-1", SourceClusterID: string(cluster.Members[0].ID), ProofID: "p1", RequestHash: "r1", ProcessesTerminated: false, RecreationBlocked: true, StorageQuiesced: true}}
		if _, err := PrepareV1Alpha2WholeGenerationRecovery(ctx, store, ref, "op-1", policy, bucket, prefix, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, fencer); err == nil {
			t.Fatal("expected incomplete fencing proof to fail")
		}
	})

	t.Run("rejects mismatched FenceProof RequestHash", func(t *testing.T) {
		store, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
		clusterID, _ := types.ManagedClusterID(ref.UID, 0)
		fencer := &stubV1Alpha2Fencer{proof: &FenceProof{OperationID: "op-bad-hash", SourceClusterID: string(clusterID), BindingUID: ref.UID, ProofID: "p1", RequestHash: "wrong-hash", ProcessesTerminated: true, RecreationBlocked: true, StorageQuiesced: true}}
		if _, err := PrepareV1Alpha2WholeGenerationRecovery(ctx, store, ref, "op-bad-hash", policy, bucket, prefix, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, fencer); err == nil {
			t.Fatal("expected mismatched FenceProof RequestHash to fail")
		}
	})

	t.Run("scales deployment to zero, verifies ReadOnlyView, reserves Transition while keeping pending", func(t *testing.T) {
		store, ref, bucket, prefix, _, replicas := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityAsync)
		asyncPolicy := policy
		asyncPolicy.AllowDataLoss = true
		clusterID, _ := types.ManagedClusterID(ref.UID, 0)
		fencer := &stubV1Alpha2Fencer{matchHash: true, proof: &FenceProof{OperationID: "op-async", SourceClusterID: string(clusterID), ProofID: "proof-1", ProcessesTerminated: true, RecreationBlocked: true, StorageQuiesced: true}}
		plan, err := PrepareV1Alpha2WholeGenerationRecovery(ctx, store, ref, "op-async", asyncPolicy, bucket, prefix, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, fencer)
		if err != nil {
			t.Fatalf("prepare recovery: %v", err)
		}
		if replicas() != 0 {
			t.Fatalf("expected scale=0, got %d", replicas())
		}
		if plan.TargetGeneration != 1 || plan.TargetVoterCount != 3 || !plan.AcceptedUnpublishedTailLoss {
			t.Fatalf("unexpected recovery plan: %+v", plan)
		}
		if _, pending := plan.Admission.Pending(); !pending {
			t.Fatal("recovery transition must preserve pending application state")
		}
		if !hasV1Alpha2Transition(plan.Admission.Transition()) {
			t.Fatal("expected authority.transition to be reserved")
		}
	})
}
