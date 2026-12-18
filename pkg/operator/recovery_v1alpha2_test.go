package operator

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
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

func testV1Alpha2ClusterWithArchive(t *testing.T, durability types.ObjectStoreDurability, capture ...func(*recovery.Manager, *quepaxa.Core)) (*V1Alpha2StatusStore, V1Alpha2ClusterRef, thanosobjstore.Bucket, string, quepaxa.Cluster, func() int) {
	t.Helper()
	return testV1Alpha2ClusterWithCodec(t, durability, "", capture...)
}

func testV1Alpha2ClusterWithCodec(t *testing.T, durability types.ObjectStoreDurability, codec string, capture ...func(*recovery.Manager, *quepaxa.Core)) (*V1Alpha2StatusStore, V1Alpha2ClusterRef, thanosobjstore.Bucket, string, quepaxa.Cluster, func() int) {
	t.Helper()
	ctx := context.Background()
	ref := V1Alpha2ClusterRef{Name: "cluster", Namespace: "ns", UID: "uid-recovery"}
	clusterID, err := types.ManagedClusterID(ref.UID, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, prefix, err := objstore.ManagedNamespacePrefixes("", ref.UID, 0, "assign-0", string(clusterID))
	if err != nil {
		t.Fatal(err)
	}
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
	membership := recovery.NewMembershipRecord(path.Base(prefix), sourceCluster.Members, string(durability))
	membership.ArchiveCodec = codec
	record, err := json.Marshal(membership)
	if err != nil {
		t.Fatal(err)
	}
	if err := bucket.Upload(ctx, path.Join(prefix, "voters", "membership.json"), strings.NewReader(string(record)), thanosobjstore.WithIfNotExists()); err != nil {
		t.Fatal(err)
	}
	var archiveMgr *recovery.Manager
	if codec == "" {
		archiveMgr = recovery.NewManager(bucket, prefix, 1)
	} else {
		archiveMgr, err = recovery.NewAppendOnlyManager(bucket, prefix, 1)
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(archiveMgr.Close)
	switch codec {
	case recovery.ArchiveCodecS2:
		err = archiveMgr.EnableArchiveCompression(ctx)
	case recovery.ArchiveCodecInlineS2:
		err = archiveMgr.EnableArchiveInline(ctx)
	}
	if err != nil {
		t.Fatal(err)
	}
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
	for _, f := range capture {
		f(archiveMgr, core)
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
		"spec":       map[string]any{"logicalID": "logical", "genesisIntent": "Create", "replicas": 3, "applicationProtocol": protocol, "workload": map[string]any{"podTemplate": map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "app", "image": "img:v1"}}}}}},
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

func stagedBeforeAckTarget(t *testing.T, s V1Alpha2StatusSnapshot) V1Alpha2BeforeAckTarget {
	t.Helper()
	ref := s.ref
	source, err := s.BootstrapPlan()
	if err != nil {
		t.Fatal(err)
	}
	target := V1Alpha2ClusterRef{Name: "next", Namespace: ref.Namespace, UID: "new-uid"}
	cluster, err := types.ManagedClusterID(target.UID, 0)
	if err != nil {
		t.Fatal(err)
	}
	boot := source
	boot.PhysicalBinding = hashJSON("target-storage")
	boot.ClusterID = cluster
	boot.Members = append([]V1Alpha2BootstrapMember(nil), source.Members...)
	members := make([]quepaxa.Member, len(boot.Members))
	for i := range boot.Members {
		m := &boot.Members[i]
		m.PodUID = "next-" + m.PodUID
		m.Member.ID, err = types.ManagedNodeID(m.PodUID)
		if err != nil {
			t.Fatal(err)
		}
		m.Member.PublicKey = quepaxa.PublicKey(network.PeerPublicKey(cluster, m.Member.ID, fmt.Sprintf("next-peer-%d", i)))
		members[i] = m.Member
	}
	digest, err := types.ManagedBootstrapPlanDigestForProtocol(string(cluster), members, boot.PhysicalBinding, boot.EvidenceFormat, boot.Durability, boot.Reconfiguration, boot.EvidenceFormat)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := NewV1Alpha2ApplicationInitPlan(target, "logical", "next-dep", "next-assignment", boot.PhysicalBinding, digest, boot.EvidenceFormat)
	if err != nil {
		t.Fatal(err)
	}
	plan.ApplicationProtocol = boot.EvidenceFormat
	return V1Alpha2BeforeAckTarget{Ref: target, Assignment: plan, Bootstrap: boot}
}

func TestBeforeAckSealBindsTarget(t *testing.T) {
	ctx := t.Context()
	store, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
	a, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	target := stagedBeforeAckTarget(t, a.status)
	request, err := bindBeforeAckTarget(a, "attempt", prefix, "", target)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bindBeforeAckTarget(a, "attempt", "other-prefix", "", target); err == nil {
		t.Fatal("unbound source accepted")
	}
	target.Assignment.StorageID = a.Authority().Binding.StorageID
	if _, err := bindBeforeAckTarget(a, "attempt", prefix, "", target); err == nil {
		t.Fatal("unbound assignment accepted")
	}
	for range 2 {
		if err := sealBeforeAckSource(ctx, bucket, request); err != nil {
			t.Fatal(err)
		}
	}
	changed := request
	changed.TargetPrefix = "other-prefix"
	if err := sealBeforeAckSource(ctx, bucket, changed); !errors.Is(err, recovery.ErrArchiveSealed) {
		t.Fatalf("changed target: %v", err)
	}
	changed = request
	changed.TargetBootstrap.Members[0].Member.PublicKey = request.SourceBootstrap.Members[0].Member.PublicKey
	if _, err := changed.operationID(); err == nil {
		t.Fatal("changed roster with old digest accepted")
	}
}

func TestBeforeAckSealRejectsRecreatedService(t *testing.T) {
	ctx := t.Context()
	store, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
	source, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	target := stagedBeforeAckTarget(t, source.status)
	request := func(uid string) beforeAckSealRequest {
		t.Helper()
		g := guardIntent{version: GuardOnlyVersion}
		if err := g.bind(object{"metadata": object{"name": "client", "uid": uid}}, ref, nil); err != nil {
			t.Fatal(err)
		}
		r, err := bindBeforeAckTarget(source, g.requestID(ref), prefix, "", target)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	head := func() [sha256.Size]byte {
		t.Helper()
		r, err := bucket.Get(ctx, prefix+"/archive/head.bin")
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(r)
		if err := errors.Join(err, r.Close()); err != nil {
			t.Fatal(err)
		}
		return sha256.Sum256(data)
	}
	original := request("service-1")
	if err := sealBeforeAckSource(ctx, bucket, original); err != nil {
		t.Fatal(err)
	}
	sealed := head()
	read := &readOnlyBeforeAckBucket{Bucket: bucket}
	if err := sealBeforeAckSource(ctx, read, request("service-2")); !errors.Is(err, recovery.ErrArchiveSealed) {
		t.Fatalf("recreated Service: %v", err)
	}
	if err := sealBeforeAckSource(ctx, read, original); err != nil {
		t.Fatalf("original Service: %v", err)
	}
	if read.writes != 0 || head() != sealed {
		t.Fatalf("seal recheck attempted %d writes or changed HEAD", read.writes)
	}
}

func TestBeforeAckRecoveryPreflight(t *testing.T) {
	ctx := t.Context()
	store, ref, bucket, prefix, _, replicas := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
	before, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	automatic := &V1Alpha2AutomaticAttempt{
		Authority: before.Authority(), AdminToken: "admin",
		Policy: AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1},
	}
	healthy := false
	probe := func(context.Context, object, types.ClusterID, quepaxa.NodeID, string) (network.VoterRecoveryStatus, bool) {
		return network.VoterRecoveryStatus{Quorum: healthy}, healthy
	}
	req := V1Alpha2BeforeAckRequest{Source: ref, RequestID: "attempt", SourcePrefix: prefix, Automatic: automatic, Target: stagedBeforeAckTarget(t, before.status)}
	run := func() error {
		_, err := executeBeforeAckRecovery(ctx, store, bucket, req, probe)
		return err
	}
	if err := run(); err == nil || !strings.Contains(err.Error(), "not authorized") {
		t.Fatalf("first failure: %v", err)
	}
	automatic.SuspectedSince = time.Now().Add(-time.Minute)
	if err := run(); !errors.Is(err, ErrV1Alpha2RestoreUnsupported) {
		t.Fatalf("persistent failure: %v", err)
	}
	healthy = true
	if err := run(); err == nil || !strings.Contains(err.Error(), "not authorized") {
		t.Fatalf("healthy quorum: %v", err)
	}
	req.Automatic = nil
	if _, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, bucket, req); !errors.Is(err, ErrV1Alpha2RestoreUnsupported) {
		t.Fatalf("manual: %v", err)
	}
	denied := errors.New("guard proof lost")
	calls := 0
	req.Guards = testBeforeAckGuards(func(ctx context.Context, scope V1Alpha2GuardScope) error {
		calls++
		if scope.Target != req.Target.Ref || scope.Source != before.Authority() || scope.OperationID == "" {
			t.Fatal("unbound guard scope")
		}
		if calls == 2 {
			return denied
		}
		return nil
	})
	if _, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, bucket, req); !errors.Is(err, denied) {
		t.Fatalf("guard after rehearsal: %v", err)
	}
	req.Automatic = automatic
	healthy = false
	req.Guards = testBeforeAckGuards(func(context.Context, V1Alpha2GuardScope) error { healthy = true; return nil })
	if err := run(); err == nil || !strings.Contains(err.Error(), "not authorized") {
		t.Fatalf("quorum recovered during rehearsal: %v", err)
	}
	healthy = false
	req.Guards = testBeforeAckGuards(func(context.Context, V1Alpha2GuardScope) error { return nil })
	bound, err := bindBeforeAckTarget(before, req.RequestID, prefix, "", req.Target)
	if err != nil {
		t.Fatal(err)
	}
	if err := bucket.Upload(ctx, bound.TargetPrefix+"/existing", strings.NewReader("existing")); err != nil {
		t.Fatal(err)
	}
	if err := run(); err == nil || !strings.Contains(err.Error(), "not empty") {
		t.Fatalf("occupied target: %v", err)
	}
	after, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	if replicas() != 3 || after.status.resourceVersion != before.status.resourceVersion {
		t.Fatal("preflight mutated deployment or authority")
	}
	archive, err := recovery.NewAppendOnlyManager(bucket, prefix, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if err := archive.Load(ctx); err != nil || archive.Sealed() {
		t.Fatalf("source sealed or unreadable: %v", err)
	}
}

type testBeforeAckGuards func(context.Context, V1Alpha2GuardScope) error

func TestBeforeAckMaterializationFailureLeavesSourceOpen(t *testing.T) {
	ctx := t.Context()
	store, ref, bucket, prefix, _, replicas := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck, func(m *recovery.Manager, c *quepaxa.Core) {
		// The codec and consensus accept this command, but applying RequireOne
		// without WantRows violates the materializer's SQL command contract.
		raw, err := types.EncodeSQLBatchItem(types.SQLCommand{RequestID: "invalid-apply", SQL: "SELECT 1", RequireOne: true})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.Propose(ctx, types.AssembleSQLBatch([][]byte{raw})); err != nil {
			t.Fatal(err)
		}
		if err := m.SyncThrough(ctx, c, c.Tip()); err != nil {
			t.Fatal(err)
		}
	})
	before, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	req := V1Alpha2BeforeAckRequest{Source: ref, RequestID: "materialize", SourcePrefix: prefix, Target: stagedBeforeAckTarget(t, before.status), Guards: testBeforeAckGuards(func(context.Context, V1Alpha2GuardScope) error { return nil })}
	_, err = ExecuteV1Alpha2BeforeAckRecovery(ctx, store, bucket, req)
	if err == nil || !strings.Contains(err.Error(), "rehearse managed restore: apply certified suffix: validate SQL request") {
		t.Fatalf("expected materialization failure, got %v", err)
	}
	archive, err := recovery.NewAppendOnlyManager(bucket, prefix, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if err := archive.CheckUnsealed(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	if hasV1Alpha2Transition(after.Transition()) || before.status.resourceVersion != after.status.resourceVersion || replicas() != 3 {
		t.Fatal("failed rehearsal changed source authority or deployment")
	}
}

type lostSealResponseBucket struct {
	thanosobjstore.Bucket
	head   string
	writes int
	fault  error
}

func (b *lostSealResponseBucket) Upload(ctx context.Context, key string, r io.Reader, opts ...thanosobjstore.ObjectUploadOption) error {
	if err := b.Bucket.Upload(ctx, key, r, opts...); err != nil {
		return err
	}
	if key == b.head {
		b.writes++
		return b.fault
	}
	return nil
}

func TestBeforeAckManualSealResumesAutomatically(t *testing.T) {
	ctx := t.Context()
	store, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
	before, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	req := V1Alpha2BeforeAckRequest{Source: ref, RequestID: "interrupted", SourcePrefix: prefix, Target: stagedBeforeAckTarget(t, before.status), Guards: testBeforeAckGuards(func(context.Context, V1Alpha2GuardScope) error { return nil })}
	bound, err := bindBeforeAckTarget(before, req.RequestID, prefix, "", req.Target)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := bound.operationID()
	if err != nil {
		t.Fatal(err)
	}
	faulty := &lostSealResponseBucket{Bucket: bucket, head: prefix + "/archive/head.bin", fault: errors.New("lost HEAD response")}
	if _, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, faulty, req); !errors.Is(err, faulty.fault) {
		t.Fatalf("expected lost seal response: %v", err)
	}
	archive, err := recovery.NewAppendOnlyManager(bucket, prefix, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if err := archive.VerifyRecoverySeal(ctx, owner); err != nil {
		t.Fatal(err)
	}
	if err := emptyBeforeAckTarget(ctx, bucket, bound.TargetPrefix); err != nil {
		t.Fatal(err)
	}
	reserved, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	if !hasV1Alpha2Transition(reserved.Transition()) {
		t.Fatal("missing reservation after seal")
	}
	req.Automatic = &V1Alpha2AutomaticAttempt{Authority: before.Authority(), AdminToken: "admin", Policy: AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}, SuspectedSince: time.Now().Add(-time.Minute)}
	probe := func(context.Context, object, types.ClusterID, quepaxa.NodeID, string) (network.VoterRecoveryStatus, bool) {
		t.Fatal("reserved recovery incorrectly reassessed the sealed source")
		return network.VoterRecoveryStatus{}, false
	}
	result, err := executeBeforeAckRecovery(ctx, store, faulty, req, probe)
	if err != nil {
		t.Fatal(err)
	}
	after, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	if faulty.writes != 1 || result.OperationID != owner || result.TargetPrefix != bound.TargetPrefix || result.AnchorHash == ([32]byte{}) || reserved.status.resourceVersion != after.status.resourceVersion {
		t.Fatalf("resume did not reuse the seal and reservation: writes=%d result=%+v", faulty.writes, result)
	}
}

type readOnlyBeforeAckBucket struct {
	thanosobjstore.Bucket
	hide   string
	writes int
}

func (b *readOnlyBeforeAckBucket) Upload(context.Context, string, io.Reader, ...thanosobjstore.ObjectUploadOption) error {
	b.writes++
	return errors.New("unexpected upload")
}
func (b *readOnlyBeforeAckBucket) Delete(context.Context, string) error {
	b.writes++
	return errors.New("unexpected delete")
}
func (b *readOnlyBeforeAckBucket) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if key == b.hide {
		return nil, errors.New("missing verification object")
	}
	return b.Bucket.Get(ctx, key)
}

func TestBeforeAckTargetVerificationReadOnly(t *testing.T) {
	ctx := t.Context()
	store, ref, bucket, prefix, _, _ := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck)
	before, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	req := V1Alpha2BeforeAckRequest{Source: ref, RequestID: "verify", SourcePrefix: prefix, Target: stagedBeforeAckTarget(t, before.status), Guards: testBeforeAckGuards(func(context.Context, V1Alpha2GuardScope) error { return nil })}
	result, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, bucket, req)
	if err != nil {
		t.Fatal(err)
	}
	live, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	read := &readOnlyBeforeAckBucket{Bucket: bucket}
	verify := func(r V1Alpha2BeforeAckResult) error { return VerifyV1Alpha2BeforeAckTarget(ctx, store, read, req, r) }
	if err := verify(result); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*V1Alpha2BeforeAckResult){
		"owner":    func(r *V1Alpha2BeforeAckResult) { r.OperationID += "x" },
		"prefix":   func(r *V1Alpha2BeforeAckResult) { r.TargetPrefix += "x" },
		"anchor":   func(r *V1Alpha2BeforeAckResult) { r.AnchorHash[0] ^= 1 },
		"tip":      func(r *V1Alpha2BeforeAckResult) { r.Cut.Tip++ },
		"manifest": func(r *V1Alpha2BeforeAckResult) { r.Cut.ManifestHash = "" },
		"chain":    func(r *V1Alpha2BeforeAckResult) { r.Cut.PrefixHash = "" },
	} {
		altered := result
		change(&altered)
		if err := verify(altered); err == nil {
			t.Fatalf("accepted modified %s", name)
		}
	}
	for _, key := range []string{prefix + "/archive/managed-recovery-target.json", prefix + "/archive/head.bin", recovery.GenerationAnchorKey(result.TargetPrefix), result.TargetPrefix + "/fork/intent.json", result.TargetPrefix + "/archive/head.bin"} {
		read.hide = key
		if err := verify(result); err == nil {
			t.Fatalf("verified without %s", key)
		}
	}
	read.hide = ""
	if err := verify(result); err != nil {
		t.Fatal(err)
	}
	current, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	if current.status.resourceVersion != live.status.resourceVersion {
		t.Fatal("verification changed authority")
	}
	_, obs, err := updateV1Alpha2Admission(ctx, store, current, func(auth map[string]json.RawMessage) { delete(auth, "transition") })
	if err != nil || obs != V1Alpha2CASApplied {
		t.Fatalf("clear test reservation: %s %v", obs, err)
	}
	if err := verify(result); err == nil {
		t.Fatal("accepted missing reservation")
	}
	if read.writes != 0 {
		t.Fatalf("verification attempted %d writes", read.writes)
	}
}

func TestBeforeAckRecoveryRestoresWinningSeal(t *testing.T) {
	ctx := t.Context()
	var archive *recovery.Manager
	var core *quepaxa.Core
	store, ref, bucket, prefix, _, replicas := testV1Alpha2ClusterWithArchive(t, types.ObjectStoreDurabilityBeforeAck, func(m *recovery.Manager, c *quepaxa.Core) { archive, core = m, c })
	before, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	req := V1Alpha2BeforeAckRequest{Source: ref, RequestID: "recover", SourcePrefix: prefix, Target: stagedBeforeAckTarget(t, before.status)}
	calls := 0
	req.Guards = testBeforeAckGuards(func(ctx context.Context, s V1Alpha2GuardScope) error {
		calls++
		if calls != 2 {
			return nil
		}
		// A legitimate publication can win between rehearsal and the HEAD CAS.
		raw, err := types.EncodeSQLBatchItem(types.SQLCommand{RequestID: "late", SQL: "CREATE TABLE late (id INTEGER)"})
		if err != nil {
			return err
		}
		if _, _, err := core.Propose(ctx, types.AssembleSQLBatch([][]byte{raw})); err != nil {
			return err
		}
		return archive.SyncThrough(ctx, core, core.Tip())
	})
	initial := core.Tip()
	req.Automatic = &V1Alpha2AutomaticAttempt{Authority: before.Authority(), AdminToken: "admin", Policy: AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 1}, SuspectedSince: time.Now().Add(-time.Minute)}
	probe := func(context.Context, object, types.ClusterID, quepaxa.NodeID, string) (network.VoterRecoveryStatus, bool) {
		return network.VoterRecoveryStatus{}, false
	}
	result, err := executeBeforeAckRecovery(ctx, store, bucket, req, probe)
	if err != nil {
		t.Fatal(err)
	}
	if result.Cut.Tip != uint64(core.Tip()) || core.Tip() <= initial || result.AnchorHash == ([32]byte{}) {
		t.Fatalf("stale restore: %+v", result)
	}
	// Manual retry must reuse the exact automatic operation and cut.
	req.Automatic = nil
	again, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, bucket, req)
	if err != nil || again != result {
		t.Fatalf("retry: %+v %v", again, err)
	}
	after, err := LoadV1Alpha2Admission(ctx, store, ref)
	if err != nil {
		t.Fatal(err)
	}
	pending, ok := after.Pending()
	want, _ := before.Pending()
	if !ok || pending != want || !sameJSON(after.Evidence(), before.Evidence()) || !hasV1Alpha2Transition(after.Transition()) || replicas() != 3 {
		t.Fatal("source evidence, pending or deployment changed")
	}
	req.Target.StorageRoot = "other"
	if _, err := ExecuteV1Alpha2BeforeAckRecovery(ctx, store, bucket, req); err == nil {
		t.Fatal("accepted different target")
	}
}

func (v testBeforeAckGuards) VerifyBeforeAckGuards(ctx context.Context, s V1Alpha2GuardScope) error {
	return v(ctx, s)
}

func TestPrepareV1Alpha2WholeGenerationRecoveryContracts(t *testing.T) {
	ctx := context.Background()
	policy := AutoPolicy{FailureGraceSeconds: 30, CooldownSeconds: 60, MaxRecoveriesPerDay: 3, AllowDataLoss: false}

	t.Run("rejects indexed Graph before scale fence or seal", func(t *testing.T) {
		profile := phase9GraphRuntimeProfile()
		profile.Storage.LocalGraphNodePropertyIndexes = []types.GraphNodePropertyIndex{{Label: "Item", Property: "id"}}
		cluster := namespacedProfileCluster(t, "ns", "uid", "profile.json")
		cluster["spec"].(map[string]any)["applicationProtocol"] = profile.ApplicationProtocol
		body, err := json.Marshal(profile)
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				t.Errorf("unexpected mutation %s", r.Method)
			}
			switch {
			case strings.HasSuffix(r.URL.Path, "/rhizaclusters/cluster"):
				_ = json.NewEncoder(w).Encode(cluster)
			case strings.HasSuffix(r.URL.Path, "/secrets/runtime"):
				_ = json.NewEncoder(w).Encode(map[string]any{
					"apiVersion": "v1", "kind": "Secret",
					"metadata": map[string]any{"name": "runtime", "namespace": "ns", "uid": "secret", "resourceVersion": "1"},
					"data":     map[string][]byte{"profile.json": body},
				})
			default:
				t.Errorf("unexpected request %s", r.URL.Path)
				http.NotFound(w, r)
			}
		}))
		defer server.Close()
		store := &V1Alpha2StatusStore{Kube: profileTestKube(t, server, "ns")}
		bucket := thanosobjstore.NewInMemBucket()
		defer bucket.Close()
		fencer := &stubV1Alpha2Fencer{}
		ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "cluster", UID: "uid"}
		_, err = PrepareV1Alpha2WholeGenerationRecovery(ctx, store, ref, "indexed", policy, bucket, "source", profile.ApplicationProtocol, fencer)
		if err == nil || !strings.Contains(err.Error(), "does not support indexed Graph") || fencer.seen != nil {
			t.Fatalf("fence=%v err=%v", fencer.seen, err)
		}
		if err := emptyBeforeAckTarget(ctx, bucket, "source"); err != nil {
			t.Fatal(err)
		}
	})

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
