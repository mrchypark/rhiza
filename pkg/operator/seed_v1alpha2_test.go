package operator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

func testSeedMembers() []V1Alpha2SeedMember {
	var k1, k2, k3 quepaxa.PublicKey
	k1[0], k2[0], k3[0] = 1, 2, 3
	return []V1Alpha2SeedMember{
		{ID: "node-1", PublicKey: k1},
		{ID: "node-2", PublicKey: k2},
		{ID: "node-3", PublicKey: k3},
	}
}

func TestValidateV1Alpha2SeedSpec(t *testing.T) {
	seed := "Seed"
	create := "Create"
	replicas := int32(3)
	validHash := strings.Repeat("a", 64)
	baseCluster := func() V1Alpha2Cluster {
		return V1Alpha2Cluster{
			APIVersion: V1Alpha2APIVersion,
			Kind:       "RhizaCluster",
			Spec: V1Alpha2ClusterSpec{
				LogicalID:           "seeded-app",
				Replicas:            &replicas,
				GenesisIntent:       &seed,
				ApplicationProtocol: opcontract.ManagedRequestAppendOnlyApplicationProtocol,
				RuntimeProfileRef:   &V1Alpha2RuntimeProfileRef{Name: "rhiza-profile"},
				SeedSource: &V1Alpha2SeedSource{
					SourcePrefix:           "root/old-uid/g0/init-1/storage-1",
					ExpectedAnchorHash:     validHash,
					SourceBootstrapMembers: testSeedMembers(),
				},
				Workload: V1Alpha2Workload{
					PodTemplate: V1Alpha2PodTemplate{
						Spec: V1Alpha2PodSpec{
							Containers: []V1Alpha2Container{{Name: "app", Image: "example/app:v1"}},
						},
					},
				},
			},
		}
	}

	if err := ValidateV1Alpha2Cluster(baseCluster()); err != nil {
		t.Fatalf("valid Seed cluster rejected: %v", err)
	}

	// Missing seedSource when genesisIntent == Seed.
	c := baseCluster()
	c.Spec.SeedSource = nil
	if err := ValidateV1Alpha2Cluster(c); err == nil {
		t.Fatal("Seed without seedSource must fail")
	}

	// seedSource present when genesisIntent == Create.
	c = baseCluster()
	c.Spec.GenesisIntent = &create
	if err := ValidateV1Alpha2Cluster(c); err == nil {
		t.Fatal("Create with seedSource must fail")
	}

	// Seed with persistentVolume must fail.
	c = baseCluster()
	c.Spec.PersistentVolume = &V1Alpha2PersistentVolume{Size: "10Gi"}
	if err := ValidateV1Alpha2Cluster(c); err == nil {
		t.Fatal("Seed with persistentVolume must fail")
	}

	// Path traversal or leading/trailing slash in sourcePrefix must fail.
	for _, bad := range []string{"", "/root/a", "root/a/", "root/../a", "root/a "} {
		c = baseCluster()
		c.Spec.SeedSource.SourcePrefix = bad
		if err := ValidateV1Alpha2Cluster(c); err == nil {
			t.Fatalf("bad sourcePrefix %q must fail", bad)
		}
	}

	// Invalid expectedAnchorHash must fail.
	c = baseCluster()
	c.Spec.SeedSource.ExpectedAnchorHash = "not-a-hash"
	if err := ValidateV1Alpha2Cluster(c); err == nil {
		t.Fatal("invalid expectedAnchorHash must fail")
	}

	// Mutating seedSource on update must fail.
	old := baseCluster()
	next := baseCluster()
	next.Spec.SeedSource = &V1Alpha2SeedSource{
		SourcePrefix:           "root/other/g0/init-1/storage-1",
		ExpectedAnchorHash:     validHash,
		SourceBootstrapMembers: testSeedMembers(),
	}
	if err := ValidateV1Alpha2ClusterUpdate(old, next); err == nil {
		t.Fatal("mutating seedSource on update must fail")
	}
}

func TestManagedGenerationGuardSeedAnchorPin(t *testing.T) {
	ctx := context.Background()
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "seeded-root", UID: "seed-uid-1"}
	p := testGuardProfile()
	p.ApplicationProtocol = opcontract.ManagedRequestAppendOnlyApplicationProtocol
	p.EvidenceFormat = opcontract.ManagedRequestAppendOnlyApplicationProtocol

	assignment, _, err := buildV1Alpha2RuntimePlan(ref, "seeded-logical", "dep-uid-1", p, nil, true)
	if err != nil {
		t.Fatalf("buildV1Alpha2RuntimePlan(seeded=true): %v", err)
	}
	if !strings.HasPrefix(assignment.AssignmentID, guardSeedAssignmentPrefix) {
		t.Fatalf("expected %q prefix, got %q", guardSeedAssignmentPrefix, assignment.AssignmentID)
	}

	var storedCM object
	k := incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/namespaces/ns/configmaps":
			if err := json.NewDecoder(r.Body).Decode(&storedCM); err != nil {
				t.Error(err)
				return
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(storedCM)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/ns/configmaps/"+guardPinName(ref):
			if storedCM == nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(storedCM)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
	})

	// Before pin is installed, ManagedGenerationGuard must fail closed (never fall back to E0).
	if _, _, err := ManagedGenerationGuard(ctx, k, ref, p, assignment, p.GuardVersion()); err == nil {
		t.Fatal("Seed cluster without rhiza-anchor ConfigMap must not fall back to E0")
	}

	// After installSeedPin installs the immutable anchor ConfigMap, ManagedGenerationGuard returns the exact pin.
	wantHash := sha256.Sum256([]byte("seeded-anchor"))
	target := V1Alpha2BeforeAckTarget{Ref: ref, Assignment: assignment}
	if err := installSeedPin(ctx, k, p, target, wantHash); err != nil {
		t.Fatalf("installSeedPin: %v", err)
	}
	guarded, gotPin, err := ManagedGenerationGuard(ctx, k, ref, p, assignment, p.GuardVersion())
	if err != nil || !guarded || gotPin != wantHash {
		t.Fatalf("ManagedGenerationGuard(seed): guarded=%v pin=%x err=%v", guarded, gotPin, err)
	}

	// Non-guard Seed profile must be rejected (Seed is NoPVC/guard-only).
	nonGuard := p
	nonGuard.Service = ""
	nonGuard.WriterImage = ""
	nonGuard.Policy = AutoPolicy{}
	if _, _, err := buildV1Alpha2RuntimePlan(ref, "seeded-logical", "dep-uid-1", nonGuard, nil, true); err == nil {
		t.Fatal("buildV1Alpha2RuntimePlan(non-guard seed) must fail closed")
	}
	if _, _, err := ManagedGenerationGuard(ctx, k, ref, nonGuard, assignment, ""); err == nil {
		t.Fatal("ManagedGenerationGuard(non-guard profile with guard-seed assignment) must fail closed")
	}
}

func seedTestKube(t *testing.T, ref V1Alpha2ClusterRef, allowSSAR bool, existingPin object) *Kubernetes {
	t.Helper()
	return incidentClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == guardAccessReviewPath:
			var reply object
			if allowSSAR {
				reply = object{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": object{"allowed": true}}
			} else {
				reply = object{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": object{"allowed": false, "denied": true}}
			}
			_ = json.NewEncoder(w).Encode(reply)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+ref.Namespace+"/configmaps/"+guardPinName(ref):
			if existingPin == nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(existingPin)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
	})
}

func TestSeedAssignmentIDBindsToBootstrapMembers(t *testing.T) {
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "seeded-root", UID: "seed-uid-members"}
	p := testGuardProfile()
	p.ApplicationProtocol = opcontract.ManagedRequestAppendOnlyApplicationProtocol
	p.EvidenceFormat = opcontract.ManagedRequestAppendOnlyApplicationProtocol

	m1 := []V1Alpha2BootstrapMember{
		{Member: quepaxa.Member{ID: "n1", URL: "quic://10.0.0.1:4201", PeerURL: "quic://10.0.0.1:4201", LogURL: "quic://10.0.0.1:4201", PublicKey: quepaxa.PublicKey{1}}, PodUID: "pod-1"},
		{Member: quepaxa.Member{ID: "n2", URL: "quic://10.0.0.2:4201", PeerURL: "quic://10.0.0.2:4201", LogURL: "quic://10.0.0.2:4201", PublicKey: quepaxa.PublicKey{2}}, PodUID: "pod-2"},
		{Member: quepaxa.Member{ID: "n3", URL: "quic://10.0.0.3:4201", PeerURL: "quic://10.0.0.3:4201", LogURL: "quic://10.0.0.3:4201", PublicKey: quepaxa.PublicKey{3}}, PodUID: "pod-3"},
	}
	m2 := []V1Alpha2BootstrapMember{
		{Member: quepaxa.Member{ID: "n1", URL: "quic://10.0.0.11:4201", PeerURL: "quic://10.0.0.11:4201", LogURL: "quic://10.0.0.11:4201", PublicKey: quepaxa.PublicKey{10}}, PodUID: "pod-1-restarted"},
		{Member: quepaxa.Member{ID: "n2", URL: "quic://10.0.0.2:4201", PeerURL: "quic://10.0.0.2:4201", LogURL: "quic://10.0.0.2:4201", PublicKey: quepaxa.PublicKey{2}}, PodUID: "pod-2"},
		{Member: quepaxa.Member{ID: "n3", URL: "quic://10.0.0.3:4201", PeerURL: "quic://10.0.0.3:4201", LogURL: "quic://10.0.0.3:4201", PublicKey: quepaxa.PublicKey{3}}, PodUID: "pod-3"},
	}
	a1, _, err := buildV1Alpha2RuntimePlan(ref, "seeded-logical", "dep-uid", p, m1, true)
	if err != nil {
		t.Fatal(err)
	}
	a2, _, err := buildV1Alpha2RuntimePlan(ref, "seeded-logical", "dep-uid", p, m2, true)
	if err != nil {
		t.Fatal(err)
	}
	if a1.AssignmentID == a2.AssignmentID {
		t.Fatalf("expected member-bound seed AssignmentID to change on Pod restart, both got %q", a1.AssignmentID)
	}
	if !validSeedAssignmentID(a1.AssignmentID, guardSeedAssignmentBase(ref, "dep-uid", p)) ||
		!validSeedAssignmentID(a2.AssignmentID, guardSeedAssignmentBase(ref, "dep-uid", p)) {
		t.Fatalf("unexpected seed AssignmentID format: %q / %q", a1.AssignmentID, a2.AssignmentID)
	}
}

func TestMaterializeV1Alpha2SeedRejectsInvalidSourcesAndPreconditions(t *testing.T) {
	ctx := context.Background()
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "seeded-root", UID: "seed-uid-2"}
	p := testGuardProfile()
	p.ApplicationProtocol = opcontract.ManagedRequestAppendOnlyApplicationProtocol
	p.EvidenceFormat = opcontract.ManagedRequestAppendOnlyApplicationProtocol

	assignment, bootstrap, err := buildV1Alpha2RuntimePlan(ref, "seeded-logical", "dep-uid-2", p, nil, true)
	if err != nil {
		t.Fatal(err)
	}

	sourcePrefix := "root/old-uid/g0/init-1/storage-1"
	srcMembers := testSeedMembers()
	qMembers := make([]quepaxa.Member, 0, len(srcMembers))
	for _, m := range srcMembers {
		qMembers = append(qMembers, quepaxa.Member{ID: m.ID, PublicKey: m.PublicKey})
	}
	srcMembership := recovery.NewMembershipRecord("storage-1", qMembers, string(bootstrap.Durability))
	srcMembership.ArchiveCodec = guardArchiveCodec(p)

	uploadAnchor := func(b *objstore.InMemBucket, m recovery.MembershipRecord) string {
		srcAnchor := recovery.GenerationAnchor{
			Version:             2,
			OperationID:         "prior-op",
			SourcePrefix:        "root/older",
			TargetPrefix:        sourcePrefix,
			SourceManifest:      hashJSON("manifest"),
			SourceTip:           10,
			SourcePrefixHash:    hashJSON("prefix"),
			SourceBootstrap:     hashJSON("bootstrap"),
			TargetMembership:    m,
			Checkpoint:          recovery.GenerationCheckpoint{Index: 10, RootHash: hashJSON("root"), StateHash: hashJSON("state")},
			ApplicationProtocol: opcontract.ManagedRequestAppendOnlyApplicationProtocol,
			Reconfiguration:     bootstrap.Reconfiguration,
		}
		raw, _ := json.Marshal(srcAnchor)
		sum := sha256.Sum256(raw)
		if err := b.Upload(ctx, recovery.GenerationAnchorKey(sourcePrefix), bytes.NewReader(raw)); err != nil {
			t.Fatal(err)
		}
		return hex.EncodeToString(sum[:])
	}

	bucket := objstore.NewInMemBucket()
	anchorHex := uploadAnchor(bucket, srcMembership)

	prev := openSeedBucket
	openSeedBucket = func(context.Context, V1Alpha2RuntimeProfile) (objstore.Bucket, error) { return bucket, nil }
	t.Cleanup(func() { openSeedBucket = prev })

	seed := "Seed"
	replicas := int32(3)
	spec := V1Alpha2ClusterSpec{
		LogicalID:           "seeded-logical",
		Replicas:            &replicas,
		GenesisIntent:       &seed,
		ApplicationProtocol: opcontract.ManagedRequestAppendOnlyApplicationProtocol,
		RuntimeProfileRef:   &V1Alpha2RuntimeProfileRef{Name: p.ProfileSecretName},
		SeedSource: &V1Alpha2SeedSource{
			SourcePrefix:           sourcePrefix,
			ExpectedAnchorHash:     strings.Repeat("f", 64), // wrong hash
			SourceBootstrapMembers: srcMembers,
		},
		Workload: V1Alpha2Workload{PodTemplate: V1Alpha2PodTemplate{Spec: V1Alpha2PodSpec{Containers: []V1Alpha2Container{{Name: "app", Image: p.WriterImage}}}}},
	}

	// 1. Precondition: RBAC denied must fail before touching S3.
	deniedKube := seedTestKube(t, ref, false, nil)
	if _, err := materializeV1Alpha2SeedArchive(ctx, deniedKube, ref, spec, p, assignment, bootstrap); err == nil || !strings.Contains(err.Error(), "guard access not established") {
		t.Fatalf("expected RBAC denial error, got: %v", err)
	}

	// 2. Precondition: colliding rhiza-anchor ConfigMap with different assignment must fail before touching S3.
	collidingCM := object{
		"immutable": true,
		"metadata":  object{"name": guardPinName(ref), "namespace": ref.Namespace},
		"data":      object{"anchor": strings.Repeat("a", 64), "assignment": strings.Repeat("b", 64)},
	}
	collideKube := seedTestKube(t, ref, true, collidingCM)
	if _, err := materializeV1Alpha2SeedArchive(ctx, collideKube, ref, spec, p, assignment, bootstrap); err == nil || !strings.Contains(err.Error(), "already exists with a different assignment") {
		t.Fatalf("expected colliding ConfigMap error, got: %v", err)
	}

	okKube := seedTestKube(t, ref, true, nil)

	// 3. Wrong expectedAnchorHash must fail closed.
	if _, err := materializeV1Alpha2SeedArchive(ctx, okKube, ref, spec, p, assignment, bootstrap); err == nil || !strings.Contains(err.Error(), "expectedAnchorHash") {
		t.Fatalf("expected anchor mismatch error, got: %v", err)
	}

	// 4. Archive codec mismatch must fail closed before opening/sealing source.
	badCodecMembership := srcMembership
	badCodecMembership.ArchiveCodec = recovery.ArchiveCodecInlineS2
	if badCodecMembership.ArchiveCodec == guardArchiveCodec(p) {
		badCodecMembership.ArchiveCodec = ""
	}
	spec.SeedSource.ExpectedAnchorHash = uploadAnchor(bucket, badCodecMembership)
	if _, err := materializeV1Alpha2SeedArchive(ctx, okKube, ref, spec, p, assignment, bootstrap); err == nil || !strings.Contains(err.Error(), "archive codec") {
		t.Fatalf("expected archive codec mismatch error, got: %v", err)
	}

	// 5. Durability mismatch must fail closed.
	badDurMembership := srcMembership
	badDurMembership.Durability = "async"
	spec.SeedSource.ExpectedAnchorHash = uploadAnchor(bucket, badDurMembership)
	if _, err := materializeV1Alpha2SeedArchive(ctx, okKube, ref, spec, p, assignment, bootstrap); err == nil || !strings.Contains(err.Error(), "durability") {
		t.Fatalf("expected durability mismatch error, got: %v", err)
	}

	// 6. Correct hash & codec, but sourceBootstrapMembers do not match anchor membership -> fail closed.
	spec.SeedSource.ExpectedAnchorHash = anchorHex
	_ = uploadAnchor(bucket, srcMembership)
	wrongMembers := testSeedMembers()
	wrongMembers[0].PublicKey = quepaxa.PublicKey{99}
	spec.SeedSource.SourceBootstrapMembers = wrongMembers
	if _, err := materializeV1Alpha2SeedArchive(ctx, okKube, ref, spec, p, assignment, bootstrap); err == nil || !strings.Contains(err.Error(), "sourceBootstrapMembers") {
		t.Fatalf("expected membership hash mismatch error, got: %v", err)
	}
}
