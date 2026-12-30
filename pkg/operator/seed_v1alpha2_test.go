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

	// Non-guard Seed profile also resolves its rhiza-anchor ConfigMap.
	nonGuard := p
	nonGuard.Service = ""
	nonGuard.WriterImage = ""
	nonGuard.Policy = AutoPolicy{}
	storedCM = nil
	ngAssignment, _, err := buildV1Alpha2RuntimePlan(ref, "seeded-logical", "dep-uid-1", nonGuard, nil, true)
	if err != nil {
		t.Fatalf("buildV1Alpha2RuntimePlan(non-guard seed): %v", err)
	}
	if !strings.HasPrefix(ngAssignment.AssignmentID, seedAssignmentPrefix) {
		t.Fatalf("expected %q prefix, got %q", seedAssignmentPrefix, ngAssignment.AssignmentID)
	}
	ngTarget := V1Alpha2BeforeAckTarget{Ref: ref, Assignment: ngAssignment}
	if err := installSeedPin(ctx, k, nonGuard, ngTarget, wantHash); err != nil {
		t.Fatalf("installSeedPin(non-guard): %v", err)
	}
	guarded, gotPin, err = ManagedGenerationGuard(ctx, k, ref, nonGuard, ngAssignment, "")
	if err != nil || !guarded || gotPin != wantHash {
		t.Fatalf("ManagedGenerationGuard(non-guard seed): guarded=%v pin=%x err=%v", guarded, gotPin, err)
	}
}

func TestMaterializeV1Alpha2SeedRejectsAnchorMismatch(t *testing.T) {
	ctx := context.Background()
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "seeded-root", UID: "seed-uid-2"}
	p := testGuardProfile()
	p.ApplicationProtocol = opcontract.ManagedRequestAppendOnlyApplicationProtocol
	p.EvidenceFormat = opcontract.ManagedRequestAppendOnlyApplicationProtocol

	assignment, bootstrap, err := buildV1Alpha2RuntimePlan(ref, "seeded-logical", "dep-uid-2", p, nil, true)
	if err != nil {
		t.Fatal(err)
	}

	bucket := objstore.NewInMemBucket()
	sourcePrefix := "root/old-uid/g0/init-1/storage-1"
	srcAnchor := recovery.GenerationAnchor{
		Version:             2,
		OperationID:         "prior-op",
		SourcePrefix:        "root/older",
		TargetPrefix:        sourcePrefix,
		SourceManifest:      hashJSON("manifest"),
		SourceTip:           10,
		SourcePrefixHash:    hashJSON("prefix"),
		SourceBootstrap:     hashJSON("bootstrap"),
		TargetMembership:    recovery.MembershipRecord{Version: recovery.MembershipRecordVersion, Durability: "before-ack"},
		Checkpoint:          recovery.GenerationCheckpoint{Index: 10, RootHash: hashJSON("root"), StateHash: hashJSON("state")},
		ApplicationProtocol: opcontract.ManagedRequestAppendOnlyApplicationProtocol,
		Reconfiguration:     bootstrap.Reconfiguration,
	}
	raw, _ := json.Marshal(srcAnchor)
	sum := sha256.Sum256(raw)
	if err := bucket.Upload(ctx, recovery.GenerationAnchorKey(sourcePrefix), bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}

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
			SourceBootstrapMembers: testSeedMembers(),
		},
		Workload: V1Alpha2Workload{PodTemplate: V1Alpha2PodTemplate{Spec: V1Alpha2PodSpec{Containers: []V1Alpha2Container{{Name: "app", Image: p.WriterImage}}}}},
	}

	if _, err := materializeV1Alpha2Seed(ctx, nil, ref, spec, p, assignment, bootstrap); err == nil || !strings.Contains(err.Error(), "expectedAnchorHash") {
		t.Fatalf("expected anchor mismatch error, got: %v", err)
	}

	// Correct hash, but sourceBootstrapMembers hash does not match source anchor membership -> must fail closed.
	spec.SeedSource.ExpectedAnchorHash = hex.EncodeToString(sum[:])
	if _, err := materializeV1Alpha2Seed(ctx, nil, ref, spec, p, assignment, bootstrap); err == nil || !strings.Contains(err.Error(), "sourceBootstrapMembers") {
		t.Fatalf("expected membership hash mismatch error, got: %v", err)
	}
}
