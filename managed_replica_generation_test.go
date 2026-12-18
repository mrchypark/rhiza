package rhiza

import (
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestManagedReplicaGenerationBindingValidation(t *testing.T) {
	members := []Member{{ID: "n1", PeerURL: "https://n1:9090", PublicKey: [32]byte{1}}}
	replicaMembers := []ReplicaMember{{ID: "n1", PeerURL: "https://n1:9090", PublicKey: [32]byte{1}}}
	binding, err := types.ManagedStorageBinding(types.ExecutionConfig{
		ClusterID:        "c1",
		ObjStoreProvider: "s3",
		ObjStoreEndpoint: "s3.local:9000",
		ObjStoreBucket:   "bkt",
		ObjStorePrefix:   "pref",
		ObjStoreRegion:   "us-east-1",
	})
	if err != nil {
		t.Fatalf("storage binding: %v", err)
	}
	digest, err := types.ManagedBootstrapPlanDigestForProtocol(
		"c1",
		members,
		binding,
		sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol,
		ObjectStoreDurabilityBeforeAck,
		true,
		sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol,
	)
	if err != nil {
		t.Fatalf("bootstrap plan digest: %v", err)
	}

	baseCfg := func(gen int64, anchor [32]byte) ManagedReplicaConfig {
		return ManagedReplicaConfig{
			ReplicaConfig: ReplicaConfig{
				ClusterID:        "c1",
				ReplicaID:        "reader-1",
				Members:          replicaMembers,
				AdminToken:       "tok",
				ObjStoreProvider: "s3",
				ObjStoreEndpoint: "s3.local:9000",
				ObjStoreBucket:   "bkt",
				ObjStorePrefix:   "pref",
				ObjStoreRegion:   "us-east-1",
			},
			BootstrapMembers:      members,
			ObjStoreDurability:    ObjectStoreDurabilityBeforeAck,
			EnableReconfiguration: true,
			GenerationAnchorHash:  anchor,
			Profile: network.ManagedPeerProfile{
				ApplicationProtocol: sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol,
				BootstrapPlanDigest: digest,
				Generation:          gen,
			},
		}
	}

	anchor := sha256.Sum256([]byte("gen-1-anchor"))

	// Generation 0 with non-zero anchor must fail closed.
	if _, err := baseCfg(0, anchor).binding(); err == nil || !strings.Contains(err.Error(), "generation zero") {
		t.Fatalf("expected generation zero anchor rejection, got %v", err)
	}

	// Recovered generation > 0 without anchor must fail closed.
	if _, err := baseCfg(1, [32]byte{}).binding(); err == nil || !strings.Contains(err.Error(), "GenerationAnchorHash") {
		t.Fatalf("expected missing GenerationAnchorHash rejection, got %v", err)
	}

	// Recovered generation > 0 with matching anchor succeeds.
	m, err := baseCfg(1, anchor).binding()
	if err != nil {
		t.Fatalf("expected recovered generation binding to succeed, got %v", err)
	}
	if m.profile.Generation != 1 || m.generationAnchorHash != anchor {
		t.Fatalf("unexpected bound generation/anchor: gen=%d anchor=%x", m.profile.Generation, m.generationAnchorHash)
	}
}
