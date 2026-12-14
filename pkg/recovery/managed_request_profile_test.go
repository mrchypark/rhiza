package recovery

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

func TestManagedRequestHandoffPolicyIsExplicit(t *testing.T) {
	for _, tc := range []struct {
		policy  sqlpolicy.MaterializationPolicy
		version int
	}{{sqlpolicy.LegacyMaterializationPolicy, 1}, {sqlpolicy.ManagedSQLKVMaterializationPolicy, 2}, {sqlpolicy.ManagedRequestMaterializationPolicy, 3}} {
		got, err := preparedVersion(tc.policy, types.DefaultIdempotencyWindowSlots)
		if err != nil || got != tc.version {
			t.Fatalf("policy=%d version=%d want=%d error=%v", tc.policy, got, tc.version, err)
		}
	}
	if _, err := preparedVersion(sqlpolicy.MaterializationPolicy(999), types.DefaultIdempotencyWindowSlots); err == nil {
		t.Fatal("unknown handoff policy accepted")
	}
	if _, err := preparedVersion(sqlpolicy.LegacyMaterializationPolicy, 1024); err == nil {
		t.Fatal("legacy nondefault window accepted")
	}
}

func TestManagedRequestGenerationAnchorRequiresTrustedRegistration(t *testing.T) {
	members := []quepaxa.Member{{ID: "fresh", PublicKey: testPublicKey("fresh")}}
	target := NewMembershipRecord("fresh", members, "before-ack")
	other := NewMembershipRecord("other", members, "before-ack")
	for _, tc := range []struct {
		protocol string
		policy   sqlpolicy.MaterializationPolicy
		wrong    sqlpolicy.MaterializationPolicy
	}{
		{sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, sqlpolicy.ManagedRequestMaterializationPolicy, sqlpolicy.ManagedGraphRequestMaterializationPolicy},
		{sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol, sqlpolicy.ManagedGraphRequestMaterializationPolicy, sqlpolicy.ManagedRequestMaterializationPolicy},
	} {
		t.Run(tc.protocol, func(t *testing.T) {
			ctx := t.Context()
			bucket := objstore.NewInMemBucket()
			defer bucket.Close()
			digest := strings.Repeat("a", 64)
			anchor := GenerationAnchor{
				Version: 2, OperationID: "restore", ApplicationProtocol: tc.protocol,
				SourcePrefix: "source", TargetPrefix: "fresh", TargetMembership: target,
				SourceTip: 1, SourceManifest: digest, SourcePrefixHash: digest, SourceBootstrap: digest,
				Checkpoint: GenerationCheckpoint{Index: 1, RootHash: digest, StateHash: digest},
			}
			data := mustJSON(anchor)
			pin := sha256.Sum256(data)
			const missing = "expected generation anchor and immutable membership are required"
			const mismatch = "generation anchor does not match target registration"
			reject := func(b objstore.Bucket, m MembershipRecord, hash [32]byte, policy sqlpolicy.MaterializationPolicy, want string) {
				t.Helper()
				got, err := VerifyGenerationAnchorForPolicy(ctx, b, "fresh", m, hash, policy)
				if err == nil || err.Error() != want || got != (GenerationAnchor{}) {
					t.Fatalf("expected no anchor and %q, got %+v, %v", want, got, err)
				}
			}
			// Neither registration input may be inferred from the bucket.
			reject(nil, target, [32]byte{}, tc.policy, missing)
			reject(nil, MembershipRecord{}, pin, tc.policy, missing)
			reject(bucket, target, pin, tc.policy, mismatch)
			if err := bucket.Upload(ctx, GenerationAnchorKey("fresh"), bytes.NewReader(data)); err != nil {
				t.Fatal(err)
			}
			wrong := pin
			wrong[0] ^= 1
			reject(bucket, target, wrong, tc.policy, mismatch)
			reject(bucket, other, pin, tc.policy, mismatch)
			reject(bucket, target, pin, tc.wrong, "managed generation anchor protocol mismatch")
			reject(bucket, target, pin, sqlpolicy.ManagedSQLKVMaterializationPolicy, "generation anchor policy mismatch")
			// Even an exact pin and membership cannot replace the immutable fork intent.
			reject(bucket, target, pin, tc.policy, "generation anchor does not match fork intent")
		})
	}
}
