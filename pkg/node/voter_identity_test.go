package node

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

// peerMember derives the public identity a peer token grants one node, so test
// members carry no secret.
func peerMember(clusterID string, id quepaxa.NodeID, token string) quepaxa.Member {
	return quepaxa.Member{ID: id, PublicKey: quepaxa.PublicKey(network.PeerPublicKey(types.ClusterID(clusterID), id, token))}
}

func voterTestConfig(t *testing.T) *types.ExecutionConfig {
	t.Helper()
	return &types.ExecutionConfig{DataDir: t.TempDir(), ClusterID: "cluster", NodeID: "a", ObjStoreProvider: "s3", ObjStoreBucket: "bucket", Members: []quepaxa.Member{peerMember("cluster", "a", "a-token"), peerMember("cluster", "b", "b-token"), peerMember("cluster", "c", "c-token")}}
}

func registerTestVoter(t *testing.T, config *types.ExecutionConfig, bucket objstore.Bucket, enroll bool) error {
	t.Helper()
	state, err := loadVoterIdentity(config)
	if err != nil {
		return err
	}
	wal, err := qlog.Open(filepath.Join(config.DataDir, "qlog"))
	if err != nil {
		return err
	}
	defer wal.Close()
	return ensureVoterIdentity(context.Background(), config, bucket, wal, state, enroll)
}

func TestVoterIdentityRejectsInvalidRemoteRegistration(t *testing.T) {
	const key = "cluster/voters/membership.json"
	const limit = 64 << 10
	for _, tc := range []struct {
		name   string
		size   int
		reason string
	}{
		{"empty", 0, "invalid remote registration"},
		{"malformed", 1, "immutable voter registration differs"},
		{"below limit", limit - 1, "immutable voter registration differs"},
		{"at limit", limit, "invalid remote registration"},
		{"above limit", limit + 1, "invalid remote registration"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config, bucket := voterTestConfig(t), objstore.NewInMemBucket()
			if err := registerTestVoter(t, config, bucket, false); err != nil {
				t.Fatal(err)
			}
			marker := filepath.Join(config.DataDir, "qlog", "voter-identity.json")
			before, err := os.ReadFile(marker)
			if err != nil {
				t.Fatal(err)
			}
			bad := bytes.Repeat([]byte{'{'}, tc.size)
			if err := bucket.Upload(t.Context(), key, bytes.NewReader(bad)); err != nil {
				t.Fatal(err)
			}
			err = registerTestVoter(t, config, bucket, false)
			if !errors.Is(err, ErrVoterStateLost) || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("got %v, want ErrVoterStateLost: %s", err, tc.reason)
			}
			if after, err := os.ReadFile(marker); err != nil || !bytes.Equal(before, after) {
				t.Fatalf("local registration changed: %v", err)
			}
			r, err := bucket.Get(t.Context(), key)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if got, err := io.ReadAll(r); err != nil || !bytes.Equal(got, bad) {
				t.Fatalf("remote registration changed: %v", err)
			}
		})
	}
}

func TestVoterIdentityRejectsLostWALBeforeVoting(t *testing.T) {
	for _, mode := range []types.ObjectStoreDurability{types.ObjectStoreDurabilityAsync, types.ObjectStoreDurabilityBeforeAck} {
		t.Run(string(mode), func(t *testing.T) {
			config, bucket := voterTestConfig(t), objstore.NewInMemBucket()
			config.ObjStoreDurability = mode
			if err := registerTestVoter(t, config, bucket, false); err != nil {
				t.Fatal(err)
			}
			// The remote archive can still be empty: recorder promises precede
			// decided-value publication in both durability modes.
			wal, err := qlog.Open(filepath.Join(config.DataDir, "qlog"))
			if err != nil {
				t.Fatal(err)
			}
			if err := wal.Append(qlog.Entry{Slot: 1, Type: qlog.EntryReceipt, Payload: []byte("unpublished recorder state")}); err != nil {
				t.Fatal(err)
			}
			if err := wal.Sync(); err != nil {
				t.Fatal(err)
			}
			if err := wal.Close(); err != nil {
				t.Fatal(err)
			}
			if err := registerTestVoter(t, config, bucket, false); err != nil {
				t.Fatalf("intact restart: %v", err)
			}
			lost := *config
			lost.DataDir = t.TempDir()
			if err := registerTestVoter(t, &lost, bucket, false); !errors.Is(err, ErrVoterStateLost) {
				t.Fatalf("empty replacement: %v", err)
			}
			if err := registerTestVoter(t, &lost, bucket, true); !errors.Is(err, ErrVoterStateLost) {
				t.Fatalf("enrollment bypass: %v", err)
			}
			if err := os.RemoveAll(filepath.Join(config.DataDir, "qlog")); err != nil {
				t.Fatal(err)
			}
			if err := registerTestVoter(t, config, bucket, false); !errors.Is(err, ErrVoterStateLost) {
				t.Fatalf("lost original WAL: %v", err)
			}
		})
	}
}

func TestVoterIdentityRejectsMissingManifestAndConfigurationChanges(t *testing.T) {
	config, bucket := voterTestConfig(t), objstore.NewInMemBucket()
	if err := registerTestVoter(t, config, bucket, false); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*types.ExecutionConfig){
		func(c *types.ExecutionConfig) { c.ClusterID = "other" },
		func(c *types.ExecutionConfig) { c.NodeID = "b" },
		func(c *types.ExecutionConfig) { c.Members = c.Members[:1] },
		func(c *types.ExecutionConfig) { c.ObjStorePrefix = "other" },
		func(c *types.ExecutionConfig) { c.ObjStoreDurability = types.ObjectStoreDurabilityBeforeAck },
	} {
		changed := *config
		change(&changed)
		if err := registerTestVoter(t, &changed, bucket, false); !errors.Is(err, ErrVoterStateLost) {
			t.Fatalf("configuration changed: %v", err)
		}
	}
	entries, err := filepath.Glob(filepath.Join(config.DataDir, "qlog", "manifest_*.bin"))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if err := os.Remove(entry); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := loadVoterIdentity(config); !errors.Is(err, ErrVoterStateLost) {
		t.Fatalf("missing manifest: %v", err)
	}
}

func TestVoterIdentityRequiresExplicitLegacyEnrollment(t *testing.T) {
	config, bucket := voterTestConfig(t), objstore.NewInMemBucket()
	wal, err := qlog.Open(filepath.Join(config.DataDir, "qlog"))
	if err != nil {
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	if err := registerTestVoter(t, config, bucket, false); !errors.Is(err, ErrVoterEnrollmentRequired) {
		t.Fatalf("automatic legacy adoption: %v", err)
	}
	if err := registerTestVoter(t, config, bucket, true); err != nil {
		t.Fatal(err)
	}
	if err := registerTestVoter(t, config, bucket, false); err != nil {
		t.Fatalf("registered restart: %v", err)
	}
}

func TestVoterIdentityResumesInterruptedRegistration(t *testing.T) {
	config, bucket := voterTestConfig(t), objstore.NewInMemBucket()
	if err := registerTestVoter(t, config, bucket, false); err != nil {
		t.Fatal(err)
	}
	state, err := loadVoterIdentity(config)
	if err != nil {
		t.Fatal(err)
	}
	// A crash after remote CAS but before the local completion marker must
	// resume with the SAME nonce, never allocate another voter identity.
	state.identity.Registered = false
	if err := writeVoterIdentity(config.DataDir, *state.identity); err != nil {
		t.Fatal(err)
	}
	if err := registerTestVoter(t, config, bucket, false); err != nil {
		t.Fatalf("retry: %v", err)
	}
	state, err = loadVoterIdentity(config)
	if err != nil || !state.identity.Registered {
		t.Fatalf("incomplete registration: %v", err)
	}
}

func TestVoterIdentityRejectsReplacementWALWithPreservedMarker(t *testing.T) {
	config, bucket := voterTestConfig(t), objstore.NewInMemBucket()
	if err := registerTestVoter(t, config, bucket, false); err != nil {
		t.Fatal(err)
	}
	marker, err := os.ReadFile(filepath.Join(config.DataDir, "qlog", "voter-identity.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(config.DataDir, "qlog")); err != nil {
		t.Fatal(err)
	}
	wal, err := qlog.Open(filepath.Join(config.DataDir, "qlog"))
	if err != nil {
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(config.DataDir, "qlog", "voter-identity.json"), marker, 0600); err != nil {
		t.Fatal(err)
	}
	for _, enroll := range []bool{false, true} {
		if err := registerTestVoter(t, config, bucket, enroll); !errors.Is(err, ErrVoterStateLost) {
			t.Fatalf("replacement WAL enroll=%v: %v", enroll, err)
		}
	}
}

func TestVoterIdentityCompletesPendingWALBinding(t *testing.T) {
	config, bucket := voterTestConfig(t), objstore.NewInMemBucket()
	wal, err := qlog.Open(filepath.Join(config.DataDir, "qlog"))
	if err != nil {
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	pending := voterIdentityFor(config)
	pending.Nonce = "0101010101010101010101010101010101010101010101010101010101010101"
	if err := writeVoterIdentity(config.DataDir, pending); err != nil {
		t.Fatal(err)
	}
	if err := registerTestVoter(t, config, bucket, false); err != nil {
		t.Fatal(err)
	}
	state, err := loadVoterIdentity(config)
	if err != nil || !state.identity.Registered || state.identity.Nonce != pending.Nonce {
		t.Fatalf("pending registration not completed: %v", err)
	}
}

func TestConcurrentVoterRegistrationHasOneWinner(t *testing.T) {
	config, bucket := voterTestConfig(t), objstore.NewInMemBucket()
	replacement := *config
	replacement.DataDir = t.TempDir()
	results := make(chan error, 2)
	for _, candidate := range []*types.ExecutionConfig{config, &replacement} {
		go func() { results <- registerTestVoter(t, candidate, bucket, false) }()
	}
	successes := 0
	for range 2 {
		err := <-results
		if err == nil {
			successes++
		} else if !errors.Is(err, ErrVoterStateLost) {
			t.Fatal(err)
		}
	}
	if successes != 1 {
		t.Fatalf("got %d registrations for one identity", successes)
	}
}

func TestVoterIdentityRejectsUnknownDurabilityHistory(t *testing.T) {
	config, bucket := voterTestConfig(t), objstore.NewInMemBucket()
	if err := registerTestVoter(t, config, bucket, false); err != nil {
		t.Fatal(err)
	}
	// A legacy record has no mode history. Editing the environment must not
	// retroactively promise that every historical acknowledgement was archived.
	state, err := loadVoterIdentity(config)
	if err != nil {
		t.Fatal(err)
	}
	record := []byte(`{"version":1,"cluster":"cluster","membership":"` + state.identity.Membership + `"}`)
	if err := bucket.Upload(context.Background(), "cluster/voters/membership.json", bytes.NewReader(record)); err != nil {
		t.Fatal(err)
	}
	if err := registerTestVoter(t, config, bucket, false); !errors.Is(err, ErrVoterStateLost) {
		t.Fatalf("unknown durability history accepted: %v", err)
	}
}

func TestLocalModeCannotRebindRegisteredVoter(t *testing.T) {
	config, bucket := voterTestConfig(t), objstore.NewInMemBucket()
	if err := registerTestVoter(t, config, bucket, false); err != nil {
		t.Fatal(err)
	}
	local := &types.ExecutionConfig{Local: true, DataDir: config.DataDir, NodeID: config.NodeID, ClusterID: config.ClusterID}
	n := New(local)
	if err := n.Open(context.Background()); !errors.Is(err, ErrVoterStateLost) {
		n.Shutdown()
		t.Fatalf("registered directory accepted: %v", err)
	}
	if err := registerTestVoter(t, config, bucket, false); err != nil {
		t.Fatalf("rejection altered original voter: %v", err)
	}
}
