package node

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/thanos-io/objstore"
)

const compressionRegistrationKey = "cluster/voters/membership.json"

func TestArchiveCompressionOpenFailurePreservesWAL(t *testing.T) {
	var available atomic.Bool
	store := &managedTestObjectStore{objects: make(map[string][]byte)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if available.Load() {
			store.serve(w, r)
			return
		}
		http.Error(w, "registration unavailable", http.StatusForbidden)
	}))
	defer server.Close()
	config := func() *types.ExecutionConfig {
		c := voterTestConfig(t)
		c.PeerToken = "a-token"
		c.ObjStoreBucket, c.ObjStoreRegion = "prepared-target", "us-east-1"
		c.ObjStoreEndpoint = strings.TrimPrefix(server.URL, "http://")
		c.ObjStoreAccessKey, c.ObjStoreSecretKey, c.ObjStoreInsecure = "test", "test", true
		return c
	}
	t.Run("raw mismatch", func(t *testing.T) {
		c := config()
		b := objstore.NewInMemBucket()
		defer b.Close()
		if err := registerTestVoter(t, c, b, false); err != nil {
			t.Fatal(err)
		}
		// A mutable WAL open removes unreferenced segments.
		leftover := filepath.Join(c.DataDir, "qlog", "seg_999.log")
		if err := os.WriteFile(leftover, []byte("retain"), 0600); err != nil {
			t.Fatal(err)
		}
		c.ObjStoreArchiveCompression = true
		if err := New(c).Open(t.Context()); !errors.Is(err, ErrVoterStateLost) {
			t.Fatalf("unexpected startup result: %v", err)
		}
		if data, err := os.ReadFile(leftover); err != nil || string(data) != "retain" {
			t.Fatalf("rejected startup changed WAL: %v", err)
		}
	})
	t.Run("retry registration", func(t *testing.T) {
		c := config()
		c.ObjStoreArchiveCompression = true
		for i := range 2 {
			err := New(c).Open(t.Context())
			if err == nil || !strings.Contains(err.Error(), "read voter registration") {
				t.Fatalf("attempt %d did not reach registration: %v", i, err)
			}
		}
		available.Store(true)
		c.PeerAddr = "127.0.0.1:0"
		for i := range c.Members {
			c.Members[i].PeerURL = "quic://127.0.0.1:0"
		}
		for range 2 {
			n := New(c)
			if err := n.Open(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := n.Shutdown(); err != nil {
				t.Fatal(err)
			}
		}
		leftover := filepath.Join(c.DataDir, "qlog", "seg_999.log")
		if err := os.WriteFile(leftover, []byte("retain"), 0600); err != nil {
			t.Fatal(err)
		}
		store.put(compressionRegistrationKey, []byte("{}"))
		if err := New(c).Open(t.Context()); !errors.Is(err, ErrVoterStateLost) {
			t.Fatalf("changed remote registration accepted: %v", err)
		}
		if data, err := os.ReadFile(leftover); err != nil || string(data) != "retain" {
			t.Fatalf("remote mismatch changed WAL: %v", err)
		}
	})
}

func TestArchiveInlineRegistration(t *testing.T) {
	c := voterTestConfig(t)
	c.ObjStoreArchiveInline = true
	if err := New(c).Open(t.Context()); err == nil || !strings.Contains(err.Error(), "explicit archive compression") {
		t.Fatalf("implicit compression: %v", err)
	}
	for _, inline := range []bool{false, true} {
		c, b := voterTestConfig(t), objstore.NewInMemBucket()
		defer b.Close()
		c.ObjStoreArchiveCompression, c.ObjStoreArchiveInline = true, inline
		for range 2 {
			if err := registerTestVoter(t, c, b, false); err != nil {
				t.Fatal(err)
			}
		}
		want := "s2-v1"
		if inline {
			want = "inline-s2-v1"
		}
		local, err := loadVoterIdentity(c)
		if err != nil || local.identity == nil || local.identity.ArchiveCodec != want {
			t.Fatalf("local codec want %s: %v", want, err)
		}
		original, err := readVoterRegistration(t.Context(), b, compressionRegistrationKey)
		if err != nil || !bytes.Contains(original, []byte("\"archive_codec\":\""+want+"\"")) {
			t.Fatalf("remote codec want %s: %v", want, err)
		}
		manager, err := recovery.NewAppendOnlyManager(b, "cluster", 1)
		if err != nil {
			t.Fatal(err)
		}
		defer manager.Close()
		if err := manager.EnableArchiveInline(t.Context()); (err == nil) != inline {
			t.Fatalf("inline on %s: %v", want, err)
		}
		if err := manager.EnableArchiveCompression(t.Context()); (err == nil) == inline {
			t.Fatalf("S2 on %s: %v", want, err)
		}
		c.ObjStoreArchiveInline = !inline
		if err := registerTestVoter(t, c, b, false); !errors.Is(err, ErrVoterStateLost) {
			t.Fatalf("local codec changed: %v", err)
		}
		c.NodeID, c.DataDir = "b", t.TempDir()
		if err := registerTestVoter(t, c, b, false); !errors.Is(err, ErrVoterStateLost) {
			t.Fatalf("mismatched new voter: %v", err)
		}
		if got, err := readVoterRegistration(t.Context(), b, compressionRegistrationKey); err != nil || !bytes.Equal(original, got) {
			t.Fatalf("registration changed: %v", err)
		}
	}
}

func TestArchiveCompressionRegistration(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		c, b := voterTestConfig(t), objstore.NewInMemBucket()
		c.ObjStoreArchiveCompression = enabled
		for range 2 {
			if err := registerTestVoter(t, c, b, false); err != nil {
				t.Fatal(err)
			}
		}
		original, err := readVoterRegistration(t.Context(), b, compressionRegistrationKey)
		manager, openErr := recovery.NewAppendOnlyManager(b, "cluster", 1)
		if openErr != nil {
			t.Fatal(openErr)
		}
		enableErr := manager.EnableArchiveCompression(t.Context())
		manager.Close()
		if (enableErr == nil) != enabled {
			t.Fatalf("enabled=%v: archive manager returned %v", enabled, enableErr)
		}
		if err != nil || bytes.Contains(original, []byte("\"archive_codec\":\"s2-v1\"")) != enabled {
			t.Fatalf("unexpected registration: %s, %v", original, err)
		}
		c.ObjStoreArchiveCompression = !enabled
		if err := registerTestVoter(t, c, b, false); !errors.Is(err, ErrVoterStateLost) {
			t.Fatalf("local setting changed: %v", err)
		}
		c.NodeID, c.DataDir = "b", t.TempDir()
		if err := registerTestVoter(t, c, b, false); !errors.Is(err, ErrVoterStateLost) {
			t.Fatalf("mismatched voter joined: %v", err)
		}
		current, err := readVoterRegistration(t.Context(), b, compressionRegistrationKey)
		if err != nil || !bytes.Equal(original, current) {
			t.Fatalf("registration changed: %v", err)
		}
	}
}

func TestArchiveCompressionLearnerRegistration(t *testing.T) {
	for _, inline := range []bool{false, true} {
		name := "s2"
		if inline {
			name = "inline"
		}
		t.Run(name, func(t *testing.T) {
			bucket := objstore.NewInMemBucket()
			defer bucket.Close()
			voter := voterTestConfig(t)
			voter.EnableReconfiguration = true
			voter.ObjStoreArchiveCompression, voter.ObjStoreArchiveInline = true, inline
			if err := registerTestVoter(t, voter, bucket, false); err != nil {
				t.Fatalf("register reconfigurable voter: %v", err)
			}
			learner := voterTestConfig(t)
			learner.NodeID = "learner"
			learner.EnableReconfiguration = true
			learner.Learner = &quepaxa.Member{ID: "learner", PublicKey: peerMember("cluster", "learner", "learner-token").PublicKey}
			learner.ObjStoreArchiveCompression, learner.ObjStoreArchiveInline = true, inline
			if err := registerTestVoter(t, learner, bucket, false); err != nil {
				t.Fatalf("register learner: %v", err)
			}
			mismatch := *learner
			mismatch.DataDir, mismatch.ObjStoreArchiveInline = t.TempDir(), !inline
			if err := registerTestVoter(t, &mismatch, bucket, false); !errors.Is(err, ErrVoterStateLost) {
				t.Fatalf("mismatched learner codec accepted: %v", err)
			}
		})
	}
}

type compressionBootstrapBucket struct {
	objstore.Bucket
	register func()
}

func (b *compressionBootstrapBucket) Iter(ctx context.Context, dir string, f func(string) error, opts ...objstore.IterOption) error {
	b.register()
	return b.Bucket.Iter(ctx, dir, f, opts...)
}

func TestArchiveCompressionConcurrentBootstrap(t *testing.T) {
	for _, match := range []bool{true, false} {
		c, peer := voterTestConfig(t), voterTestConfig(t)
		c.ObjStoreArchiveCompression = true
		peer.NodeID, peer.ObjStoreArchiveCompression = "b", match
		base := objstore.NewInMemBucket()
		b := &compressionBootstrapBucket{Bucket: base, register: func() {
			if err := registerTestVoter(t, peer, base, false); err != nil {
				t.Fatal(err)
			}
		}}
		err := registerTestVoter(t, c, b, false)
		if match && err != nil || !match && !errors.Is(err, ErrVoterStateLost) {
			t.Fatalf("matching codec=%v: %v", match, err)
		}
	}
}

func TestArchiveCompressionRejectsExistingNamespace(t *testing.T) {
	for _, key := range []string{"cluster/archive/head.bin", "cluster/voters/orphan.json"} {
		c, b := voterTestConfig(t), objstore.NewInMemBucket()
		c.ObjStoreArchiveCompression = true
		if err := b.Upload(t.Context(), key, strings.NewReader("existing")); err != nil {
			t.Fatal(err)
		}
		if err := registerTestVoter(t, c, b, false); !errors.Is(err, ErrVoterEnrollmentRequired) {
			t.Fatalf("adopted %s: %v", key, err)
		}
	}
}

func TestArchiveCompressionPendingRegistration(t *testing.T) {
	c, b := voterTestConfig(t), objstore.NewInMemBucket()
	c.ObjStoreArchiveCompression = true
	if err := registerTestVoter(t, c, b, false); err != nil {
		t.Fatal(err)
	}
	state, err := loadVoterIdentity(c)
	if err != nil || state.identity == nil || state.identity.ArchiveCodec != "s2-v1" {
		t.Fatalf("missing local binding: %v", err)
	}
	state.identity.Registered = false
	if err := writeVoterIdentity(c.DataDir, *state.identity); err != nil {
		t.Fatal(err)
	}
	c.ObjStoreArchiveCompression = false
	if err := registerTestVoter(t, c, b, false); !errors.Is(err, ErrVoterStateLost) {
		t.Fatalf("pending codec changed: %v", err)
	}
	c.ObjStoreArchiveCompression = true
	if err := registerTestVoter(t, c, b, false); err != nil {
		t.Fatal(err)
	}
	if err := b.Delete(t.Context(), compressionRegistrationKey); err != nil {
		t.Fatal(err)
	}
	if err := registerTestVoter(t, c, b, false); !errors.Is(err, ErrVoterStateLost) {
		t.Fatalf("missing membership recreated: %v", err)
	}
}

func TestArchiveCompressionPreservesPreparedVoter(t *testing.T) {
	configs := persistentVoterConfigs(t)
	b := objstore.NewInMemBucket()
	if err := registerTestVoter(t, &configs[0], b, false); err != nil {
		t.Fatal(err)
	}
	c := &configs[1]
	marker := filepath.Join(c.DataDir, "qlog", "voter-identity.json")
	before, err := os.ReadFile(marker)
	if err != nil {
		t.Fatal(err)
	}
	c.ObjStoreArchiveCompression = true
	if err := registerTestVoter(t, c, b, false); !errors.Is(err, ErrVoterStateLost) {
		t.Fatalf("prepared voter accepted: %v", err)
	}
	if after, err := os.ReadFile(marker); err != nil || !bytes.Equal(before, after) {
		t.Fatalf("prepared marker changed: %v", err)
	}
	c.ObjStoreArchiveCompression = false
	if err := registerTestVoter(t, c, b, false); err != nil {
		t.Fatalf("raw retry: %v", err)
	}
}

func TestArchiveCompressionRejectsClusterPathBeforeRegistration(t *testing.T) {
	for _, id := range []string{"", ".", "..", "/", "a/b", "../cluster", "cluster/"} {
		c, b := voterTestConfig(t), objstore.NewInMemBucket()
		c.ClusterID, c.ObjStorePrefix = types.ClusterID(id), "test"
		c.ObjStoreArchiveCompression = true
		if err := registerTestVoter(t, c, b, false); err == nil || !strings.Contains(err.Error(), "cluster path") {
			t.Fatalf("cluster %q: %v", id, err)
		}
		if _, err := os.Stat(filepath.Join(c.DataDir, "qlog", "voter-identity.json")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected marker for %q: %v", id, err)
		}
		if err := b.Iter(t.Context(), "", func(key string) error {
			t.Fatalf("unexpected registration %q for %q", key, id)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestArchiveCompressionUnsupportedStartup(t *testing.T) {
	c := voterTestConfig(t)
	c.ObjStoreArchiveCompression = true
	n := New(c)
	for _, err := range []error{
		n.OpenManaged(t.Context(), ManagedStartupConfig{}),
		n.OpenPrepared(t.Context(), PreparedStartupConfig{}),
		n.EnrollExistingVoter(t.Context()),
	} {
		if err == nil || !strings.Contains(err.Error(), "archive compression") {
			t.Fatalf("unexpected startup result: %v", err)
		}
	}
	c.Members = nil
	for _, local := range []bool{true, false} {
		c.Local = local
		if err := New(c).Open(t.Context()); err == nil || !strings.Contains(err.Error(), "archive compression") {
			t.Fatalf("local=%v: %v", local, err)
		}
	}
}
