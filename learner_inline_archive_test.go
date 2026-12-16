package rhiza_test

import (
	"context"
	"os"
	"path"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

func TestEmbeddedObjectStorageInlineArchiveLearner(t *testing.T) {
	switch os.Getenv("RHIZA_EMBEDDED_PROVIDER") {
	case "s3", "gcs", "azure":
	default:
		t.Skip("requires an isolated Floci provider")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	const cluster = "inline-learner"
	base := embeddedStoreConfig(t)
	base.Local, base.ClusterID, base.AdminToken = false, cluster, "admin-token"
	base.ObjStoreDurability, base.ObjStoreSyncInterval = rhiza.ObjectStoreDurabilityBeforeAck, 10*time.Millisecond
	base.ObjStoreArchiveCompression, base.ObjStoreArchiveInline = true, true
	members, tokens := recoveryTestMembers(t, cluster, "inline")
	voters, _ := openRecoveryTestVoters(t, ctx, base, cluster, members, tokens)
	closeVoters := func() {
		if voters != nil {
			closeRecoveryTestVoters(t, voters)
			voters = nil
		}
	}
	defer closeVoters()
	for _, voter := range voters {
		membershipWaitReady(t, ctx, voter)
	}
	if _, _, err := executeRecoveryTest(ctx, voters, rhiza.ExecuteRequest{
		RequestID: "inline-schema", SQL: "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)",
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := executeRecoveryTest(ctx, voters, rhiza.ExecuteRequest{
		RequestID: "inline-insert-1", SQL: "INSERT INTO items VALUES (1, 'first')",
	}); err != nil {
		t.Fatal(err)
	}
	bucket := embeddedBucket(t, base)
	defer bucket.Close()
	prefix := path.Join(base.ObjStorePrefix, cluster)
	if len(readInlineTail(t, ctx, bucket, prefix)) == 0 {
		t.Fatal("expected a non-empty inline archive tail after the first write")
	}
	config := rhiza.ReplicaConfig{
		ClusterID: cluster, ReplicaID: "learner", DataDir: t.TempDir(), AdminToken: "admin-token",
		Members: replicaMembers(t, cluster, members), SyncInterval: time.Hour,
		ObjStoreProvider: base.ObjStoreProvider, ObjStoreBucket: base.ObjStoreBucket,
		ObjStoreEndpoint: base.ObjStoreEndpoint, ObjStoreRegion: base.ObjStoreRegion,
		ObjStoreAccessKey: base.ObjStoreAccessKey, ObjStoreSecretKey: base.ObjStoreSecretKey,
		ObjStoreInsecure: base.ObjStoreInsecure, ObjStoreServiceAccount: base.ObjStoreServiceAccount,
		ObjStoreAzureConnectionString: base.ObjStoreAzureConnectionString,
		ObjStoreAzureStorageAccount:   base.ObjStoreAzureStorageAccount,
	}
	learner, err := rhiza.OpenLearner(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if learner != nil {
			_ = learner.Close()
		}
	}()
	if err := learner.Sync(ctx); err != nil {
		t.Fatalf("learner initial sync: %v", err)
	}
	if _, _, err := executeRecoveryTest(ctx, voters, rhiza.ExecuteRequest{
		RequestID: "inline-insert-2", SQL: "INSERT INTO items VALUES (2, 'second')",
	}); err != nil {
		t.Fatal(err)
	}
	if len(readInlineTail(t, ctx, bucket, prefix)) == 0 {
		t.Fatal("expected an inline archive tail after the second write")
	}
	closeVoters()
	if err := learner.Sync(ctx); err != nil {
		t.Fatalf("learner archive fallback after voters closed: %v", err)
	}
	assertLearnerRows(t, learner)
	if err := learner.Close(); err != nil {
		t.Fatal(err)
	}
	learner = nil
	reopened, err := rhiza.OpenLearner(ctx, config)
	if err != nil {
		t.Fatalf("reopen learner: %v", err)
	}
	defer reopened.Close()
	if err := reopened.Sync(ctx); err != nil {
		t.Fatalf("reopened learner sync: %v", err)
	}
	assertLearnerRows(t, reopened)
	archiveConfig := config
	archiveConfig.ReplicaID, archiveConfig.DataDir, archiveConfig.AdminToken = "archive", t.TempDir(), ""
	archive, err := rhiza.OpenReadReplica(ctx, archiveConfig)
	if err != nil {
		t.Fatalf("open read replica from inline archive: %v", err)
	}
	defer archive.Close()
	if err := archive.Sync(ctx); err != nil {
		t.Fatalf("read replica sync: %v", err)
	}
	assertLearnerRows(t, archive)
}

func assertLearnerRows(t *testing.T, replica *rhiza.ReadReplica) {
	t.Helper()
	rows, err := replica.Query(t.Context(), rhiza.QueryRequest{SQL: "SELECT name FROM items ORDER BY id"})
	if err != nil || len(rows.Rows) != 2 || rows.Rows[0][0] != "first" || rows.Rows[1][0] != "second" {
		t.Fatalf("rows=%#v err=%v", rows.Rows, err)
	}
}
