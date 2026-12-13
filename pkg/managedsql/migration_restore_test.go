package managedsql

import (
	"context"
	"database/sql"
	"encoding/hex"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/checkpoint"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

// Restore only from the real published checkpoint and certified archive into
// a previously absent DataDir. No local SQLite/WAL file is copied or reopened.
func TestManagedMigrationCheckpointRestoreIntoEmptyDataDir(t *testing.T) {
	configs, fixture := sqlCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	hosts := make([]*Host, len(configs))
	for i := range configs {
		configs[i].Runtime.CheckpointInterval = 200 * time.Millisecond
		h, err := fixture.open(ctx, configs[i])
		if h != nil {
			t.Cleanup(func() { _ = fixture.closeHost(h) })
		}
		if err != nil {
			t.Fatal(err)
		}
		hosts[i] = h
	}
	plan := []Migration{
		{Version: 1, Name: "base", Statements: []types.SQLStatement{{SQL: "CREATE TABLE restored_migration(id INTEGER PRIMARY KEY)"}}},
		{Version: 2, Name: "column", Statements: []types.SQLStatement{{SQL: "ALTER TABLE restored_migration ADD COLUMN value TEXT NOT NULL DEFAULT ''"}}},
	}
	if err := hosts[0].Migrate(ctx, plan); err != nil {
		t.Fatal(err)
	}
	ack, err := hosts[0].Execute(ctx, ExecuteRequest{RequestID: "restored-migration-ack", SQL: "INSERT INTO restored_migration(id,value) VALUES(1,'preserved')"})
	if err != nil || ack.Status != types.MutationCommitted {
		t.Fatalf("seed ACK: %+v %v", ack, err)
	}
	cfg := configs[0].Runtime
	bucket, err := objectstore.NewBucketForNamespace(ctx, objectstore.Config{Provider: objectstore.ProviderS3, Endpoint: cfg.ObjStoreEndpoint, Bucket: cfg.ObjStoreBucket, Region: cfg.ObjStoreRegion, Insecure: cfg.ObjStoreInsecure, AccessKey: cfg.ObjStoreAccessKey, SecretKey: cfg.ObjStoreSecretKey}, fixture.source.finalPrefix)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bucket.Close() })
	cp, err := checkpoint.NewAppendOnlyManagerForPolicy(bucket, fixture.source.finalPrefix, t.TempDir(), sqlpolicy.ManagedRequestMaterializationPolicy, 1)
	if err != nil {
		t.Fatal(err)
	}
	bootstrap := quepaxa.Cluster{ConfigID: 1, Members: cfg.Members}
	var view *recovery.ReadOnlyView
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		locator, found, err := cp.LoadManagedAppendOnlyLocator(ctx, sqlpolicy.ManagedRequestMaterializationPolicy)
		if err != nil {
			t.Fatal(err)
		}
		if found && locator.Index >= ack.Slot {
			view, err = recovery.OpenReadOnlyViewForApplicationProtocol(ctx, bucket, fixture.source.finalPrefix, 1, bootstrap, sqlpolicy.ManagedRequestMaterializationPolicy, types.DefaultIdempotencyWindowSlots, configs[0].Plan.ApplicationProtocol, cfg.EnableReconfiguration)
			if err != nil {
				t.Fatal(err)
			}
			if uint64(view.Base()) >= ack.Slot {
				break
			}
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("published checkpoint covering schema/ACK absent", ctx.Err())
		}
	}
	target := filepath.Join(t.TempDir(), "empty-datadir")
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatal("restore target was not absent", err)
	}
	restored, err := recovery.PrepareReadOnlyRestoreForPolicy(ctx, view, target, sqlpolicy.ManagedRequestMaterializationPolicy, types.DefaultIdempotencyWindowSlots)
	if err != nil {
		t.Fatal(err)
	}
	if uint64(restored.Base) < ack.Slot {
		t.Fatal("restore replayed from archive without requested checkpoint base")
	}
	dsn := (&url.URL{Scheme: "file", Path: restored.SQLitePath, RawQuery: "mode=ro"}).String()
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var value string
	if err := db.QueryRowContext(ctx, "SELECT value FROM restored_migration WHERE id=1").Scan(&value); err != nil || value != "preserved" {
		t.Fatalf("restored schema/ACK mismatch: %q %v", value, err)
	}
	for _, migration := range plan {
		var name, checksum string
		err := db.QueryRowContext(ctx, "SELECT name,checksum FROM _rhiza_migrations WHERE version=?", migration.Version).Scan(&name, &checksum)
		digest := types.MigrationChecksum(migration)
		if err != nil || name != migration.Name || checksum != hex.EncodeToString(digest[:]) {
			t.Fatalf("restored ledger mismatch version=%d err=%v", migration.Version, err)
		}
	}
	t.Logf("verified object-store checkpoint base=%d tip=%d ACK=%d and both migration ledger rows in new DataDir", restored.Base, restored.Tip, ack.Slot)
}
