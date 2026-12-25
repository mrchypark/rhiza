package rhiza

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestArchiveCompressionConfigJSON(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		data, err := json.Marshal(Config{ObjStoreArchiveCompression: enabled})
		if err != nil || strings.Contains(string(data), "ObjStoreArchiveCompression") != enabled {
			t.Fatalf("compression=%v: unexpected JSON field presence: %v", enabled, err)
		}
	}
}

func TestConfigFromEnvArchiveInline(t *testing.T) {
	const key = "RHIZA_OBJSTORE_ARCHIVE_INLINE"
	t.Setenv("RHIZA_OBJSTORE_ARCHIVE_COMPRESSION", "false")
	t.Setenv(key, "true")
	if _, err := ConfigFromEnv(); err == nil || !strings.Contains(err.Error(), key) {
		t.Fatalf("implicit compression: %v", err)
	}
	if _, err := executionConfig(Config{DataDir: t.TempDir(), ObjStoreArchiveInline: true}); err == nil {
		t.Fatal("Go config allowed implicit compression")
	}
	t.Setenv("RHIZA_OBJSTORE_ARCHIVE_COMPRESSION", "true")
	for _, value := range []string{"", "false", "true"} {
		t.Setenv(key, value)
		cfg, err := ConfigFromEnv()
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(cfg)
		if err != nil || strings.Contains(string(data), "ObjStoreArchiveInline") != (value == "true") {
			t.Fatalf("inline=%q: unexpected JSON field presence: %v", value, err)
		}
		cfg.DataDir = t.TempDir()
		c, err := executionConfig(cfg)
		if err != nil || c.ObjStoreArchiveInline != (value == "true") || !c.ObjStoreArchiveCompression {
			t.Fatalf("inline=%q: %v", value, err)
		}
	}
	t.Setenv(key, "invalid")
	if _, err := ConfigFromEnv(); err == nil || !strings.Contains(err.Error(), key) {
		t.Fatalf("invalid inline accepted: %v", err)
	}
}

func TestConfigFromEnvArchiveCompression(t *testing.T) {
	const key = "RHIZA_OBJSTORE_ARCHIVE_COMPRESSION"
	for _, value := range []string{"", "false", "true"} {
		t.Setenv(key, value)
		cfg, err := ConfigFromEnv()
		if err != nil {
			t.Fatal(err)
		}
		cfg.DataDir = t.TempDir()
		execution, err := executionConfig(cfg)
		if err != nil || execution.ObjStoreArchiveCompression != (value == "true") {
			t.Fatalf("compression=%q: %v", value, err)
		}
	}
	t.Setenv(key, "maybe")
	if _, err := ConfigFromEnv(); err == nil || !strings.Contains(err.Error(), key) {
		t.Fatalf("invalid compression accepted: %v", err)
	}
}

func TestConfigFromEnvBatchDelay(t *testing.T) {
	for _, tc := range []struct {
		local, delay string
		want         time.Duration
	}{
		{"false", "", 0},
		{"true", "", 2 * time.Millisecond},
		{"false", "2ms", 2 * time.Millisecond},
		{"true", "10ms", 10 * time.Millisecond},
	} {
		t.Setenv("RHIZA_LOCAL", tc.local)
		t.Setenv("RHIZA_OBJSTORE_BATCH_DELAY", tc.delay)
		cfg, err := ConfigFromEnv()
		if err != nil || cfg.ObjStoreBatchDelay != tc.want {
			t.Fatalf("local=%s delay=%q: got %v, %v; want %v", tc.local, tc.delay, cfg.ObjStoreBatchDelay, err, tc.want)
		}
	}
}

func TestConfigFromEnvLocal(t *testing.T) {
	for _, key := range []string{"RHIZA_OBJSTORE_PROVIDER", "RHIZA_OBJSTORE_BUCKET", "RHIZA_OBJSTORE_ENDPOINT", "RHIZA_OBJSTORE_DIR", "RHIZA_FILESYSTEM_DIR", "RHIZA_OBJSTORE_DURABILITY", "RHIZA_BIND_ADDR", "RHIZA_PEER_ADDR"} {
		t.Setenv(key, "")
	}
	for _, mode := range []string{"", "false"} {
		t.Setenv("RHIZA_LOCAL", mode)
		cfg, err := ConfigFromEnv()
		if err != nil || cfg.Local || cfg.BindAddr != "127.0.0.1:8080" || cfg.PeerAddr != "127.0.0.1:9090" || cfg.ObjStoreDurability != ObjectStoreDurabilityAsync {
			t.Fatalf("non-local defaults for %q: %v", mode, err)
		}
	}
	t.Setenv("RHIZA_LOCAL", "true")
	cfg, err := ConfigFromEnv()
	if err != nil || !cfg.Local || cfg.BindAddr != "" || cfg.PeerAddr != "" || cfg.ObjStoreDurability != ObjectStoreDurabilityAsync {
		t.Fatalf("local defaults: %v", err)
	}
	t.Setenv("RHIZA_OBJSTORE_DIR", "/archive")
	cfg, err = ConfigFromEnv()
	if err != nil || cfg.ObjStoreDurability != ObjectStoreDurabilityBeforeAck {
		t.Fatalf("local backup defaults: %v", err)
	}
	t.Setenv("RHIZA_OBJSTORE_DURABILITY", "async")
	t.Setenv("RHIZA_PEER_ADDR", ":9090")
	cfg, err = ConfigFromEnv()
	if err != nil || cfg.ObjStoreDurability != ObjectStoreDurabilityAsync || cfg.PeerAddr != ":9090" {
		t.Fatalf("explicit settings not retained: %v", err)
	}
}

func TestConfigFromEnvParsesOperatorEnvironment(t *testing.T) {
	for key, value := range map[string]string{
		"RHIZA_CLUSTER_ID": "recovered", "RHIZA_NODE_ID": "rhiza-r-1", "RHIZA_DATA_DIR": "/data/rhiza",
		"RHIZA_BIND_ADDR": ":8080", "RHIZA_PEER_ADDR": ":9090", "RHIZA_ADMIN_TOKEN": "admin",
		"RHIZA_CLUSTER_MEMBERS":   `[{"node_id":"rhiza-r-1","peer_url":"quic://rhiza-r-1:9090","public_key":"AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="}]`,
		"RHIZA_PEER_TOKEN":        "peer-secret",
		"RHIZA_OBJSTORE_PROVIDER": "s3", "RHIZA_OBJSTORE_DIR": "/archive", "RHIZA_OBJSTORE_PREFIX": "recovered/",
		"RHIZA_OBJSTORE_ENDPOINT": "http://minio:9000", "RHIZA_OBJSTORE_BUCKET": "rhiza", "RHIZA_OBJSTORE_REGION": "us-east-1",
		"RHIZA_OBJSTORE_INSECURE": "true", "RHIZA_OBJSTORE_MAX_RETRIES": "4", "RHIZA_OBJSTORE_ACCESS_KEY": "access",
		"RHIZA_OBJSTORE_SECRET_KEY": "secret", "RHIZA_OBJSTORE_SESSION_TOKEN": "session", "RHIZA_OBJSTORE_SERVICE_ACCOUNT": "service",
		"RHIZA_OBJSTORE_AZURE_TENANT_ID": "tenant", "RHIZA_OBJSTORE_AZURE_CLIENT_ID": "client", "RHIZA_OBJSTORE_AZURE_CLIENT_SECRET": "client-secret",
		"RHIZA_OBJSTORE_AZURE_STORAGE_ACCOUNT": "account", "RHIZA_OBJSTORE_AZURE_STORAGE_ACCOUNT_KEY": "account-key",
		"RHIZA_OBJSTORE_AZURE_CONNECTION_STRING": "connection", "RHIZA_OBJSTORE_AZURE_USER_ASSIGNED_ID": "identity",
		"RHIZA_OBJSTORE_DURABILITY": "before-ack", "RHIZA_OBJSTORE_SYNC_INTERVAL": "2m", "RHIZA_OBJSTORE_BATCH_DELAY": "3ms",
		"RHIZA_OBJSTORE_GC_INTERVAL": "3h", "RHIZA_OBJSTORE_GC_GRACE_PERIOD": "48h", "RHIZA_CHECKPOINT_INTERVAL": "20m",
		"RHIZA_CHECKPOINT_TAIL_BYTES": "1024", "RHIZA_MAX_WAL_BYTES": "2048", "RHIZA_MAX_CONCURRENT_READS": "8", "RHIZA_MAX_LONG_POLL_READS": "2",
	} {
		t.Setenv(key, value)
	}

	config, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if config.ClusterID != "recovered" || config.NodeID != "rhiza-r-1" || config.DataDir != "/data/rhiza" || config.BindAddr != ":8080" || config.PeerAddr != ":9090" || config.AdminToken != "admin" {
		t.Fatalf("identity config=%+v", config)
	}
	if config.PeerToken != "peer-secret" || len(config.Members) != 1 || config.Members[0].ID != "rhiza-r-1" || config.Members[0].PublicKey == (PublicKey{}) {
		t.Fatalf("peer token=%q members=%+v", config.PeerToken, config.Members)
	}
	if config.ObjStoreProvider != "s3" || config.ObjStoreDir != "/archive" || config.ObjStoreDurability != ObjectStoreDurabilityBeforeAck || !config.ObjStoreInsecure || config.ObjStoreRetries != 4 {
		t.Fatalf("object store config=%+v", config)
	}
	if config.ObjStoreSyncInterval != 2*time.Minute || config.ObjStoreBatchDelay != 3*time.Millisecond || config.ObjStoreGCInterval != 3*time.Hour || config.ObjStoreGCGracePeriod != 48*time.Hour || config.CheckpointInterval != 20*time.Minute || config.CheckpointTailBytes != 1024 || config.MaxWALBytes != 2048 || config.MaxConcurrentReads != 8 || config.MaxLongPollReads != 2 {
		t.Fatalf("timing config=%+v", config)
	}
}

func TestConfigFromEnvAsyncTuning(t *testing.T) {
	cfg, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WALSyncInterval != time.Second ||
		cfg.WALGroupCommitDelay != 0 ||
		cfg.WALAsyncPeriodicSync ||
		cfg.GenerationGuardLeaseTTL != 250*time.Millisecond ||
		cfg.AdmissionLeaseTTL != 250*time.Millisecond ||
		cfg.ObjStoreFlushMaxSlots != 512 ||
		cfg.ObjStoreFlushMaxBytes != 4<<20 ||
		cfg.MaxUnflushedWALBytes != 0 {
		t.Fatalf("unexpected async tuning defaults: %+v", cfg)
	}

	for key, value := range map[string]string{
		"RHIZA_WAL_SYNC_INTERVAL":          "250ms",
		"RHIZA_WAL_GROUP_COMMIT_DELAY":     "2ms",
		"RHIZA_WAL_ASYNC_PERIODIC_SYNC":    "true",
		"RHIZA_GENERATION_GUARD_LEASE_TTL": "500ms",
		"RHIZA_ADMISSION_LEASE_TTL":        "400ms",
		"RHIZA_OBJSTORE_FLUSH_MAX_SLOTS":   "1024",
		"RHIZA_OBJSTORE_FLUSH_MAX_BYTES":   "8388608",
		"RHIZA_MAX_UNFLUSHED_WAL_BYTES":    "16777216",
	} {
		t.Setenv(key, value)
	}
	cfg, err = ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	cfg.DataDir = t.TempDir()
	execCfg, err := executionConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if execCfg.WALSyncInterval != 250*time.Millisecond ||
		execCfg.WALGroupCommitDelay != 2*time.Millisecond ||
		!execCfg.WALAsyncPeriodicSync ||
		execCfg.GenerationGuardLeaseTTL != 500*time.Millisecond ||
		execCfg.AdmissionLeaseTTL != 400*time.Millisecond ||
		execCfg.ObjStoreFlushMaxSlots != 1024 ||
		execCfg.ObjStoreFlushMaxBytes != 8<<20 ||
		execCfg.MaxUnflushedWALBytes != 16<<20 {
		t.Fatalf("unexpected parsed execution config: %+v", execCfg)
	}
	if err := execCfg.ValidateTuning(); err != nil {
		t.Fatalf("parsed execution config failed ValidateTuning: %v", err)
	}

	// Negative values disable leases and flush triggers.
	for key, value := range map[string]string{
		"RHIZA_GENERATION_GUARD_LEASE_TTL": "-1ms",
		"RHIZA_ADMISSION_LEASE_TTL":        "-1ms",
		"RHIZA_OBJSTORE_FLUSH_MAX_SLOTS":   "-1",
		"RHIZA_OBJSTORE_FLUSH_MAX_BYTES":   "-1",
	} {
		t.Setenv(key, value)
	}
	cfg, err = ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	cfg.DataDir = t.TempDir()
	execCfg, err = executionConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := execCfg.ValidateTuning(); err != nil {
		t.Fatalf("negative disable values failed ValidateTuning: %v", err)
	}
}

func TestConfigFromEnvRejectsInvalidInput(t *testing.T) {
	for _, test := range []struct{ key, value string }{
		{"RHIZA_LOCAL", "invalid"},
		{"RHIZA_CLUSTER_MEMBERS", `[{"node_id":"n1","unknown":true}]`},
		{"RHIZA_CHECKPOINT_INTERVAL", "-1s"},
		{"RHIZA_CHECKPOINT_RETAIN_COUNT", "-1"},
		{"RHIZA_CHECKPOINT_RETAIN_COUNT", "invalid"},
		{"RHIZA_MAX_LONG_POLL_READS", "1"},
		{"RHIZA_OBJSTORE_INSECURE", "treu"},
		{"RHIZA_OBJSTORE_BATCH_DELAY", "0s"},
		{"RHIZA_WAL_SYNC_INTERVAL", "5ms"},
		{"RHIZA_WAL_SYNC_INTERVAL", "2m"},
		{"RHIZA_WAL_GROUP_COMMIT_DELAY", "-1ms"},
		{"RHIZA_WAL_GROUP_COMMIT_DELAY", "20ms"},
		{"RHIZA_WAL_ASYNC_PERIODIC_SYNC", "maybe"},
		{"RHIZA_GENERATION_GUARD_LEASE_TTL", "5ms"},
		{"RHIZA_GENERATION_GUARD_LEASE_TTL", "31s"},
		{"RHIZA_ADMISSION_LEASE_TTL", "5ms"},
		{"RHIZA_ADMISSION_LEASE_TTL", "31s"},
		{"RHIZA_OBJSTORE_FLUSH_MAX_SLOTS", "65537"},
		{"RHIZA_OBJSTORE_FLUSH_MAX_BYTES", "1024"},
		{"RHIZA_MAX_UNFLUSHED_WAL_BYTES", "-1"},
		{"RHIZA_MAX_UNFLUSHED_WAL_BYTES", "1024"},
	} {
		t.Run(test.key, func(t *testing.T) {
			t.Setenv(test.key, test.value)
			if test.key == "RHIZA_MAX_LONG_POLL_READS" {
				t.Setenv("RHIZA_MAX_CONCURRENT_READS", "0")
			}
			if _, err := ConfigFromEnv(); err == nil || !strings.Contains(err.Error(), test.key) {
				t.Fatalf("error=%v", err)
			}
		})
	}
}

func TestConfigFromEnvCheckpointRetainCount(t *testing.T) {
	for _, test := range []struct {
		value string
		want  int
	}{{"", 3}, {"0", 3}, {"1", 1}, {"7", 7}} {
		t.Run("count="+test.value, func(t *testing.T) {
			t.Setenv("RHIZA_CHECKPOINT_RETAIN_COUNT", test.value)
			config, err := ConfigFromEnv()
			if err != nil {
				t.Fatal(err)
			}
			if config.CheckpointRetainCount != test.want {
				t.Fatalf("retain count=%d, want %d", config.CheckpointRetainCount, test.want)
			}
		})
	}
}

func TestConfigFromEnvRejectsConflictingObjectStoreDirectories(t *testing.T) {
	t.Setenv("RHIZA_OBJSTORE_DIR", "/new")
	t.Setenv("RHIZA_FILESYSTEM_DIR", "/old")
	if _, err := ConfigFromEnv(); err == nil || !strings.Contains(err.Error(), "RHIZA_OBJSTORE_DIR") {
		t.Fatalf("error=%v", err)
	}
}
