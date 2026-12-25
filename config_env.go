package rhiza

import (
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mrchypark/rhiza/pkg/materializer"
)

// ConfigFromEnv returns a Config from the RHIZA_* environment used by the
// rhiza server binary. It is suitable for embedded hosts managed by the
// recovery operator, which updates those variables between generations.
func ConfigFromEnv() (Config, error) {
	local, err := parseConfigEnvBool("RHIZA_LOCAL")
	if err != nil {
		return Config{}, err
	}
	var indexes []GraphNodePropertyIndex
	const indexKey = "RHIZA_LOCAL_GRAPH_NODE_PROPERTY_INDEXES"
	if raw, ok := os.LookupEnv(indexKey); ok {
		if err := jsonv2.Unmarshal([]byte(raw), &indexes, jsonv2.RejectUnknownMembers(true)); err != nil {
			return Config{}, fmt.Errorf("invalid %s: %w", indexKey, err)
		}
		if indexes == nil {
			return Config{}, fmt.Errorf("invalid %s: expected a JSON array", indexKey)
		}
		indexes, err = materializer.ValidateLocalGraphNodePropertyIndexes(indexes)
		if err != nil {
			return Config{}, fmt.Errorf("invalid %s: %w", indexKey, err)
		}
		// Local store identity hashes the slice as JSON. An empty declaration
		// must match the nil slice used when the variable is unset.
		if len(indexes) == 0 {
			indexes = nil
		}
	}
	var members []Member
	if raw := os.Getenv("RHIZA_CLUSTER_MEMBERS"); raw != "" {
		if err := decodeConfigEnvJSON(raw, &members); err != nil {
			return Config{}, fmt.Errorf("invalid RHIZA_CLUSTER_MEMBERS: %w", err)
		}
	}
	enableReconfiguration, err := parseConfigEnvBool("RHIZA_ENABLE_RECONFIGURATION")
	if err != nil {
		return Config{}, err
	}
	var learner *Member
	if raw := os.Getenv("RHIZA_LEARNER"); raw != "" {
		if err := decodeConfigEnvJSON(raw, &learner); err != nil {
			return Config{}, fmt.Errorf("invalid RHIZA_LEARNER: %w", err)
		}
	}
	checkpointInterval, err := parseConfigEnvDuration("RHIZA_CHECKPOINT_INTERVAL", "15m", func(v time.Duration) bool { return v >= 0 })
	if err != nil {
		return Config{}, err
	}
	checkpointTailBytes, err := parseConfigEnvInt64("RHIZA_CHECKPOINT_TAIL_BYTES", "536870912", func(v int64) bool { return v > 0 && v <= 2<<30 })
	if err != nil {
		return Config{}, err
	}
	checkpointRetainCount, err := parseConfigEnvInt("RHIZA_CHECKPOINT_RETAIN_COUNT", "3", func(v int) bool { return v >= 0 })
	if err != nil {
		return Config{}, err
	}
	if checkpointRetainCount == 0 {
		checkpointRetainCount = 3
	}
	maxWALBytes, err := parseConfigEnvInt64("RHIZA_MAX_WAL_BYTES", "0", func(v int64) bool { return v >= 0 })
	if err != nil {
		return Config{}, err
	}
	maxConcurrentReads, err := parseConfigEnvInt("RHIZA_MAX_CONCURRENT_READS", "0", func(v int) bool { return v >= 0 })
	if err != nil {
		return Config{}, err
	}
	maxLongPollReads, err := parseConfigEnvInt("RHIZA_MAX_LONG_POLL_READS", "0", func(v int) bool { return v >= 0 && (maxConcurrentReads != 0 || v == 0) && v <= maxConcurrentReads })
	if err != nil {
		return Config{}, err
	}
	walSyncInterval, err := parseConfigEnvDuration("RHIZA_WAL_SYNC_INTERVAL", "1s", func(v time.Duration) bool {
		return v == 0 || (v >= 10*time.Millisecond && v <= time.Minute)
	})
	if err != nil {
		return Config{}, err
	}
	walGroupCommitDelay, err := parseConfigEnvDuration("RHIZA_WAL_GROUP_COMMIT_DELAY", "0s", func(v time.Duration) bool {
		return v >= 0 && v <= 10*time.Millisecond
	})
	if err != nil {
		return Config{}, err
	}
	walAsyncPeriodicSync, err := parseConfigEnvBool("RHIZA_WAL_ASYNC_PERIODIC_SYNC")
	if err != nil {
		return Config{}, err
	}
	generationGuardLeaseTTL, err := parseConfigEnvDuration("RHIZA_GENERATION_GUARD_LEASE_TTL", "250ms", func(v time.Duration) bool {
		return v <= 0 || (v >= 10*time.Millisecond && v <= 30*time.Second)
	})
	if err != nil {
		return Config{}, err
	}
	admissionLeaseTTL, err := parseConfigEnvDuration("RHIZA_ADMISSION_LEASE_TTL", "250ms", func(v time.Duration) bool {
		return v <= 0 || (v >= 10*time.Millisecond && v <= 30*time.Second)
	})
	if err != nil {
		return Config{}, err
	}
	objStoreFlushMaxSlots, err := parseConfigEnvInt("RHIZA_OBJSTORE_FLUSH_MAX_SLOTS", "512", func(v int) bool {
		return v <= 65536
	})
	if err != nil {
		return Config{}, err
	}
	objStoreFlushMaxBytes, err := parseConfigEnvInt64("RHIZA_OBJSTORE_FLUSH_MAX_BYTES", "4194304", func(v int64) bool {
		return v <= 0 || (v >= 64<<10 && v <= 64<<20)
	})
	if err != nil {
		return Config{}, err
	}
	maxUnflushedWALBytes, err := parseConfigEnvInt64("RHIZA_MAX_UNFLUSHED_WAL_BYTES", "0", func(v int64) bool {
		return v == 0 || v >= 64<<10
	})
	if err != nil {
		return Config{}, err
	}
	objStoreSyncInterval, err := parseConfigEnvDuration("RHIZA_OBJSTORE_SYNC_INTERVAL", "1m", func(v time.Duration) bool { return v >= 0 })
	if err != nil {
		return Config{}, err
	}
	var objStoreBatchDelay time.Duration
	if local || os.Getenv("RHIZA_OBJSTORE_BATCH_DELAY") != "" {
		objStoreBatchDelay, err = parseConfigEnvDuration("RHIZA_OBJSTORE_BATCH_DELAY", "2ms", func(v time.Duration) bool { return v > 0 && v <= time.Second })
		if err != nil {
			return Config{}, err
		}
	}
	objStoreGCInterval, err := parseConfigEnvDuration("RHIZA_OBJSTORE_GC_INTERVAL", "1h", func(v time.Duration) bool { return v >= 0 })
	if err != nil {
		return Config{}, err
	}
	objStoreGCGracePeriod, err := parseConfigEnvDuration("RHIZA_OBJSTORE_GC_GRACE_PERIOD", "24h", func(v time.Duration) bool { return v >= 0 })
	if err != nil {
		return Config{}, err
	}
	objStoreRetries, err := parseConfigEnvInt("RHIZA_OBJSTORE_MAX_RETRIES", "3", func(v int) bool { return v >= 0 })
	if err != nil {
		return Config{}, err
	}
	archiveCompression, err := parseConfigEnvBool("RHIZA_OBJSTORE_ARCHIVE_COMPRESSION")
	if err != nil {
		return Config{}, err
	}
	archiveInline, err := parseConfigEnvBool("RHIZA_OBJSTORE_ARCHIVE_INLINE")
	if err != nil {
		return Config{}, err
	}
	if archiveInline && !archiveCompression {
		return Config{}, errors.New("RHIZA_OBJSTORE_ARCHIVE_INLINE requires RHIZA_OBJSTORE_ARCHIVE_COMPRESSION=true")
	}
	objStoreInsecure, err := parseConfigEnvBool("RHIZA_OBJSTORE_INSECURE")
	if err != nil {
		return Config{}, err
	}
	objStoreDir, err := configEnvObjectStoreDir()
	if err != nil {
		return Config{}, err
	}
	nodeID := configEnvOrDefault("RHIZA_NODE_ID", "node-1")
	peerToken, err := configEnvPeerToken(nodeID)
	if err != nil {
		return Config{}, err
	}

	bindDefault, peerDefault := "127.0.0.1:8080", "127.0.0.1:9090"
	durabilityDefault := ObjectStoreDurabilityAsync
	if local {
		// Keep explicit listener settings visible to Open's conflict checks.
		bindDefault, peerDefault = "", ""
		if objStoreDir != "" || os.Getenv("RHIZA_OBJSTORE_PROVIDER") != "" || os.Getenv("RHIZA_OBJSTORE_BUCKET") != "" || os.Getenv("RHIZA_OBJSTORE_ENDPOINT") != "" {
			durabilityDefault = ObjectStoreDurabilityBeforeAck
		}
	}
	return Config{
		Local:     local,
		ClusterID: configEnvOrDefault("RHIZA_CLUSTER_ID", "cluster-a"), NodeID: nodeID,
		DataDir: configEnvOrDefault("RHIZA_DATA_DIR", "./rhiza-data"), BindAddr: configEnvOrDefault("RHIZA_BIND_ADDR", bindDefault),
		PeerAddr: configEnvOrDefault("RHIZA_PEER_ADDR", peerDefault), AdminToken: os.Getenv("RHIZA_ADMIN_TOKEN"), PeerToken: peerToken, Members: members, EnableReconfiguration: enableReconfiguration, Learner: learner,
		ObjStoreProvider: os.Getenv("RHIZA_OBJSTORE_PROVIDER"), ObjStoreDir: objStoreDir, ObjStorePrefix: os.Getenv("RHIZA_OBJSTORE_PREFIX"),
		ObjStoreEndpoint: os.Getenv("RHIZA_OBJSTORE_ENDPOINT"), ObjStoreBucket: os.Getenv("RHIZA_OBJSTORE_BUCKET"), ObjStoreRegion: os.Getenv("RHIZA_OBJSTORE_REGION"),
		ObjStoreInsecure: objStoreInsecure, ObjStoreRetries: objStoreRetries, ObjStoreAccessKey: os.Getenv("RHIZA_OBJSTORE_ACCESS_KEY"),
		ObjStoreSecretKey: os.Getenv("RHIZA_OBJSTORE_SECRET_KEY"), ObjStoreSessionToken: os.Getenv("RHIZA_OBJSTORE_SESSION_TOKEN"),
		ObjStoreServiceAccount: os.Getenv("RHIZA_OBJSTORE_SERVICE_ACCOUNT"), ObjStoreAzureTenantID: os.Getenv("RHIZA_OBJSTORE_AZURE_TENANT_ID"),
		ObjStoreAzureClientID: os.Getenv("RHIZA_OBJSTORE_AZURE_CLIENT_ID"), ObjStoreAzureClientSecret: os.Getenv("RHIZA_OBJSTORE_AZURE_CLIENT_SECRET"),
		ObjStoreAzureStorageAccount: os.Getenv("RHIZA_OBJSTORE_AZURE_STORAGE_ACCOUNT"), ObjStoreAzureStorageAccountKey: os.Getenv("RHIZA_OBJSTORE_AZURE_STORAGE_ACCOUNT_KEY"),
		ObjStoreAzureConnectionString: os.Getenv("RHIZA_OBJSTORE_AZURE_CONNECTION_STRING"), ObjStoreAzureUserAssignedID: os.Getenv("RHIZA_OBJSTORE_AZURE_USER_ASSIGNED_ID"),
		ObjStoreDurability: ObjectStoreDurability(configEnvOrDefault("RHIZA_OBJSTORE_DURABILITY", string(durabilityDefault))), ObjStoreSyncInterval: objStoreSyncInterval,
		ObjStoreBatchDelay: objStoreBatchDelay, ObjStoreGCInterval: objStoreGCInterval, ObjStoreGCGracePeriod: objStoreGCGracePeriod,
		ObjStoreArchiveCompression: archiveCompression,
		ObjStoreArchiveInline:      archiveInline,
		CheckpointInterval:         checkpointInterval, CheckpointTailBytes: checkpointTailBytes, CheckpointRetainCount: checkpointRetainCount, MaxWALBytes: maxWALBytes,
		MaxConcurrentReads: maxConcurrentReads, MaxLongPollReads: maxLongPollReads,
		WALSyncInterval: walSyncInterval, WALGroupCommitDelay: walGroupCommitDelay,
		WALAsyncPeriodicSync:    walAsyncPeriodicSync,
		GenerationGuardLeaseTTL: generationGuardLeaseTTL, AdmissionLeaseTTL: admissionLeaseTTL,
		ObjStoreFlushMaxSlots: objStoreFlushMaxSlots, ObjStoreFlushMaxBytes: objStoreFlushMaxBytes,
		MaxUnflushedWALBytes:          maxUnflushedWALBytes,
		LocalGraphNodePropertyIndexes: indexes,
	}, nil
}

func configEnvOrDefault(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

// configEnvPeerToken resolves this process's private peer identity secret.
// RHIZA_PEER_TOKENS is the per-node map a StatefulSet needs because one Pod
// template cannot mount a distinct Secret per replica; RHIZA_PEER_TOKEN is the
// single-node form used by learners and standalone processes.
func configEnvPeerToken(nodeID string) (string, error) {
	raw := os.Getenv("RHIZA_PEER_TOKENS")
	if raw == "" {
		return os.Getenv("RHIZA_PEER_TOKEN"), nil
	}
	if os.Getenv("RHIZA_PEER_TOKEN") != "" {
		return "", errors.New("RHIZA_PEER_TOKENS conflicts with RHIZA_PEER_TOKEN")
	}
	var tokens map[string]string
	if err := decodeConfigEnvJSON(raw, &tokens); err != nil {
		return "", fmt.Errorf("invalid RHIZA_PEER_TOKENS: %w", err)
	}
	token, ok := tokens[nodeID]
	if !ok || token == "" {
		return "", fmt.Errorf("RHIZA_PEER_TOKENS has no entry for node %q", nodeID)
	}
	return token, nil
}

func parseConfigEnvDuration(key, defaultValue string, valid func(time.Duration) bool) (time.Duration, error) {
	value, err := time.ParseDuration(configEnvOrDefault(key, defaultValue))
	if err != nil || !valid(value) {
		return 0, fmt.Errorf("invalid %s", key)
	}
	return value, nil
}

func parseConfigEnvInt64(key, defaultValue string, valid func(int64) bool) (int64, error) {
	value, err := strconv.ParseInt(configEnvOrDefault(key, defaultValue), 10, 64)
	if err != nil || !valid(value) {
		return 0, fmt.Errorf("invalid %s", key)
	}
	return value, nil
}

func parseConfigEnvInt(key, defaultValue string, valid func(int) bool) (int, error) {
	value, err := strconv.Atoi(configEnvOrDefault(key, defaultValue))
	if err != nil || !valid(value) {
		return 0, fmt.Errorf("invalid %s", key)
	}
	return value, nil
}

func parseConfigEnvBool(key string) (bool, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return false, nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("invalid %s: %w", key, err)
	}
	return value, nil
}

func configEnvObjectStoreDir() (string, error) {
	value, legacy := os.Getenv("RHIZA_OBJSTORE_DIR"), os.Getenv("RHIZA_FILESYSTEM_DIR")
	if value != "" && legacy != "" && value != legacy {
		return "", errors.New("RHIZA_OBJSTORE_DIR conflicts with legacy RHIZA_FILESYSTEM_DIR")
	}
	if value != "" {
		return value, nil
	}
	return legacy, nil
}

func decodeConfigEnvJSON(raw string, value any) error {
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("trailing JSON")
	}
	return nil
}
