package types

import (
	"time"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// NodeConfig describes a single node in the cluster.
type NodeConfig = quepaxa.Member

// ClusterConfig describes the current cluster membership.
type ClusterConfig = quepaxa.Cluster

// NodeRole is the role of a node in the cluster.
type NodeRole int

const (
	RoleLearner NodeRole = iota
	RoleVoter
)

type ObjectStoreDurability string

const (
	ObjectStoreDurabilityAsync     ObjectStoreDurability = "async"
	ObjectStoreDurabilityBeforeAck ObjectStoreDurability = "before-ack"
	LocalArchiveFormatVersion      uint                  = 3
)

// GraphNodePropertyIndex is node-local derived state rebuilt when a materializer is replaced.
// When RangeProperty is empty, Rhiza creates a single-property ordered index on (Label, Property).
// When RangeProperty is non-empty, Rhiza creates a composite (Property, RangeProperty) index on Label.
type GraphNodePropertyIndex struct {
	Label         string `json:"label"`
	Property      string `json:"property"`
	RangeProperty string `json:"range_property,omitempty"`
}

// ExecutionConfig holds runtime configuration.
type ExecutionConfig struct {
	Local      bool      `json:"local,omitempty"`
	ClusterID  ClusterID `json:"cluster_id"`
	NodeID     NodeID    `json:"node_id"`
	DataDir    string    `json:"data_dir"`
	BindAddr   string    `json:"bind_addr"`
	PeerAddr   string    `json:"peer_addr"`
	AdminToken string    `json:"admin_token"`
	// PeerToken is this process's private peer identity secret. It is never
	// replicated; Members carry only public identity.
	PeerToken                     string                   `json:"peer_token"`
	Members                       []NodeConfig             `json:"members"`
	EnableReconfiguration         bool                     `json:"enable_reconfiguration,omitempty"`
	Learner                       *NodeConfig              `json:"learner,omitempty"`
	LocalGraphNodePropertyIndexes []GraphNodePropertyIndex `json:"local_graph_node_property_indexes,omitempty"`

	// Object store configuration
	ObjStoreEndpoint               string                `json:"objstore_endpoint"`
	ObjStoreBucket                 string                `json:"objstore_bucket"`
	ObjStoreProvider               string                `json:"objstore_provider"`
	ObjStoreDir                    string                `json:"objstore_dir"`
	ObjStorePrefix                 string                `json:"objstore_prefix"`
	ObjStoreRegion                 string                `json:"objstore_region"`
	ObjStoreInsecure               bool                  `json:"objstore_insecure"`
	ObjStoreRetries                int                   `json:"objstore_retries"`
	ObjStoreAccessKey              string                `json:"objstore_access_key"`
	ObjStoreSecretKey              string                `json:"objstore_secret_key"`
	ObjStoreSessionToken           string                `json:"objstore_session_token"`
	ObjStoreServiceAccount         string                `json:"objstore_service_account"`
	ObjStoreAzureTenantID          string                `json:"objstore_azure_tenant_id"`
	ObjStoreAzureClientID          string                `json:"objstore_azure_client_id"`
	ObjStoreAzureClientSecret      string                `json:"objstore_azure_client_secret"`
	ObjStoreAzureStorageAccount    string                `json:"objstore_azure_storage_account"`
	ObjStoreAzureStorageAccountKey string                `json:"objstore_azure_storage_account_key"`
	ObjStoreAzureConnectionString  string                `json:"objstore_azure_connection_string"`
	ObjStoreAzureUserAssignedID    string                `json:"objstore_azure_user_assigned_id"`
	ObjStoreDurability             ObjectStoreDurability `json:"objstore_durability"`
	ObjStoreSyncInterval           time.Duration         `json:"objstore_sync_interval"`
	ObjStoreBatchDelay             time.Duration         `json:"objstore_batch_delay"`
	ObjStoreArchiveCompression     bool                  `json:"objstore_archive_compression,omitempty"`
	ObjStoreArchiveInline          bool                  `json:"objstore_archive_inline,omitempty"`
	// ObjStoreGCInterval controls Local backup GC. Non-Local HA managers remain
	// append-only; positive values are accepted but do not reclaim HA data.
	ObjStoreGCInterval    time.Duration `json:"objstore_gc_interval"`
	ObjStoreGCGracePeriod time.Duration `json:"objstore_gc_grace_period"`

	// Timing
	CheckpointInterval    time.Duration `json:"checkpoint_interval"`
	CheckpointTailBytes   int64         `json:"checkpoint_tail_bytes"`
	CheckpointRetainCount int           `json:"checkpoint_retain_count"`
	MaxWALBytes           int64         `json:"max_wal_bytes"`
	MaxConcurrentReads    int           `json:"max_concurrent_reads"`
	MaxLongPollReads      int           `json:"max_long_poll_reads"`

	// Runtime tuning (optional; zero values use safe operational defaults)
	HTTPReadTimeout               time.Duration `json:"http_read_timeout,omitempty"`
	HTTPWriteTimeout              time.Duration `json:"http_write_timeout,omitempty"`
	HTTPIdleTimeout               time.Duration `json:"http_idle_timeout,omitempty"`
	ShutdownTimeout               time.Duration `json:"shutdown_timeout,omitempty"`
	DrainTimeout                  time.Duration `json:"drain_timeout,omitempty"`
	WALSegmentMaxBytes            int64         `json:"wal_segment_max_bytes,omitempty"`
	LocalCheckpointMaxBytes       uint64        `json:"local_checkpoint_max_bytes,omitempty"`
	LocalDescriptorMaxBytes       int           `json:"local_descriptor_max_bytes,omitempty"`
	RecoveryLeaseDuration         time.Duration `json:"recovery_lease_duration,omitempty"`
	RecoveryRenewInterval         time.Duration `json:"recovery_renew_interval,omitempty"`
	LocalRPCTimeout               time.Duration `json:"local_rpc_timeout,omitempty"`
	PeerRPCTimeout                time.Duration `json:"peer_rpc_timeout,omitempty"`
	PeerIdleTimeout               time.Duration `json:"peer_idle_timeout,omitempty"`
	CheckpointPrepareTimeout      time.Duration `json:"checkpoint_prepare_timeout,omitempty"`
	RecoveryStatusTimeout         time.Duration `json:"recovery_status_timeout,omitempty"`
	RecoveryArchiveTimeout        time.Duration `json:"recovery_archive_timeout,omitempty"`
	ArchiveSyncTimeout            time.Duration `json:"archive_sync_timeout,omitempty"`
	ForkLeaseDuration             time.Duration `json:"fork_lease_duration,omitempty"`
	MaxRequestBodyBytes           int64         `json:"max_request_body_bytes,omitempty"`
	MaxRetainedDecisionSlots      int           `json:"max_retained_decision_slots,omitempty"`
	FrozenRecoveryTimeout         time.Duration `json:"frozen_recovery_timeout,omitempty"`
	MaxSQLBytes                   int           `json:"max_sql_bytes,omitempty"`
	MaxSQLStatements              int           `json:"max_sql_statements,omitempty"`
	MaxSQLArgs                    int           `json:"max_sql_args,omitempty"`
	MaxSQLResultColumns           int           `json:"max_sql_result_columns,omitempty"`
	MaxReturningRows              int           `json:"max_returning_rows,omitempty"`
	MaxResultBytes                int           `json:"max_result_bytes,omitempty"`
	MaxMutationResultBytes        int           `json:"max_mutation_result_bytes,omitempty"`
	MaxCellBytes                  int           `json:"max_cell_bytes,omitempty"`
	MaxGraphReachableDepth        int           `json:"max_graph_reachable_depth,omitempty"`
	MaxGraphReachableEdges        int           `json:"max_graph_reachable_edges,omitempty"`
	MaxGraphQueryWork             int           `json:"max_graph_query_work,omitempty"`
	MaxGraphPropertyIndexes       int           `json:"max_graph_property_indexes,omitempty"`
	ExperimentalQueryBatchTimeout time.Duration `json:"experimental_query_batch_timeout,omitempty"`
	WALSyncInterval               time.Duration `json:"wal_sync_interval,omitempty"`
	WALGroupCommitDelay           time.Duration `json:"wal_group_commit_delay,omitempty"`
	WALAsyncPeriodicSync          bool          `json:"wal_async_periodic_sync,omitempty"`
	GenerationGuardLeaseTTL       time.Duration `json:"generation_guard_lease_ttl,omitempty"`
	AdmissionLeaseTTL             time.Duration `json:"admission_lease_ttl,omitempty"`
	ObjStoreFlushMaxSlots         int           `json:"objstore_flush_max_slots,omitempty"`
	ObjStoreFlushMaxBytes         int64         `json:"objstore_flush_max_bytes,omitempty"`
	MaxUnflushedWALBytes          int64         `json:"max_unflushed_bytes,omitempty"`
}
