package types

import (
	"fmt"
	"time"
)

// DefaultExecutionTuning returns an ExecutionConfig populated with the default
// values for all optional runtime tuning fields.
func DefaultExecutionTuning() ExecutionConfig {
	return ExecutionConfig{
		CheckpointInterval:            15 * time.Minute,
		ObjStoreGCInterval:            time.Hour,
		HTTPReadTimeout:               30 * time.Second,
		HTTPWriteTimeout:              60 * time.Second,
		HTTPIdleTimeout:               120 * time.Second,
		ShutdownTimeout:               10 * time.Second,
		DrainTimeout:                  30 * time.Second,
		WALSegmentMaxBytes:            64 * 1024 * 1024,
		LocalCheckpointMaxBytes:       32 << 30,
		LocalDescriptorMaxBytes:       16 << 10,
		RecoveryLeaseDuration:         2 * time.Minute,
		RecoveryRenewInterval:         40 * time.Second,
		LocalRPCTimeout:               30 * time.Second,
		PeerRPCTimeout:                5 * time.Second,
		PeerIdleTimeout:               30 * time.Second,
		CheckpointPrepareTimeout:      5 * time.Minute,
		RecoveryStatusTimeout:         2 * time.Second,
		RecoveryArchiveTimeout:        30 * time.Second,
		ArchiveSyncTimeout:            5 * time.Minute,
		ForkLeaseDuration:             10 * time.Minute,
		MaxRequestBodyBytes:           1 << 20,
		MaxRetainedDecisionSlots:      4096,
		FrozenRecoveryTimeout:         500 * time.Millisecond,
		MaxSQLBytes:                   256 << 10,
		MaxSQLStatements:              64,
		MaxSQLArgs:                    999,
		MaxSQLResultColumns:           2000,
		MaxReturningRows:              10_000,
		MaxResultBytes:                16 << 20,
		MaxMutationResultBytes:        1 << 20,
		MaxCellBytes:                  1 << 20,
		MaxGraphReachableDepth:        64,
		MaxGraphReachableEdges:        1_000_000,
		MaxGraphQueryWork:             10_000_000,
		MaxGraphPropertyIndexes:       64,
		ExperimentalQueryBatchTimeout: 2 * time.Second,
		WALSyncInterval:               time.Second,
		WALGroupCommitDelay:           0,
		WALAsyncPeriodicSync:          false,
		GenerationGuardLeaseTTL:       250 * time.Millisecond,
		AdmissionLeaseTTL:             250 * time.Millisecond,
		ObjStoreFlushMaxSlots:         512,
		ObjStoreFlushMaxBytes:         4 << 20,
		MaxUnflushedWALBytes:          0,
	}
}

// TuningOrDefault returns a copy of c with all zero tuning fields replaced by
// DefaultExecutionTuning().
func (c ExecutionConfig) TuningOrDefault() ExecutionConfig {
	d := DefaultExecutionTuning()
	if c.CheckpointInterval == 0 {
		c.CheckpointInterval = d.CheckpointInterval
	}
	if c.ObjStoreGCInterval == 0 {
		c.ObjStoreGCInterval = d.ObjStoreGCInterval
	}
	if c.HTTPReadTimeout == 0 {
		c.HTTPReadTimeout = d.HTTPReadTimeout
	}
	if c.HTTPWriteTimeout == 0 {
		c.HTTPWriteTimeout = d.HTTPWriteTimeout
	}
	if c.HTTPIdleTimeout == 0 {
		c.HTTPIdleTimeout = d.HTTPIdleTimeout
	}
	if c.ShutdownTimeout == 0 {
		c.ShutdownTimeout = d.ShutdownTimeout
	}
	if c.DrainTimeout == 0 {
		c.DrainTimeout = d.DrainTimeout
	}
	if c.WALSegmentMaxBytes == 0 {
		c.WALSegmentMaxBytes = d.WALSegmentMaxBytes
	}
	if c.LocalCheckpointMaxBytes == 0 {
		c.LocalCheckpointMaxBytes = d.LocalCheckpointMaxBytes
	}
	if c.LocalDescriptorMaxBytes == 0 {
		c.LocalDescriptorMaxBytes = d.LocalDescriptorMaxBytes
	}
	if c.RecoveryLeaseDuration == 0 {
		c.RecoveryLeaseDuration = d.RecoveryLeaseDuration
	}
	if c.RecoveryRenewInterval == 0 {
		c.RecoveryRenewInterval = d.RecoveryRenewInterval
	}
	if c.LocalRPCTimeout == 0 {
		c.LocalRPCTimeout = d.LocalRPCTimeout
	}
	if c.PeerRPCTimeout == 0 {
		c.PeerRPCTimeout = d.PeerRPCTimeout
	}
	if c.PeerIdleTimeout == 0 {
		c.PeerIdleTimeout = d.PeerIdleTimeout
	}
	if c.CheckpointPrepareTimeout == 0 {
		c.CheckpointPrepareTimeout = d.CheckpointPrepareTimeout
	}
	if c.RecoveryStatusTimeout == 0 {
		c.RecoveryStatusTimeout = d.RecoveryStatusTimeout
	}
	if c.RecoveryArchiveTimeout == 0 {
		c.RecoveryArchiveTimeout = d.RecoveryArchiveTimeout
	}
	if c.ArchiveSyncTimeout == 0 {
		c.ArchiveSyncTimeout = d.ArchiveSyncTimeout
	}
	if c.ForkLeaseDuration == 0 {
		c.ForkLeaseDuration = d.ForkLeaseDuration
	}
	if c.MaxRequestBodyBytes == 0 {
		c.MaxRequestBodyBytes = d.MaxRequestBodyBytes
	}
	if c.MaxRetainedDecisionSlots == 0 {
		c.MaxRetainedDecisionSlots = d.MaxRetainedDecisionSlots
	}
	if c.FrozenRecoveryTimeout == 0 {
		c.FrozenRecoveryTimeout = d.FrozenRecoveryTimeout
	}
	if c.MaxSQLBytes == 0 {
		c.MaxSQLBytes = d.MaxSQLBytes
	}
	if c.MaxSQLStatements == 0 {
		c.MaxSQLStatements = d.MaxSQLStatements
	}
	if c.MaxSQLArgs == 0 {
		c.MaxSQLArgs = d.MaxSQLArgs
	}
	if c.MaxSQLResultColumns == 0 {
		c.MaxSQLResultColumns = d.MaxSQLResultColumns
	}
	if c.MaxReturningRows == 0 {
		c.MaxReturningRows = d.MaxReturningRows
	}
	if c.MaxResultBytes == 0 {
		c.MaxResultBytes = d.MaxResultBytes
	}
	if c.MaxMutationResultBytes == 0 {
		c.MaxMutationResultBytes = d.MaxMutationResultBytes
	}
	if c.MaxCellBytes == 0 {
		c.MaxCellBytes = d.MaxCellBytes
	}
	if c.MaxGraphReachableDepth == 0 {
		c.MaxGraphReachableDepth = d.MaxGraphReachableDepth
	}
	if c.MaxGraphReachableEdges == 0 {
		c.MaxGraphReachableEdges = d.MaxGraphReachableEdges
	}
	if c.MaxGraphQueryWork == 0 {
		c.MaxGraphQueryWork = d.MaxGraphQueryWork
	}
	if c.MaxGraphPropertyIndexes == 0 {
		c.MaxGraphPropertyIndexes = d.MaxGraphPropertyIndexes
	}
	if c.ExperimentalQueryBatchTimeout == 0 {
		c.ExperimentalQueryBatchTimeout = d.ExperimentalQueryBatchTimeout
	}
	if c.WALSyncInterval == 0 {
		c.WALSyncInterval = d.WALSyncInterval
	}
	if c.GenerationGuardLeaseTTL == 0 {
		c.GenerationGuardLeaseTTL = d.GenerationGuardLeaseTTL
	}
	if c.AdmissionLeaseTTL == 0 {
		c.AdmissionLeaseTTL = d.AdmissionLeaseTTL
	}
	if c.ObjStoreFlushMaxSlots == 0 {
		c.ObjStoreFlushMaxSlots = d.ObjStoreFlushMaxSlots
	}
	if c.ObjStoreFlushMaxBytes == 0 {
		c.ObjStoreFlushMaxBytes = d.ObjStoreFlushMaxBytes
	}
	return c
}

// ValidateTuning validates all optional runtime tuning fields on ExecutionConfig.
// Zero values are accepted (meaning use default); negative or out-of-range
// values are rejected.
func (c ExecutionConfig) ValidateTuning() error {
	durations := []struct {
		name string
		val  time.Duration
		min  time.Duration
		max  time.Duration
	}{
		{"http_read_timeout", c.HTTPReadTimeout, time.Second, 30 * time.Minute},
		{"http_write_timeout", c.HTTPWriteTimeout, time.Second, 30 * time.Minute},
		{"http_idle_timeout", c.HTTPIdleTimeout, time.Second, time.Hour},
		{"shutdown_timeout", c.ShutdownTimeout, 100 * time.Millisecond, 10 * time.Minute},
		{"drain_timeout", c.DrainTimeout, 100 * time.Millisecond, 10 * time.Minute},
		{"recovery_lease_duration", c.RecoveryLeaseDuration, 5 * time.Second, time.Hour},
		{"recovery_renew_interval", c.RecoveryRenewInterval, time.Second, 30 * time.Minute},
		{"local_rpc_timeout", c.LocalRPCTimeout, 100 * time.Millisecond, 10 * time.Minute},
		{"peer_rpc_timeout", c.PeerRPCTimeout, 100 * time.Millisecond, 10 * time.Minute},
		{"peer_idle_timeout", c.PeerIdleTimeout, time.Second, time.Hour},
		{"checkpoint_prepare_timeout", c.CheckpointPrepareTimeout, time.Second, time.Hour},
		{"recovery_status_timeout", c.RecoveryStatusTimeout, 100 * time.Millisecond, 5 * time.Minute},
		{"recovery_archive_timeout", c.RecoveryArchiveTimeout, time.Second, 30 * time.Minute},
		{"archive_sync_timeout", c.ArchiveSyncTimeout, time.Second, 2 * time.Hour},
		{"fork_lease_duration", c.ForkLeaseDuration, 10 * time.Second, 2 * time.Hour},
		{"frozen_recovery_timeout", c.FrozenRecoveryTimeout, 10 * time.Millisecond, time.Minute},
		{"experimental_query_batch_timeout", c.ExperimentalQueryBatchTimeout, 10 * time.Millisecond, 5 * time.Minute},
		{"wal_sync_interval", c.WALSyncInterval, 10 * time.Millisecond, time.Minute},
	}
	for _, d := range durations {
		if d.val == 0 {
			continue
		}
		if d.val < d.min || d.val > d.max {
			return fmt.Errorf("%s %s out of range [%s, %s]", d.name, d.val, d.min, d.max)
		}
	}
	eff := c.TuningOrDefault()
	if eff.RecoveryRenewInterval >= eff.RecoveryLeaseDuration {
		return fmt.Errorf("recovery_renew_interval %s must be less than recovery_lease_duration %s", eff.RecoveryRenewInterval, eff.RecoveryLeaseDuration)
	}
	if c.WALSegmentMaxBytes < 0 || (c.WALSegmentMaxBytes > 0 && (c.WALSegmentMaxBytes < 64*1024 || c.WALSegmentMaxBytes > 4<<30)) {
		return fmt.Errorf("wal_segment_max_bytes %d out of range [64KiB, 4GiB]", c.WALSegmentMaxBytes)
	}
	if c.LocalCheckpointMaxBytes > 0 && c.LocalCheckpointMaxBytes < 1<<20 {
		return fmt.Errorf("local_checkpoint_max_bytes %d must be at least 1MiB", c.LocalCheckpointMaxBytes)
	}
	if c.LocalDescriptorMaxBytes < 0 || (c.LocalDescriptorMaxBytes > 0 && c.LocalDescriptorMaxBytes < 1024) {
		return fmt.Errorf("local_descriptor_max_bytes %d must be at least 1024", c.LocalDescriptorMaxBytes)
	}
	if c.MaxRequestBodyBytes < 0 || (c.MaxRequestBodyBytes > 0 && c.MaxRequestBodyBytes < 1024) {
		return fmt.Errorf("max_request_body_bytes %d must be at least 1024", c.MaxRequestBodyBytes)
	}
	ints := []struct {
		name string
		val  int
		min  int
		max  int
	}{
		{"max_retained_decision_slots", c.MaxRetainedDecisionSlots, 64, 1_000_000},
		{"max_sql_bytes", c.MaxSQLBytes, 1024, 64 << 20},
		{"max_sql_statements", c.MaxSQLStatements, 1, 10_000},
		{"max_sql_args", c.MaxSQLArgs, 1, 100_000},
		{"max_sql_result_columns", c.MaxSQLResultColumns, 1, 100_000},
		{"max_returning_rows", c.MaxReturningRows, 1, 10_000_000},
		{"max_result_bytes", c.MaxResultBytes, 1024, 512 << 20},
		{"max_mutation_result_bytes", c.MaxMutationResultBytes, 1024, 64 << 20},
		{"max_cell_bytes", c.MaxCellBytes, 1024, 64 << 20},
		{"max_graph_reachable_depth", c.MaxGraphReachableDepth, 1, 4096},
		{"max_graph_reachable_edges", c.MaxGraphReachableEdges, 1, 100_000_000},
		{"max_graph_query_work", c.MaxGraphQueryWork, 1, 1_000_000_000},
		{"max_graph_property_indexes", c.MaxGraphPropertyIndexes, 1, 4096},
	}
	for _, item := range ints {
		if item.val == 0 {
			continue
		}
		if item.val < item.min || item.val > item.max {
			return fmt.Errorf("%s %d out of range [%d, %d]", item.name, item.val, item.min, item.max)
		}
	}
	if c.WALGroupCommitDelay < 0 || c.WALGroupCommitDelay > 10*time.Millisecond {
		return fmt.Errorf("wal_group_commit_delay %s out of range [0, 10ms]", c.WALGroupCommitDelay)
	}
	if c.GenerationGuardLeaseTTL > 0 && (c.GenerationGuardLeaseTTL < 10*time.Millisecond || c.GenerationGuardLeaseTTL > 30*time.Second) {
		return fmt.Errorf("generation_guard_lease_ttl %s out of range [10ms, 30s]", c.GenerationGuardLeaseTTL)
	}
	if c.AdmissionLeaseTTL > 0 && (c.AdmissionLeaseTTL < 10*time.Millisecond || c.AdmissionLeaseTTL > 30*time.Second) {
		return fmt.Errorf("admission_lease_ttl %s out of range [10ms, 30s]", c.AdmissionLeaseTTL)
	}
	if c.ObjStoreFlushMaxSlots > 65536 {
		return fmt.Errorf("objstore_flush_max_slots %d out of range [1, 65536]", c.ObjStoreFlushMaxSlots)
	}
	if c.ObjStoreFlushMaxBytes > 0 && (c.ObjStoreFlushMaxBytes < 64<<10 || c.ObjStoreFlushMaxBytes > 64<<20) {
		return fmt.Errorf("objstore_flush_max_bytes %d out of range [64KiB, 64MiB]", c.ObjStoreFlushMaxBytes)
	}
	if c.MaxUnflushedWALBytes < 0 || (c.MaxUnflushedWALBytes > 0 && c.MaxUnflushedWALBytes < 64<<10) {
		return fmt.Errorf("max_unflushed_bytes %d must be 0 or at least 64KiB", c.MaxUnflushedWALBytes)
	}
	return nil
}
