# Runtime Configuration Reference

All runtime tuning and policy fields added in `rhiza` are **backward-compatible**:

- Omitting any new `ExecutionConfig` field (or setting it to `0`) preserves the previous built-in default and does not change `ManagedMemberConfigDigest`.
- `OperatorTimeouts` defaults to the previous built-in constants at process startup and can be overridden via `rhiza-operator` CLI flags or `operator.ConfigureOperatorTimeouts`.
- `AutoPolicy.UnmarshalJSON` defaults omitted fields (`failureGraceSeconds: 30`, `cooldownSeconds: 60`, `maxRecoveriesPerDay: 64`) while preserving explicit `0` values.

---

## 1. Automatic Recovery Policy (`AutoPolicy`)

Used by guarded recovery (`V1Alpha2RuntimeProfile.Policy`) and legacy automatic recovery.

| JSON Field | Default (when omitted) | Allowed Range | Behavior |
| :--- | :--- | :--- | :--- |
| `failureGraceSeconds` | `30` (`DefaultFailureGraceSeconds`) | `0 .. maxPolicySeconds` | `0` disables the grace wait and proceeds immediately once other gates pass; negative values block automatic recovery (`AutoBlocked`). |
| `cooldownSeconds` | `60` (`DefaultCooldownSeconds`) | `1 .. maxPolicySeconds` | Explicit `0` or negative blocks automatic recovery (`AutoBlocked`). |
| `maxRecoveriesPerDay` | `64` (`DefaultMaxRecoveriesPerDay`) | `0` or positive | `0` disables the 24h recovery cap (unlimited; `cooldownSeconds` still applies). Negative values block recovery. For guarded recovery positive values, effective cap is `min(maxRecoveriesPerDay, 64)` to match `status.recoveryHistory` (`maxItems: 64`). |
| `allowDataLoss` | `false` | `true` / `false` | Must match guarded recovery durability mode (`async` requires `true`; `before-ack` requires `false`). |

---

## 2. Operator Timeouts (`OperatorTimeouts` / `rhiza-operator`)

Configured via `rhiza-operator` CLI flags or `operator.ConfigureOperatorTimeouts`. Passing `0` to any field uses its default.

| CLI Flag | Struct Field | Default | Allowed Range |
| :--- | :--- | :--- | :--- |
| `-http-timeout` | `HTTPTimeout` | `30s` | `[1s, 10m]` |
| `-probe-timeout` | `ProbeTimeout` | `5s` | `[100ms, 1m]` |
| `-membership-timeout` | `MembershipTimeout` | `10s` | `[1s, 5m]` |
| `-max-fence-timeout` | `MaxFenceTimeout` | `10s` | `[1s, 5m]` |
| `-lease-duration` | `LeaseDuration` | `15s` | `[2s, 10m]` |
| `-renew-deadline` | `RenewDeadline` | `10s` | `(0, LeaseDuration)` |
| `-retry-period` | `RetryPeriod` | `2s` | `[100ms, RenewDeadline)` |
| `-replica-check-wait` | `ReplicaCheckWait` | `6s` | `[1s, 5m]` |
| `-replica-check-ttl` | `ReplicaCheckTTL` | `10s` | `[ReplicaCheckWait, 10m]` |
| `-mode-poll-interval` | `ModePollInterval` | `1s` | `[100ms, 1m]` |
| `-independent-quiet-window-min-seconds` | `IndependentQuietWindowMinSeconds` | `30` | `[1, 86400]` |
| `-attestation-clock-skew` | `AttestationClockSkew` | `2m` | `[0, 1h]` |

---

## 3. Node, Checkpoint, and WAL (`ExecutionConfig`)

Validated on `Node.Open` via `ExecutionConfig.ValidateTuning()`. Zero values fall back to defaults.

| JSON Field | Struct Field | Default | Allowed Range |
| :--- | :--- | :--- | :--- |
| `checkpoint_interval` | `CheckpointInterval` | `15m` | `>= 0` |
| `objstore_gc_interval` | `ObjStoreGCInterval` | `1h` | `>= 0` |
| `http_read_timeout` | `HTTPReadTimeout` | `30s` | `[1s, 30m]` |
| `http_write_timeout` | `HTTPWriteTimeout` | `60s` | `[1s, 30m]` |
| `http_idle_timeout` | `HTTPIdleTimeout` | `120s` | `[1s, 1h]` |
| `shutdown_timeout` | `ShutdownTimeout` | `10s` | `[100ms, 10m]` |
| `drain_timeout` | `DrainTimeout` | `30s` | `[100ms, 10m]` |
| `wal_segment_max_bytes` | `WALSegmentMaxBytes` | `64 MiB` | `[64 KiB, 4 GiB]` |
| `wal_sync_interval` | `WALSyncInterval` | `1s` | `[10ms, 1m]` |
| `wal_group_commit_delay` | `WALGroupCommitDelay` | `0` | `[0, 10ms]` |
| `wal_async_periodic_sync` | `WALAsyncPeriodicSync` | `false` | `true` / `false` |
| `generation_guard_lease_ttl` | `GenerationGuardLeaseTTL` | `250ms` | `[10ms, 30s]` |
| `admission_lease_ttl` | `AdmissionLeaseTTL` | `250ms` | `[10ms, 30s]` |
| `objstore_flush_max_slots` | `ObjStoreFlushMaxSlots` | `512` | `[1, 65536]` (`0` uses default) |
| `objstore_flush_max_bytes` | `ObjStoreFlushMaxBytes` | `4 MiB` | `[64 KiB, 64 MiB]` |
| `max_unflushed_bytes` | `MaxUnflushedWALBytes` | `0` | `0` (disabled) or `>= 64 KiB` |
| `local_checkpoint_max_bytes` | `LocalCheckpointMaxBytes` | `32 GiB` | `>= 1 MiB` |
| `local_descriptor_max_bytes` | `LocalDescriptorMaxBytes` | `16 KiB` | `>= 1024` |
| `recovery_lease_duration` | `RecoveryLeaseDuration` | `2m` | `[5s, 1h]` |
| `recovery_renew_interval` | `RecoveryRenewInterval` | `40s` | `[1s, min(30m, RecoveryLeaseDuration))` |
| `local_rpc_timeout` | `LocalRPCTimeout` | `30s` | `[100ms, 10m]` |

---

## 4. Network and Recovery (`ExecutionConfig`)

| JSON Field | Struct Field | Default | Allowed Range |
| :--- | :--- | :--- | :--- |
| `peer_rpc_timeout` | `PeerRPCTimeout` | `5s` | `[100ms, 10m]` |
| `peer_idle_timeout` | `PeerIdleTimeout` | `30s` | `[1s, 1h]` |
| `checkpoint_prepare_timeout` | `CheckpointPrepareTimeout` | `5m` | `[1s, 1h]` |
| `recovery_status_timeout` | `RecoveryStatusTimeout` | `2s` | `[100ms, 5m]` |
| `recovery_archive_timeout` | `RecoveryArchiveTimeout` | `30s` | `[1s, 30m]` |
| `archive_sync_timeout` | `ArchiveSyncTimeout` | `5m` | `[1s, 2h]` |
| `fork_lease_duration` | `ForkLeaseDuration` | `10m` | `[10s, 2h]` |
| `max_request_body_bytes` | `MaxRequestBodyBytes` | `1 MiB` | `>= 1024` |

---

## 5. Consensus and Materializer (`ExecutionConfig`)

| JSON Field | Struct Field | Default | Allowed Range |
| :--- | :--- | :--- | :--- |
| `max_retained_decision_slots` | `MaxRetainedDecisionSlots` | `4096` | `[64, 1000000]` |
| `frozen_recovery_timeout` | `FrozenRecoveryTimeout` | `500ms` | `[10ms, 1m]` |
| `max_sql_bytes` | `MaxSQLBytes` | `256 KiB` | `[1024, 64 MiB]` |
| `max_sql_statements` | `MaxSQLStatements` | `64` | `[1, 10000]` |
| `max_sql_args` | `MaxSQLArgs` | `999` | `[1, 100000]` |
| `max_sql_result_columns` | `MaxSQLResultColumns` | `2000` | `[1, 100000]` |
| `max_returning_rows` | `MaxReturningRows` | `10000` | `[1, 10000000]` |
| `max_result_bytes` | `MaxResultBytes` | `16 MiB` | `[1024, 512 MiB]` |
| `max_mutation_result_bytes` | `MaxMutationResultBytes` | `1 MiB` | `[1024, 64 MiB]` |
| `max_cell_bytes` | `MaxCellBytes` | `1 MiB` | `[1024, 64 MiB]` |
| `max_graph_reachable_depth` | `MaxGraphReachableDepth` | `64` | `[1, 4096]` |
| `max_graph_reachable_edges` | `MaxGraphReachableEdges` | `1000000` | `[1, 100000000]` |
| `max_graph_query_work` | `MaxGraphQueryWork` | `10000000` | `[1, 1000000000]` |
| `max_graph_property_indexes` | `MaxGraphPropertyIndexes` | `64` | `[1, 4096]` |
| `experimental_query_batch_timeout` | `ExperimentalQueryBatchTimeout` | `2s` | `[10ms, 5m]` |
