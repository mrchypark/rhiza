# Rhiza

Rhiza is an embedded-first, leaderless Go database with SQL, Graph, KV, and
notification APIs. Any healthy voter can accept a write. QuePaxa records a
certified decision on a quorum before Rhiza acknowledges it, while local reads
remain available without a quorum. The HTTP server is an optional adapter over
the same Go API.

## Highlights

- One cgo-free runtime for SQLite, Graph, KV, and notifications.
- Fixed-membership, leaderless replication over QUIC.
- Local and linearizable read consistency.
- Idempotent mutations with bounded receipts and request-status lookup.
- Certified object-store archives and checkpoints.
- Non-voting object-store replicas and low-lag learners.
- Embedded Go API first; HTTP and the `rhiza` server binary are optional.

## Requirements and installation

> **v0.57.2 is for new clusters and fresh Local stores only.** Start with an
> empty data directory and a new archive prefix. Do not reuse an earlier
> release's WAL, shared archive, or Local backup archive. Mixed-version peers
> and rolling upgrades are not supported. Preserve the old installation and
> migrate logically using the old binaries to read the source.

SQL execution policy 7 adds graph query work accounting to policy 6's bounded
embedded mutation admission and durable SQL result retention; it requires a new
cluster for existing installations, including earlier policies.
The protected WAL framing also rejects all previous 49-byte WAL artifacts, including earlier development builds.
Old materializations, checkpoints, SQL history, and graph history are rejected; mixed-version
peers are unsupported. Follow the [logical migration procedure](docs/sql-execution-policy.md)
and preserve the old installation before changing binaries.

Rhiza requires Go 1.27.5 or newer. `GOTOOLCHAIN=auto` is expected. SQLite uses
[`ncruces/go-sqlite3`](https://github.com/ncruces/go-sqlite3), and Graph uses
[`latticedb-go`](https://github.com/mrchypark/latticedb-go), both without cgo.

```bash
go get github.com/mrchypark/rhiza
```

## Quick start

`Open` starts the embedded engine and its private peer endpoint. It does not
open a public HTTP listener.

For an embedded local-only database, set `Local: true`. Rhiza then creates no
peer transport or network listener, and uses the same durable WAL and SQL/KV/graph
engines. Do not set listener addresses, members, learner/reconfiguration options,
or peer tokens in this mode. Configure the existing `ObjStore*` fields for
continuous object-storage backup and restoration of a missing `DataDir` before
`Open` returns ready. Use `ObjectStoreDurabilityBeforeAck` when acknowledged
writes must survive total local loss; asynchronous backup has a loss window.
Local mode provides no peer replication. See [embedded object-storage backup](docs/embedded-object-storage.md)
for reconciliation, failure handling, and integration verification. For a
Kubernetes init-container handoff, see [Local init-container recovery](docs/local-init-container-recovery.md).
To switch between Local and fixed persistent HA, see [offline mode transitions](docs/offline-mode-transition.md).
Automatic GC preserves current state, retained committed snapshots, and live restore pins
while collecting unreachable eligible objects. The integrated provider suite
passed on S3, GCS, and Azure Floci emulators: each had 18 passes and two expected
skips. Emulator results do not establish production-cloud parity; the linked
verification notes identify the skipped tests and remaining gaps.
After final lease-margin hardening, all six GC tests and two strengthened
restore tests passed again on each provider, without skips.
`CheckpointInterval` defaults to 15 minutes and skips new periodic
checkpoints when state is unchanged. `CheckpointRetainCount` is an `int`; zero
selects 3 snapshots. `ObjStoreGCInterval` defaults to 1 hour for Local
backup GC, and environment configuration defaults GC grace to 24 hours. Direct Go
`ObjStoreGCGracePeriod` zero also selects 24 hours, including explicit environment
zero; positive values are preserved. Never
delete backup objects based only on age.
Non-Local HA checkpoint and archive managers are append-only and do not run
online GC or reclaim objects. Positive GC settings are accepted but do not
enable HA reclamation.

```go
db, err := rhiza.Open(ctx, rhiza.Config{
    NodeID:  "node-1",
    DataDir: "./rhiza-data",
})
if err != nil {
    return err
}
defer db.Close()

_, err = db.Execute(ctx, rhiza.ExecuteRequest{
    RequestID: "schema-1",
    SQL:       "CREATE TABLE tea (id INTEGER PRIMARY KEY, name TEXT)",
})
if err != nil {
    return err
}

_, err = db.Query(ctx, rhiza.QueryRequest{
    SQL:         "SELECT id, name FROM tea",
    Consistency: rhiza.ConsistencyLocal,
})
if err != nil {
    return err
}
```

SQL, Graph, KV, notification, stream, and request-status methods are available
directly on `DB`. Use `db.Handler()` or `db` itself as an `http.Handler` when
the HTTP adapter is needed. See [embedded lifecycle](docs/embedded-lifecycle.md)
for host-managed cancellation, shutdown, and close-error handling.
For opt-in failover across HTTP adapters exposed by embedded instances, see the
[HTTP service client](client/README.md). Direct embedded calls do not use it.

## Embedded Rust SDK

The [Rust SDK](sdk/rust/README.md) links Rhiza into your process through a C FFI;
it uses the embedded Go API without a public HTTP server. From this checkout:

```bash
cargo run --manifest-path sdk/rust/Cargo.toml --example embedded
```

Use `rhizadb = "0.57.2"` in your Cargo dependencies.
Native builds support macOS and Linux GNU and require Rust, Go 1.27.5+, and a C
compiler. The Rust bridge requires cgo; Go-only applications remain cgo-free.
Calls are synchronous. By default the embedded engine starts its private peer
endpoint; use `Config::local()` to disable peer networking. SQL, KV, Graph, stream, and request-status access are documented in
the SDK README.

## Operator and managed HA

Start with the [operator contract](deploy/operator/README.md) and choose the
[managed overlay](deploy/operator-managed/README.md) or [Helm chart](deploy/helm/rhiza-operator/).
The reference host runs `rhiza-ha-init serve-managed-sql`. For an application
that runs Rhiza in its own process, see the [managed Go example](examples/managed-embedded-app/)
and [embedding notes](docs/embedded-operator.md). See also the
[Korean operator guide](docs/operator-guide-ko.md) and [recovery boundaries](docs/recovery.md).

Set `spec.replicas` (3–64) at creation to seed the
initial membership. After bootstrap it is the desired size, not proof that
the voters have joined. For managed clusters choose one writer: scale the
`RhizaCluster` manually or target it with HPA or KEDA. Keep the operator
running to apply Host-approved steps; never scale the generated workload.
See the [replica-control guide](deploy/operator/README.md#replica-control).

Managed HA uses an append-only protocol (9 for SQL/KV, 10 for Graph) and
shared object storage. Without a PVC the operator creates a Deployment (which
requires a guard profile with `WriterImage`, `Service`, and `Policy`, plus an
immutable profile Secret); with `persistentVolume` (`applicationProtocol`
required) it creates a Managed PVC StatefulSet. See the [embedded PVC guide](docs/embedded-pvc-ha.md).
Pod loss alone never removes membership. Ordinary requests do not reserve a
Kubernetes CR per mutation. HA object data is append-only with no online
delete GC or reclamation. The NoPVC initializer does not enforce Recreate
rollouts or manage peer/client Services.
If quorum is lost, preserve pending/UNKNOWN evidence and restore the original
quorum. Both a NoPVC reference host and an embedded application configured for
[guarded recovery](docs/guarded-before-ack-recovery.md) (`managedruntime.WithGuardProbe`
in Go or `guard_probe` in Rust) can switch generations through the operator
(`BlueGreen`, `LiveBlueGreen`, or DR). Local single-writer backup/restore is a separate
[deployment contract](docs/local-init-container-recovery.md).

## Consistency and failure model

Local reads use the node's applied state. Linearizable reads obtain a
quorum read index and return `ErrQuorumUnavailable` when a quorum cannot be
reached; they never fall back to stale data.

With three voters, one failed voter preserves writes and linearizable reads.
Two failed voters preserve local reads only. `DB.Ready()` means local recovery
and startup catch-up completed; it is not a live quorum probe. Use an
inexpensive linearizable query when current quorum readiness matters.

All mutations require a unique `request_id`. Receipts are retained for a fixed
window of 65,536 consensus slots and each receipt carries `retry_through_slot`.
Within the window, retrying the same request with the same payload returns its
retained result without re-executing; reusing the ID with different intent
returns `ErrRequestConflict`.
After `ErrCommitUnknown` from the raw Go `Execute` API, call `ResolveExecute`
with the exact original request to look up its outcome without resubmitting.
A separately observed `tip <= retry_through_slot` does not authorize a retry:
the receipt can expire before a later `Execute` checks it. Do not resubmit if
you cannot establish that the receipt will still be retained at that check.
`RequestStatus` reports `unknown_or_expired` both after expiry and when no
request was submitted; this is not proof that the mutation had no effect.
Use a new `request_id` only for a genuinely new operation, not to resolve
an expired UNKNOWN. Managed callers must use
[exact-original recovery](docs/managed-internal-request-api.md), not resubmit
an uncertain operation.
Use the `RequestKind*`, `RequestState*`, and `MutationCommitted`/
`MutationRejected` constants instead of comparing wire strings directly.

## Data APIs

### SQL

Rhiza exposes SQLite's DDL, views, triggers, generated and STRICT tables,
partial and expression indexes, CTEs and recursive CTEs, joins, subqueries,
UPSERT, `RETURNING`, window functions, and JSON functions. Execution policy 7
reserves the maximum actual ROWID and excludes persistent virtual-table writes
(including FTS5); see [migration requirements](docs/sql-execution-policy.md).
Durable SQL result blobs are capped at 1 MiB per command and 256 MiB across the
retry window. When the aggregate pool is full, a result-returning command is
rolled back and retained as a `result_retention_full` receipt; later slots still
advance and expire old receipts normally. While such a rejection is retained
and less than 1 MiB of logical result capacity remains, each ready voter may
propose at most one maintenance read barrier per second. Voters prefer the
agreed proposer order but do not use exclusive ownership, so up to one attempt
per live voter per second may occur. The worker stops proposing once sufficient
capacity is logically available and never retries the rejected mutation. A
quorum is still required. These additional slots incur consensus and storage
cost and can shorten other receipts' wall-clock retention, but do not change
their 65,536-slot retention window. When no other work advances the log, up to
65,536 barriers can be needed: at one per second this is about 18 hours and
12 minutes, excluding quorum and execution delays. In managed mode, physical removal of expired
results occurs with the next application value. `DB.SQLRetentionBarriers()`
reports the local worker's last target and attempt, completion and error counts;
these are eventually updated and do not establish quorum availability.
For Local mode, an accepted maintenance barrier and any WAL reclamation it
triggers run until completion or database shutdown rather than inheriting the
worker's short admission deadline. A stalled storage operation can therefore
delay that one maintenance worker; foreground writes retain their own limits.

Replicated execution rejects explicit transaction control, attachment, and
known nondeterministic functions. Use `Execute` for one mutation,
`ExecuteReturning` for bounded mutation rows, `ExecuteReturningOne` when the
mutation must produce exactly one row, or a prepared `Statements` array for an
atomic multi-statement transaction. Generic `ExecuteReturningMap` helpers map
rows through a typed Go callback; `SQLRow` exposes read-only `Len`, `Columns`,
`Values`, `Value`, and `Named` accessors. SQL values are `nil`, `int64`,
`float64`, `string`, or `[]byte`, and replicated BLOB arguments retain their
Go type. A later statement can bind a value
from the exactly one row of an earlier `WantRows` statement through
`OutputRefs`, by a unique column name or index. Reference targets use plain `?`
parameters and must have a matching `null` entry in `Args`. Returned rows and
idempotency receipts are retained together, so retrying the same request ID
returns the original result without re-executing the mutation.

Each statement can require an exact result with `ExpectedRowsAffected` for a
non-row-returning statement or `ExpectedReturnedRows` for a `WantRows`
statement. A mismatch rolls back the whole transaction and returns a rejected
receipt with `MutationErrorCodePreconditionFailed`. Use these checks with
version predicates and database constraints to keep validation and mutation in
the same replicated transaction.

`DB.Migrate` applies named, contiguous migration versions starting at 1 through
the same replicated transaction path. Reapplying an identical migration list
is a no-op; changing an already-applied version or leaving a gap is an error.
Migration statements are SQL-only (no arguments, returned rows, or output references). The private
`_rhiza_migrations` ledger and each migration are committed atomically, and the
reserved `_rhiza_` namespace is inaccessible through public SQL APIs.

### Graph and Cypher

Rhiza uses `latticedb-go v0.19.0` and exposes its deliberately small,
case-sensitive Cypher subset. This is not full openCypher. Structural keywords
and built-in function names are case-sensitive.

Supported query building blocks follow the pinned engine grammar and include:

- `MATCH` with incoming, outgoing, or undirected fixed- and variable-length paths.
- Read-only `OPTIONAL MATCH`, correlated `EXISTS` / `NOT EXISTS` subqueries,
  and `UNION` / `UNION ALL`.
- `WHERE` with comparisons, `IN`, `STARTS WITH`, `ENDS WITH`, `CONTAINS`,
  `IS NULL`, `IS NOT NULL`, `AND`, `OR`, and `NOT`.
- `RETURN`, `WITH`, `DISTINCT`, scalar/arithmetic expressions, built-in functions,
  grouped `count`/`sum`/`avg`/`min`/`max`/`collect`, `ORDER BY`, `SKIP`, and `LIMIT`.
- Lists, maps, and backtick-quoted identifiers.
- Standalone `CREATE` of one node.
- `MERGE`, `MATCH ... SET`, `MATCH ... CREATE` for relationships, `REMOVE`,
  `DELETE`, and `DETACH DELETE`.
- `UNWIND` with supported query parts.
- Full-text `@@` predicates, subject to the engine's ranking restrictions.

`CALL`, comments, multiple statements, and user-defined
functions are not supported. Only the engine's known built-ins are callable; the
pinned engine currently has no clock, random, or external-I/O built-ins. This is
a version-pinned supported-language contract, not a determinism guarantee for
arbitrary Cypher or future engine extensions. A standalone relationship
creation such as `CREATE (:Person)-[:KNOWS]->(:Person)` is also unsupported;
create or match the nodes first, then use `MATCH ... CREATE`. Named parameters
accept JSON-compatible null, boolean, string, number, list, and map values.

The dependency grammar also includes vector-distance `<=>`, but Rhiza does not
currently configure LatticeDB vector mode or expose typed vector parameters, so
vector search is not part of Rhiza's supported Graph surface.
Rhiza does not expose the engine's structured EXPLAIN, SearchGraph, or
graph-constraint APIs.

Use `GraphQuery` or `POST /graph/query` for read-only `MATCH ... RETURN` and
`UNWIND ... RETURN` queries. Use `GraphExecute` or `POST /graph/execute` for
replicated mutations. Mutation statements are applied atomically with their
request receipt and optional stream events.

`GraphQueryRequest` accepts optional `RequireAppliedSlot`. The exact local
applied slot is checked inside the query's read transaction before Cypher runs;
a mismatch returns `ErrReadVersionMismatch`. Graph work, row, or byte limits
return `ErrGraphResourceLimit` without a partial result.

Graph reads and replicated mutations share a per-query execution-work ceiling
of `MaxGraphQueryWork` (10,000,000), in addition to row and logical-byte limits.
It does not bound parser CPU or wall-clock time. A replicated mutation that
exceeds the per-query execution work, row, or byte budget rolls back, publishes
no stream events, records a durable `MutationRejected` receipt with
`MutationErrorCodeResourceLimit` (`resource_limit`), and advances `tip`
idempotently so exact replay after reopen does not wedge. Configure matching
`LocalGraphNodePropertyIndexes` across replicas when mutations rely on indexed
lookups to stay under the execution budget.

The embedded `GraphReachable` API performs a bounded traversal on one immutable
local graph snapshot. `Direction` selects `outgoing` or `incoming`; an empty
value preserves outgoing traversal. Callers must provide depth, result,
scanned-edge, and encoded-byte limits. It reports `StartFound`, `AppliedSlot`,
and `ConsensusTip`, supports an optional `RequireAppliedSlot` precondition,
and orders results by distance then internal node ID. A limit failure returns
`ErrGraphResourceLimit` without partial nodes.

`POST /graph/reachable` exposes the same request. `GET /graph/reachable` accepts
the same JSON request body for transports that require GET; clients behind an
intermediary that discards GET bodies should use POST.

The exported `GraphReachableDirectionOutgoing` and
`GraphReachableDirectionIncoming` constants expose the public direction values,
and the exported `MaxGraphReachable*` and `MaxGraphQueryWork` variables expose
the library ceilings.

Declare lookup indexes with `Config.LocalGraphNodePropertyIndexes` on voters and
`ReplicaConfig.LocalGraphNodePropertyIndexes` on read replicas and learners.
These indexes are node-local derived state: they are not replicated, and Rhiza
reconciles them when the node or replica opens or installs a checkpoint. Index
labels and properties must be non-empty valid UTF-8.

For ordinary `cmd/rhiza` voters, set the same JSON array on **every voter**
before startup, including replacement voters. For example:

```sh
export RHIZA_LOCAL_GRAPH_NODE_PROPERTY_INDEXES='[{"label":"BenchmarkNode","property":"id"}]'
```

This is a node-local setting, not a switch to single-node mode. Unset means
no declarations. Use at most 64 entries before deduplication. An empty array
declares none; it does not drop existing indexes. Indexes do not enforce
uniqueness. They add build, storage and write maintenance costs. Different
index sets can change whether a replicated mutation fits its work budget.
This environment variable does not configure managed materialization or the
standalone learner and object-store roles.

For managed Graph (policy 10, `rhiza-managed-request-graph-append-only/v1`),
declare indexes at genesis in the immutable `runtime.json` Secret. Merge this
field into the existing `Storage` object:

```json
{"local_graph_node_property_indexes":[{"label":"BenchmarkNode","property":"id"}]}
```

Use the same declaration list, including order, on all voters, restarts and
guarded recovery replacements. The shared bootstrap and member digests bind the
list, not the native index files. Omission and `[]` keep the unindexed
profile unchanged. Changing an existing cluster's list in place is not
supported. Policy 9 rejects nonempty lists.

See the [three-voter point lookup comparison](docs/graph-index-performance.md)
for read throughput, write overhead and memory usage with and without an index.

The dependency owns the complete language contract. See the version-pinned
[`Supported Cypher Subset`](https://github.com/mrchypark/latticedb-go/blob/v0.19.0/docs/engine_conformance.md#supported-cypher-subset)
and [canonical EBNF grammar](https://github.com/mrchypark/latticedb-go/blob/v0.19.0/internal/engine/testdata/query_grammar.ebnf).

### Graph streams

`GraphChanges` reads the node-local semantic changefeed. Named graph streams
can be published atomically with a graph mutation, read by sequence, trimmed,
and tracked with replicated durable consumer offsets.

### KV and notifications

The KV API supports get, put, delete, compare-and-swap, and TTL. Notification
publication is replicated; subscriptions are bounded, live, at-most-once
streams. Slow subscribers may drop notifications, so use graph streams when a
durable cursor is required. See [notification integration](docs/notification-integration.md)
for reconciling missed hints, and
[cache expiry](docs/cache-expiry.md) for bounded application-owned SQL cleanup.

## Limits

- HTTP JSON bodies: 1 MiB.
- Canonically encoded consensus mutations: 128 KiB.
- SQL or Cypher text: 256 KiB.
- SQL/Cypher arguments: 999.
- Statements in one SQL transaction: 64.
- SQL query or `RETURNING` result rows: 10,000.
- SQL query result size: 16 MiB total; replicated `RETURNING` result size: 1
  MiB total. Each cell is limited to 1 MiB.
- Request IDs: 64 bytes.

An HTTP request below 1 MiB may still exceed the encoded consensus limit.
Embedded SQL callers can preflight the exact mutation with
`rhiza.ValidateExecuteRequest` and inspect `rhiza.MaxReplicatedMutationBytes`.

## HTTP adapter

The optional adapter exposes:

- SQL: `POST /sql/execute`, `/sql/execute-returning`,
  `/sql/execute-returning-one`, `/sql/transaction`, `/sql/query`.
- Graph: `POST /graph/execute`, `/graph/query`, `/graph/changes`, `POST`/`GET /graph/reachable`, `POST`/`GET /graph/shortest-path`.
- Graph streams: `POST /graph/streams/read`, `POST /graph/streams/offset`,
  `PUT /graph/streams/offset`, and `POST /graph/streams/trim`.
- KV: `POST /kv/put`, `/kv/get`, `/kv/delete`, `/kv/cas`.
- Notifications: `POST /notify/publish`, `GET /notify/subscribe`.
- Operations: `POST /request/status`, `GET /metrics/object-store`,
  `GET /replica/status`.
- Health: `GET /ready`, `GET /healthz`.

```bash
curl --fail-with-body http://127.0.0.1:8080/sql/query \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT 1","consistency":"local"}'
```

Errors use one JSON envelope: `{"code":"invalid_request","error":"..."}`.
Stable codes include `invalid_request`, `request_conflict`, `not_ready`,
`overloaded`, `durability_unavailable`, `commit_unknown`, and
`quorum_unavailable`. A `commit_unknown` response also carries `request_id`,
`slot`, and `retry_through_slot`. Unsupported methods return an `Allow` header.
Go clients can decode `rhiza.HTTPErrorResponse` and compare its code with the
`rhiza.HTTPErrorCode*` constants.
SQL BLOB parameters use `{"$rhiza_blob":"<base64>"}` in HTTP JSON; returned
BLOB values are base64 JSON strings.

Query endpoints accept `local` or `linearizable` consistency. Read replicas
serve the read routes but return HTTP 503 for mutations. The HTTP adapter has no
built-in client authentication and must not be exposed directly to an
untrusted network.

SQL, KV, and Graph reads share a per-instance admission limit: 64 concurrent
reads, including at most 8 waiting graph-stream reads. Saturation returns
`ErrOverloaded` (HTTP 503). `Config` and `ReplicaConfig` accept
`MaxConcurrentReads` and `MaxLongPollReads`; both zero use the defaults, while
an explicit total with zero long polls disables waiting stream reads. The CLI
exposes `RHIZA_MAX_CONCURRENT_READS` and `RHIZA_MAX_LONG_POLL_READS`.
HTTP reads retain their slot until the response write completes; embedded
calls release it on return. This bounds active reads, not total process memory
or results retained by callers. Request-status checks and SSE use their
existing paths separately.

## Non-voting read replicas

For managed HA, see the [partition learner example](examples/partition-learner/README.md)
for SQL projections, native KV partitions, incremental transfers and a
BeforeAck guarded recovery Service cutover. This is a separate, non-voting read
model, not a full database replica.

Read replicas serve the SQL, Graph, KV, graph-stream, request-status, and HTTP
read APIs, but never propose, vote, acknowledge decisions, or count toward
a quorum. On a direct, fixed-membership `OpenLearner`, SQL queries, KV gets,
and Graph queries can request `linearizable` through Go or HTTP. The learner
must establish a fresh voter quorum and apply through the resulting read
index before serving the read. A single reachable voter in a three-voter
cluster, an up-to-date archive, or a previously successful read is insufficient.
There is no fallback to a local read on quorum loss.

Object-store replicas and `OpenLearnerWithHistory` still reject linearizable
reads with `ErrQuorumUnavailable` (HTTP 503). Explicit `local` reads on ready
replicas can continue without quorum and may be stale. `Status().LagSlots`
(HTTP `lag_slots`) reflects the last observed source tip, not a freshness proof.

| Mode | Source | Tradeoff |
| --- | --- | --- |
| `object-store` | Certified checkpoints and archives | Best for broad fan-out; adds object-store polling latency and requests. |
| `learner` | Voter decision streams, then object storage | Lower lag; adds one read stream per polling learner. |

```go
replica, err := rhiza.OpenReadReplica(ctx, rhiza.ReplicaConfig{
    ClusterID:        "prod",
    ReplicaID:        "read-1",
    DataDir:          "./read-1",
    Members:          []rhiza.ReplicaMember{{ID: "n1"}},
    ObjStoreProvider: rhiza.ObjectStoreProviderS3,
    ObjStoreEndpoint: "s3.amazonaws.com",
    ObjStoreBucket:   "rhiza",
})
```

`OpenReadReplica` requires shared object storage for cold start and recovery.
`OpenLearner` syncs from pinned voters over peer RPC without object storage by
default when no `ObjStore*` fields are set; set `EnableObjectStore: true` (or
provide `ObjStore*` fields) to enable object-storage checkpoint/archive sync.
Learners authenticate the read-only `Sync` RPC with the voter `AdminToken`,
but must not receive voter peer tokens. Build token-free pinned peer
identities with `rhiza.NewReplicaMember(clusterID, voter)`.

`GET /replica/status` reports the mode, applied slot, observed source tip, lag,
source, last sync time, and last error. Replica `Ready` means local recovery
completed, not that the copy is current.

After a successful certified recovery, an unchanged archive head with no local
apply gap requires only one metadata check per sync. New heads and restarts
still use recovery pins and certificate validation. A running replica reuses
its pin owner across successful recovery passes, so idle polling does not
create a new pin object each time.

`/metrics/object-store` exposes logical bucket calls separately from actual
`http_requests`, `http_failures`, and HTTP method counters. Legacy `s3_http_*`
fields remain aliases. HTTP counts include SDK attempts, not a provider billing
estimate; `sdk_retries` currently recognizes the AWS retry header only.

## Storage, durability, and recovery

The certified QLog is the source of truth. SQLite and LatticeDB are rebuildable
materialized state. Startup replays missing decisions; unreadable local state is
quarantined and rebuilt. Checkpoints capture both engines at the same applied
slot and restore them together.

Multi-voter recovery preserves each voter's original WAL identity. A lost WAL
cannot safely rejoin under the same voter ID just by replaying an archive.
See [recovery and voter registration](docs/recovery.md) for the supported failure
model, required offline upgrade enrollment, and the contract for a recovery
Operator.

Single-voter deployments may use local filesystem storage. Multi-voter
clusters require shared S3-compatible, GCS, or Azure Blob storage. Read
replicas must reach the same published namespace; their filesystem provider is
useful only when that directory is shared or mounted. For raw deployments,
object-store durability modes are:

- `async`: acknowledge after quorum certification and publish in the
  background.
- `before-ack`: wait for durable object-store publication before acknowledging.

Managed PVC profiles default to `before-ack` and also accept `async`; NoPVC
managed profiles require explicit `objstore_durability` (`before-ack` or
`async`). With Async,
an acknowledged write may be missing from the published archive. Selecting
durability alone does not enable generation recovery.
S3 endpoints use `host[:port]` without a URL scheme. TLS is used unless
the insecure option is explicitly enabled for a local-compatible store.
GCS uses service-account JSON. Azure supports its standard credentials and
custom endpoint, but GCS endpoint overrides and insecure GCS/Azure transports
are rejected rather than ignored.

### Optional HA archive compression

For a **new direct HA cluster** with multiple voters and shared object
storage, set `RHIZA_OBJSTORE_ARCHIVE_COMPRESSION=true` or
`cfg.ObjStoreArchiveCompression = true` in Go on every voter before first
startup. Start with empty data directories and a fresh archive prefix. The
setting defaults to off and is fixed at registration. Keep it on restarts.
Both durability modes are supported. Direct reconfiguration, consensus learner admission and
promotion are supported when every voter and learner uses the same archive
format and a matching decoder. Bootstrap Members are immutable; changing the
codec, adopting an existing namespace, Local or single-voter use, and
standalone prepared startup are unsupported.

For a **new managed multi-voter HA cluster**, set
`Storage.objstore_archive_compression` to `true` in the immutable runtime
profile before bootstrap. This selects `s2-v1` for managed append-only
startup. [Guarded recovery](docs/guarded-before-ack-recovery.md) preserves
the registered format across generation seal and fork. This is not a
migration path for existing archives.

Read-only OpenLearner and OpenReadReplica readers automatically decode s2-v1
and inline-s2-v1 archives when built with a matching decoder. They take no
producer flag and do not publish archives or checkpoints, although they still
create scoped recovery-pin metadata. They do not gain publication, promotion,
or reconfiguration support.

Rhiza uses S2 only when it saves space. This can reduce stored and transferred
bytes, not the number of object requests. Readers verify the SHA-256 hash of
the stored block before decompression, then validate the original extent.
Older readers without S2 support cannot recover compressed blocks.

### Optional inline HA archive tail

To select `inline-s2-v1` instead of ordinary `s2-v1`, set **both** options
on every voter before creating a new cluster:

```sh
export RHIZA_OBJSTORE_ARCHIVE_COMPRESSION=true
export RHIZA_OBJSTORE_ARCHIVE_INLINE=true
```

In Go, set both `cfg.ObjStoreArchiveCompression = true` and
`cfg.ObjStoreArchiveInline = true`. Inline defaults to off and never enables
compression implicitly. For managed HA, set both
`Storage.objstore_archive_compression` and `Storage.objstore_archive_inline`
to `true` in the runtime profile. The same new multi-voter HA restrictions
apply, and storage must support conditional writes. Direct reconfiguration,
consensus learner admission and promotion are supported with matching
settings on every voter and learner. Read-only
OpenLearner and OpenReadReplica readers consume inline-s2-v1 archives with a
matching decoder without publishing archives or checkpoints. Keep both
settings on restart. Existing clusters, including S2 clusters, cannot switch
formats. Do not mix or roll back to older binaries: even S2-only readers
cannot decode the inline HEAD.

HEAD can hold a fresh encoded tail of up to 4 KiB, but the target for merging
updates in HEAD is 1 KiB. Above that target, if each encoded input is at most
1 KiB and merging saves bytes, Rhiza spills both together as one immutable
block in the new publication generation. Otherwise it spills the previous
tail byte-for-byte in that generation and stores the new extent separately,
inline if eligible. Inlining can avoid block requests at the cost of larger
HEAD transfers. Neither durability mode changes its acknowledgement contract.

## Server binary and deployment

`go run ./cmd/rhiza` starts the optional HTTP server. `RHIZA_ROLE` selects the
runtime:

- `voter` (default): voting read/write node.
- `object-store`: non-voting object-store replica.
- `learner`: non-voting peer-first learner.

Common settings are:

| Variable | Default | Purpose |
| --- | --- | --- |
| `RHIZA_ROLE` | `voter` | `voter`, `object-store`, or `learner` |
| `RHIZA_CLUSTER_ID` | `cluster-a` | Stable cluster identity |
| `RHIZA_NODE_ID` | `node-1` | Unique voter or replica identity |
| `RHIZA_DATA_DIR` | `./rhiza-data` | Durable local state |
| `RHIZA_BIND_ADDR` | `127.0.0.1:8080` | HTTP listen address |
| `RHIZA_PEER_ADDR` | `127.0.0.1:9090` | Voter QUIC listen address |
| `RHIZA_CLUSTER_MEMBERS` | empty | JSON fixed voter membership; each member carries `node_id`, `url`, `peer_url`, and a base64 Ed25519 `public_key` |
| `RHIZA_PEER_TOKEN` | empty | This process's private peer identity secret |
| `RHIZA_PEER_TOKENS` | empty | JSON node-ID to peer token map for StatefulSets where one Pod template cannot mount a per-replica Secret; conflicts with `RHIZA_PEER_TOKEN` |
| `RHIZA_REPLICA_MEMBERS` | empty | Learner JSON pinned voter identities |
| `RHIZA_REPLICA_SYNC_INTERVAL` | `0s` | Replica polling interval; zero selects the engine default |
| `RHIZA_ADMIN_TOKEN` | empty | Learner-to-voter sync credential |
| `RHIZA_OBJSTORE_PROVIDER` | empty | `filesystem`, `s3` (`-tags s3`), `gcs` (`-tags gcs`), or `azure` (`-tags azure`) |
| `RHIZA_OBJSTORE_DIR` | empty | Filesystem provider directory |
| `RHIZA_OBJSTORE_BATCH_DELAY` | HA: unset; Local: `2ms` | Archive batching delay. If set, must be positive and at most `1s`. |

In HA, the write batcher dispatches idle SQL, KV, and Graph writes immediately
and groups requests that are already queued. The archive also starts without
a batching timer by default. Set `RHIZA_OBJSTORE_BATCH_DELAY=2ms` to restore
the previous environment default. This gives more writes a chance to share
an archive publication but can delay acknowledgement in `BeforeAck` mode.
These settings do not guarantee response times.

`BeforeAck` still waits for durable archive publication before reporting success.
With `Async`, losing all replicas and their local data can still erase
acknowledged writes that have not yet reached the archive.

Cloud credentials and tuning use the remaining `RHIZA_OBJSTORE_*` variables.
`RHIZA_FILESYSTEM_DIR` remains an alias for `RHIZA_OBJSTORE_DIR`; conflicting
values are rejected. Invalid boolean and duration values fail startup instead
of silently changing behavior.

```bash
docker build -t rhiza:dev .
docker run --rm --name rhiza -p 8080:8080 \
  -e RHIZA_BIND_ADDR=0.0.0.0:8080 \
  -v rhiza-data:/data \
  rhiza:dev
```

In the [managed HA integration](deploy/operator/README.md), the reference host's
background loop uses a surviving QuePaxa quorum for certified replacement with
a fresh voter identity; the operator reconciles initialization. Normal HA does
not require a separate fencer or external lease service. Without quorum,
writes and linearizable reads fail; local reads remain available on ready
nodes. Restore the original quorum or use a separately verified DR procedure.
Both a **NoPVC reference-host deployment** and an **embedded application**
configured for [guarded recovery](docs/guarded-before-ack-recovery.md)
(`managedruntime.WithGuardProbe` in Go or `guard_probe` in Rust) can use the
operator's manual or automatic generation switch (and `LiveBlueGreen` cutover).
Automatic attempts default to OFF.
The guard seals the source archive before switching to a verified replacement.
Operator isolation can trigger automatic recovery even with a healthy source
quorum. Guarded Async requires explicit loss consent and can discard acknowledged
writes. This mechanism is not available to PVC workloads;
Pod deletion alone is not proof of fencing.

For smaller Go binaries (partition learners via `pkg/partitionclient` and
opt-in `-tags s3,gcs,azure` cloud-provider builds), see
[lightweight builds](docs/lightweight-builds.md).

Raw server and replica examples live under [`deploy/k8s`](deploy/k8s), including
three-peer SQL and Graph qualification manifests. They are not the managed
CR installation. The [managed bootstrap CI](.github/workflows/ha-managed-bootstrap.yml)
qualifies that path separately. The [legacy recovery chaos](e2e/chaos/README.md)
records are not current installation or recovery procedures.

## Peer security

Peer traffic uses QUIC over UDP with TLS 1.3, pinned identities, bounded frames,
and per-voter peer identities. Membership publishes only each voter's Ed25519
public key; the matching private token stays in that process's own
`RHIZA_PEER_TOKEN` or `RHIZA_PEER_TOKENS` entry and is never replicated into
membership, checkpoints, or archives. The admin token must differ from every
voter peer token. Learners receive only the admin token and pinned voter public
keys.

This is server authentication and token authorization, not peer mTLS. Keep peer
UDP and the unauthenticated HTTP adapter on private networks, restrict them with
firewalls or Kubernetes NetworkPolicy, and add authentication or mTLS at the
deployment boundary when private-network trust is insufficient.

## Development and qualification

```bash
go test -tags s3,gcs,azure ./...
go test -race -tags s3,gcs,azure ./...
go vet -tags s3,gcs,azure ./...
go build -tags s3,gcs,azure ./cmd/rhiza
```

For local Kubernetes qualification, preload `rhiza-e2e:dev`, apply one of the
three-peer manifests under `deploy/k8s`, and run the matching tests under
[`e2e`](e2e). Chaos Mesh scenarios live in [`e2e/chaos`](e2e/chaos).

Benchmark instructions and durable result artifacts live under
[`benchmarks`](benchmarks). Performance claims belong with the exact code,
environment, and raw measurements that produced them rather than in this
README. The last archived LatticeDB v0.2.1 qualification is attached in
[`2026-09-01-latticedb-0.2.1-current`](benchmarks/results/2026-09-01-latticedb-0.2.1-current/REPORT.md).
The same-host reproduction of Hiqlite's official three-node benchmark and its
comparison boundaries are in
[`2026-09-01-hiqlite-local-comparison`](benchmarks/results/2026-09-01-hiqlite-local-comparison/REPORT.md).

## License

[MIT](LICENSE)

For applications embedding Rhiza, see the [Korean operator and HA introduction](docs/embedded-operator.md).
