# SQL execution policy 7 compatibility boundary

## Binary commands: new clusters only

The SQL policy number is still 7. It does **not** distinguish the former
JSON batches from the current binary format. Do not reuse a cluster, WAL,
checkpoint, archive namespace or retry ledger from a JSON-batch installation.
Use the logical migration procedure below, not a rolling upgrade.

The [batch codec](../internal/types/sql_graph_batch.go) writes the five-byte
prefix `QBAT\x07` for SQL or `QGRB\x07` for ordinary Graph, then a zero
format byte, a one-byte command count (1–64), and self-delimiting items
separated by one zero byte. There is no trailing separator. The first item
byte is `0x11` for [SQL](../internal/types/sql_command.go) or `0x12` for
[Graph](../internal/types/graph_command.go). Old JSON arrays after the same
prefix, malformed items and trailing bytes are rejected, not replayed.
Managed Graph execution uses a separate `QGRX\x01` envelope.

[Typed values](../internal/types/sql_graph_value.go) distinguish text, raw
blob bytes and null. Numeric values carry a decimal lexeme, so `1` and
`1e0` remain distinct. A tagged SQL blob is decoded before item encoding.
The SQL request fingerprint hashes the domain-separated binary item with
its request ID cleared, not the JSON request or the entire batch. This is
replicated mutation framing, not the QueryBatch read protocol.

## Execution semantics

Graph query work accounting advances the execution policy to 7 after SQL
policies 5 and 6. Certified SQL uses `QBAT\x07`; ordinary Graph batches use
`QGRB\x07`. Policy-6-or-earlier graph envelopes and graph storage markers are
incompatible even when their queries happen to satisfy the new work limit.
Policy-7 graph materializations use a distinct storage marker, and checkpoint
roots for the default profile carry policy 7. A matching marker cannot prove
that the stored history uses the binary codec. There is no automatic migration or
old-history replay fallback; use a fresh cluster and logical export/import.
The graph work cap is 10,000,000 execution work units per operation; it is not
a parser CPU, wall-clock, or replica-slot bound. Resource exhaustion rolls back
the mutation without publishing stream events, records a durable
`MutationRejected` receipt (`resource_limit`), and advances `tip` idempotently
so exact replay after reopen does not wedge.
Durable SQL result retention advances the SQL policy to 6. The retained window
allows 256 MiB of encoded SQL result blobs plus a charged 256-byte envelope for
each of at most 64 SQL commands per slot. The deterministic charge ceiling is
`256 MiB + 256 * 64 * W`, where W is the stored retry window: 1.25 GiB at the
default 65,536 slots and 16.25 GiB at the 1,048,576-slot maximum. This charge is
not a physical SQLite or disk-space guarantee; existing 32 GiB checkpoint
limits and Local free-space preflight remain unchanged. The default peer
ALPN remains `rhiza-peer-v7`; managed profiles select their own ALPN.
[Peer requests and responses](../pkg/network/peer_codec.go) require magic
`0x52485a42`. Matching ALPN alone does not imply compatible history.

Certified reconfigurations whose freeze or terminal occupies a source-generation
leader-schedule slot are incompatible. Preserve the installation, WAL, ISR and
certificates; do not rewrite controls, truncate to the pre-freeze prefix, or
invent a schedule. Migrate verified committed application state (including
committed drain writes) into a fresh cluster with a separate lineage. This change
does not perform that migration automatically.

The SQL counter/default, TEMP, ROWID, PRAGMA, mutation-admission, result
working-set and durable-retention rules are incompatible execution-policy
changes. Policy 6 introduced the SQL rules and policy 7 fences them together
with graph work accounting. This is not an in-place upgrade. Certified SQL
uses `QBAT\x07`; policy-6 `QBAT\x06`, policy-5 `QBAT\x05`, policy-4
`QBAT\x04`, policy-3 `QBAT\x03`, policy-2 `QBAT\x02`, policy-1 `QBAT\x01`,
unversioned `QBAT\x00`,
unknown policy versions and raw SQL decisions cannot be applied by this binary.
Unsupported history is an error, not a rejected SQL receipt. Already-applied
slots are checked too. Do not rewrite stored decision bytes.

Existing unmarked or policy-1 through policy-6 SQLite materializations and
checkpoints are refused, even if TEMP was never knowingly used. The
`sql_execution_policy=7` metadata value identifies newly initialized state; it
is not a migration certificate. Do not manually insert it into old databases or
stamp old checkpoint descriptors. Mixed-version clusters and downgrades are
unsupported.

Replicated writes cannot create TEMP/TEMPORARY objects or use `temp` as a dotted
qualifier (including quoted spellings). This also reserves `temp.id` when `temp`
would otherwise be a table alias; use another alias. Persistent objects named
`temp`, ordinary string values, and SQLite's internal sort/group workspace remain
supported. Writer authorization also refuses resolved TEMP objects. Main-schema
ALTER operations retain their narrowly scoped internal catalog maintenance.

Policy 3 reserves the maximum actual SQLite ROWID (`9223372036854775807`).
Effective INSERT/UPDATE of that key rejects and rolls back the entire command,
including trigger writes and earlier statements. An implicit insert after
`9223372036854775806` also rejects. Maximum integers in ordinary columns or
WITHOUT ROWID keys remain supported. AUTOINCREMENT tables use the same restriction,
although SQLite already handles their exhaustion deterministically.

Persistent virtual tables (including every FTS5 storage mode), direct sequence or
statistics table mutations, and ANALYZE are unsupported by replicated writes.
Native preupdate hooks cannot cover those storage paths. Normal engine-managed
AUTOINCREMENT bookkeeping and narrowly scoped ALTER/DROP maintenance remain supported.
Old virtual-table materializations/checkpoints are refused before installation.

Policy-4 physical state must originate from guarded execution or its supported
checkpoint path. The marker does not validate arbitrary externally manufactured or
relabeled files. Logical imports must use the guarded SQL API. A preexisting maximum
application key needs an explicit application remapping decision, never automatic
rewriting. If a later SQL error ends the whole transaction, application fails without
a durable rejection receipt or tip advancement; it is not converted into success.

Policy 4 denies user PRAGMA evaluation inside replicated SQL, including table-valued sources in SELECT, INSERT, views, triggers and returned results. Ordinary tables and CTEs named `pragma_*` remain valid; this is an execution restriction, not an identifier ban. The read API retains PRAGMA access. Internal initialization and ROWID checks run outside the user statement scope. SQLite's internal ADD COLUMN constraint validation may run `quick_check` only for the exact main-schema target authorized by a single ALTER; this does not permit user PRAGMA queries.

The [materialization policy](../internal/sqlpolicy/policy.go) is a separate
durable profile: 7 for the default profile and 8, 9 or 10 for managed
profiles. It is not a command codec version. Never reuse old history or
physical namespaces.

For an existing installation:

1. Keep the old compatible binary, data directories, object namespace and
   recovery evidence. Quiesce writes and retain consistent backups.
2. Export the selected actual application state under the old binary. If voters
   disagree, reconcile their application state before choosing the export.
3. Initialize a distinct cluster with fresh directories, object namespace and
   peer identities. Review schema defaults and triggers for denied functions, TEMP dependencies and PRAGMA reads. Review previously stored node-local values; copying them does not repair their meaning.
4. Import explicit application keys and stored values through new SQL commands.
   Do not import old QLog history, `_rhiza_` receipts, applied slots or the old
   migration ledger. Use new import request IDs; old retry guarantees do not
   transfer. A physical checkpoint copy is not a logical migration.
5. Compare imported application data and validate reads/writes before switching
   traffic. Retain the old installation to resolve outstanding old outcomes.

Multi-voter `emptyDir`/no-PVC installations must resolve their recovery
configuration before step 5 switches traffic: a replaced Pod cannot reopen the
same voter identity, so passing read/write checks alone is not enough. See
[recovery and voter registration](recovery.md) for the supported enrollment and
replacement contract and the [Operator integration guide](embedded-operator.md)
for the automated emptyDir/no-PVC recovery path.

No migration or deployment is performed automatically by this change.

## Graph engine upgrade

The new-cluster requirement also covers major graph-engine upgrades (such as
early `latticedb-go v0.7.0` to `v0.9.0+`). Export actual application nodes,
relationships, and properties with the old compatible binary, then import
them with new graph request IDs into
the fresh cluster. Do not copy graph files, checkpoints, receipts, or replay
old graph decision history, and do not mix graph engine versions among peers.

Even if the graph engine's storage format does not change, query grammar and
resource accounting can: a previously rejected certified query can commit under
the new engine. Neither the graph batch prefix nor the binary item tag identifies
the graph engine version. Use logical import, not cross-version history
replay. This also applies
to earlier development builds carrying SQL policy 2. SQL policy metadata alone
is not proof of graph replay compatibility.

## WAL framing compatibility

The [WAL manifest](../pkg/qlog/manifest.go) uses `RHZAWAL3`, not `RHZAWAL2`.
The 53-byte entry header and its independent CRC32C checks do not identify
the inner codec. After `QDEC\x00`, a [decision record](../pkg/quepaxa/certificate_binary.go)
contains `QDR\x01`, two big-endian uint32 lengths (value, certificate),
the raw value and the `QCT\x01` binary certificate. There is no JSON fallback.
The [HA archive](../pkg/recovery/archive_codec.go) uses `RHZAHD3!` for
HEAD and `RHZAEXT2` for extents. Local archive format version 3 is a
separate [binding field](../internal/types/config.go).

Neither older 49-byte WALs nor previous 53-byte WALs with the old manifest
are supported. Preserve the old binary and data for the logical
migration above; never relabel a manifest or mix old and new records.

Only a physically incomplete final append under a current-format manifest can
be truncated automatically. A complete header must pass its checksum before a
short payload is repairable. Repairs are synced before startup succeeds;
checksum or format failures preserve the evidence and fail closed. This does
not distinguish an incomplete write from later physical deletion of identical
tail bytes, and does not provide automatic migration of previous WAL formats.
