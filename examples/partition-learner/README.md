# Managed partition learner

This example runs [one binary](main.go) as three managed voters and one
read-only learner. The learner never joins membership, votes, receives a
full WAL, or reads the object store. The voter selects partition `A` before
sending data. Both A and B contain the key `item` so that returning B's value
(`other`) instead of A's value or a missing key is an observable failure.

This is an **isolated functional fixture**, not a production server. The
learner's read and sync routes have no client authentication. Do not publish
them via an Ingress or expose either role to untrusted clients.

## Run on a disposable local Kubernetes namespace

Use a single Ready Docker-hosted Kubernetes node (Linux arm64 or amd64) with
containerd, `ctr`, in-node `kubectl`, and the matching Rhiza v1alpha2 CRDs
already installed. The host needs Go, Docker, `kubectl`, `jq`, and Mike Farah
`yq` v4. Choose a local cluster that enforces NetworkPolicy and permits
namespace creation and deletion, namespaced RBAC, and the test workloads.
Guarded recovery additionally requires the existing Kubernetes self-review
permissions described in the [guard guide](../../docs/guarded-before-ack-recovery.md#permissions-and-trust).

From the repository root, replace these three placeholders. The first command
after the exports checks the cluster identity, node, CRD fields and containerd;
it does not deploy anything or verify all recovery permissions.

```sh
export RHIZA_TEST_CONTEXT='<local Kubernetes context>'
export RHIZA_DOCKER_CONTEXT='<local Docker context>'
export RHIZA_NODE_CONTAINER='<Kubernetes node container>'
sh scripts/test-partition-learner.sh --preflight

# Each invocation uses a different empty namespace.
sh scripts/test-partition-learner.sh --run
sh scripts/test-partition-learner.sh --guard-run
sh scripts/test-partition-learner.sh --async-run
```

The [harness](../../scripts/test-partition-learner.sh) builds the local example,
imports it into the node, and deploys the pinned operator, a NoPVC cluster,
VersityGW, a test client and a learner. It creates temporary credentials, not
cloud resources. It does not install CRDs or cluster-wide RBAC. Look for
`phase=verified exit=0` and process exit 0. On exit the harness checks ownership
and removes the namespace and temporary image references. If cleanup fails,
use the printed namespace and image identifiers to investigate.

## Choose a source

| Option | Source on the voter | Readable view on the learner | Recovery |
| --- | --- | --- | --- |
| `--run` | [SQL](../../pkg/partition/source.go): one strong query on `read_items`, filtered by `partition_id COLLATE BINARY` | SQL rows and a key lookup over unique TEXT keys and BLOB values | Fixed source, no generation switch |
| `--guard-run` | [Native KV](native.go): partitioned put, failed and successful CAS, delete | `native_kv(partition_id, key, value, expires_at_unix_ms)` and a key lookup over the same data | One manual guarded recovery BeforeAck Service switch |
| `--async-run` | Native KV, as above | Same native projection | One automatic guarded recovery Async Service switch |

All modes expose the same learner routes. `api=sql` queries a local in-memory
projection, not the voter database. It does not reproduce source indexes,
collations, type affinity or rowids. `api=kv` looks up a key in that projection;
only the guarded fixtures use the native KV engine as their source. No mode
replicates Graph data.

For a custom SQL source use a trusted rowid table with a TEXT `partition_id`
column. For native KV, use [`partition.NativeKey`](../../pkg/partition/native.go)
for **every** put, CAS, delete and point read. Reserve the `rhiza:kv1:` key
namespace for this encoding. The 1,024-byte physical key budget includes
the encoded partition and separator. Ordinary existing KV keys are not
retrofitted into partitions.

## Read and refresh

- **Voters:** leave `PARTITION_URL` unset. Supply distinct Secret values for
  `PARTITION_TOKEN` (read `GET /partition`) and `FIXTURE_TOKEN` (write
  `POST /fixture?step=seed`, then `update`, then `delete`). The steps use fixed
  request IDs for a fresh test cluster; a failed response does not prove
  rollback. A reader cannot supply a partition or SQL through the snapshot URL.
- **Learner:** supply only the read token and `PARTITION_URL`, normally
  `http://voters:8080/partition`. Do not supply the fixture token, admin
  credential or archive credentials. Use authenticated HTTPS outside the
  isolated network: the response MAC and request nonce do not keep a bearer
  token secret over plaintext HTTP.
- **Native mode:** set `PARTITION_NATIVE=true` on both roles. For the guarded
  learner also supply the Service binding described below.

The listener uses port 8080. Learner `GET /readyz` indicates listener readiness,
not that data is available. After seeding, issue `POST /sync` for the initial
snapshot. Use `GET /read?mode=local&api=sql` or
`GET /read?mode=linearizable&api=kv`; both APIs support both modes.

| Step | Local before fresh read | Linearizable | Local after fresh read |
| --- | --- | --- | --- |
| Seed and sync | first | first | first |
| Update | first | second | second |
| Delete | second | missing | missing |

A local read does not contact the source. It may be stale until another sync
or strong read. A linearizable read obtains a fresh managed quorum snapshot
and fails if verification fails; it never falls back to cached data.

Native KV expiry is evaluated at the voter when the snapshot is taken. The
local view is **not** a running TTL timer. At an unchanged slot the learner
can accept deletion of expired rows only when its own clock also agrees;
other same-slot changes fail closed. Do not assume protection against arbitrary
clock skew or a wall-clock freshness guarantee. The fixture does not set TTLs.

## What the guarded test checks

`--guard-run` keeps `automaticRecovery: OFF`. With the original voters alive, it
requests one **manual** recovery using the original cluster UID in the
`rhiza.mrchypark.dev/recover-source-uid` annotation of the independent
`rhiza-sql` Service. This seals the disposable source irreversibly. It is not
a network fault, automatic failover, Async recovery or a chained DR test.

`--async-run` instead provisions a new Async cluster with explicit data-loss
consent. After the operator arms the Service, the fixture token authorizes
`POST /fixture?step=pause-probe` on each original voter. For 45 seconds that
process returns HTTP 503 instead of a successful recovery probe. The voters
retain quorum. No manual recovery annotation or network fault is required.
Never ship this fixture endpoint in a production application. Only the
certified prefix published before sealing is recoverable. A successful
restore of the seed does not guarantee that all Async ACKs survive.

The learner uses `http://rhiza-sql:8080/partition` with the original Service UID
in `PARTITION_SERVICE_UID` and original RhizaCluster UID in
`PARTITION_SOURCE_UID`. Obtain these from trusted provisioning. Its dedicated
service account gets only `get` on that named Service. A normal learner needs
no Kubernetes API token.

On refresh the [guard](../../pkg/partition/guard.go) checks the Service before
and after the fetch. Its UID, resource version and selection must stay stable
during that fetch. A replacement has a new cluster UID at generation zero,
with `rhiza.mrchypark.dev/recovery-source` identifying the original cluster.
The returned source identity must match. Once the learner observes this
replacement it rejects the old view even for local reads. It cannot detect a
switch through a local-only read. It will not follow a recreated Service,
a rollback or another replacement in the same learner instance.

The harness checks the new ready endpoints, the restored value through the
same learner, direct refusal of strong reads and a new write on the old
processes, and subsequent update and delete on the new voters.

## Transfer and size limits

Each refresh still reads the **complete selected partition** at the source.
The [wire delta](../../pkg/partition/delta.go) reuses unchanged row bytes
only when the serving endpoint retains the matching previous snapshot and the
delta is smaller. A restart, different voter without the base, source switch,
or incompatible view can require a full transfer. This is not a change feed
or a reduction in the cost of taking the source snapshot. The tiny example
does not guarantee that any particular refresh uses a delta.

RemoteSource offers `Accept-Encoding: x-rhiza-s2`. After selecting a full
snapshot or delta, the handler sends a single S2 block only for bodies of
at least 1 KiB when it saves more than 64 bytes. Otherwise it sends raw
bytes. The MAC covers the coding and transmitted body before decompression;
both wire and decoded bodies are limited to 16 MiB. The final snapshot
digest still covers the complete uncompressed snapshot.

The source query is bounded by engine row and byte budgets (at most 10,000
rows). The encoded snapshot must fit 16 MiB. Oversized snapshots fail rather
than being split across different quorum cuts. The learner does not persist
the projection across Pod replacement; refresh it again after startup.
