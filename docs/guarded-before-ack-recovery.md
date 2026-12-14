# Guarded BeforeAck and Async recovery

Use this only for a **new** managed v1alpha2 reference host or the opt-in
trusted embedded SQL host below, in a dedicated namespace without PVCs.
A permanent archive HEAD compare-and-swap seal and
writer admission checks replace physical shutdown **only on this path**.
A live, healthy source quorum can lose authority. Do not retrofit a legacy
cluster or use this to skip physical fencing elsewhere.

## Configuration

Install the [managed operator](../deploy/operator-managed) and its normal RBAC.
Pin the operator, init and writer images by digest. Use a trusted build with
the guard-aware `rhiza-ha-init` binary. Store the following as `runtime.json`
in an **immutable** Secret named `runtime`. Replace all placeholders privately.
The HTTP VersityGW example is for isolated tests only; create the bucket first.
The storage backend must support conditional HEAD updates.

```json
{
  "InitImage": "<repository>@sha256:<digest>",
  "ProfileSecretName": "runtime",
  "PeerPort": 9090,
  "ApplicationProtocol": "rhiza-managed-request-append-only/v1",
  "EvidenceFormat": "rhiza-managed-request-append-only/v1",
  "GuardOnly": {
    "Version": "before-ack-guard-v1",
    "WriterImage": "<repository>@sha256:<digest>",
    "Service": "rhiza-sql",
    "Policy": {"failureGraceSeconds": 60, "cooldownSeconds": 600, "maxRecoveriesPerDay": 1}
  },
  "Storage": {
    "enable_reconfiguration": true, "admin_token": "<random-token>",
    "objstore_provider": "s3", "objstore_endpoint": "versity:9000",
    "objstore_bucket": "<bucket>", "objstore_prefix": "<dedicated-root>",
    "objstore_region": "us-east-1", "objstore_insecure": true,
    "objstore_access_key": "<access>", "objstore_secret_key": "<secret>",
    "objstore_durability": "before-ack"
  }
}
```

### Trusted embedded Go or Rust SQL host (BeforeAck only)

Start from the SQL profile above. Add top-level `"EmbeddedRuntime": true`
and `"TrustedEmbeddedSQL": true` **inside** `GuardOnly`. Pin the reviewed
application digest as `GuardOnly.WriterImage` and use that exact image in the
source CR. The init digest is still the trusted operator build. The embedded
role is part of the immutable assignment identity: never convert an existing
deployment by changing its Secret or flags. Async, Graph profiles, PVCs,
additional containers, custom commands, args, env, mounts and volumes are
not supported. Leave the image entrypoint intact. Use this container in
the source example below:

```yaml
- name: sql
  image: "<application>@sha256:<digest>"
  ports: [{name: http, containerPort: 8080, protocol: TCP}]
  readinessProbe:
    httpGet: {path: /readyz, port: 8080}
    timeoutSeconds: 3
```

Open exactly one managed runtime for the process lifetime. Use only its
Host for application SQL. Mount the control handler **outside** the app's
router and authentication middleware on the Pod's private HTTP port 8080:

```go
rt, err := managedruntime.OpenFromEnvironment(ctx)
if err != nil { return err }
defer rt.Close() // drain app requests first; surface Close errors in production
app := newApplicationHandler(rt.Host())
server := &http.Server{Addr: ":8080", Handler: rt.GuardHandler(app)}
```

Alternatively, with `db, err := managedruntime.OpenAppFromEnvironment(ctx)`,
pass the original, unwrapped handle to `managedruntime.WithGuardHandler(db, app)`.
For Rust, build the SDK and native library from the same guarded revision.
Open once with `App::open_guarded_from_env()?` (or the corresponding
`ManagedDb` method). Use [this routing example](../sdk/rust/src/guard.rs)
on a blocking worker. Forward the original method, raw target including the
query, and **all** Authorization values without injecting credentials.
Reject invalid header encodings. Return the exact status and body, no-store,
JSON on success, 503 on SDK error. Never substitute a cached proof. Ordinary
FFI opens and direct mode are rejected in guarded Pods.

The [test app](../examples/managed-embedded-app/main.go) is unauthenticated
and for isolated fixtures only. Protect app routes independently. The wrapper
reserves `GET /recovery/probe` for the operator's bearer-authenticated,
nonce-bound, signed linearizable SQL read. Never log or proxy its credentials.
Keep Pod networking private. The app owns `GET /readyz`: check Host readiness
and your application dependencies. Do not report ready until serving.
The target requires every Pod Ready **and** every signed quorum/cut check.
Use a non-headless ClusterIP Service with one TCP port 8080 targeting
`http` or 8080, and the exact selector below.

The image is a trust boundary, not runtime attestation. Never expose alternate
writers, direct database access, repair or membership controls. Guarded
startup skips ordinary replacement. A container restart must retain its Pod
identity, bootstrap handoff and original assignment; the replacement cluster
also rechecks its immutable anchor pin. Missing/recreated Pods cannot
substitute for the original inventory. A seal rejects stale writes and
linearizable reads even on a live old quorum, not local reads, process
execution, external effects or previously issued I/O. Fence those separately.
Preserve pending writes, UNKNOWN outcomes and external anchor evidence;
neither traffic routing nor this probe satisfies a separate fencing contract.

For isolated CI qualification use `scripts/guard-recovery-ci.sh` with its
existing scope and cleanup requirements, `RHIZA_GUARD_EMBEDDED_SQL=true`,
`RHIZA_MANAGED_FIXTURE_CASE=internal` and `RHIZA_GUARD_WRITER_IMAGE` pinned
to the matching example build. This is a separate run from reference-host
qualification; do not infer a deployment pass from unit tests.

### Async: explicit acceptance of lost acknowledgments (reference host only)

For a **new** Async deployment only, make all three changes together in
the immutable profile above:

- `Storage.objstore_durability`: `"async"`
- `GuardOnly.Version`: `"async-guard-v1"`
- `GuardOnly.Policy.allowDataLoss`: `true`

Both manual and automatic Async recovery can discard acknowledged writes,
even when the original voters are healthy and still have quorum. An Async
ACK or confirmed receipt is **not** proof of remote publication. The cut is
exactly the certified prefix published at the winning HEAD seal, not the
rehearsal snapshot, the longest peer WAL or the last ACK. There is no
guaranteed bound on the discarded suffix. Account for missing receipts and
external effects before retrying work. Without this consent use BeforeAck
from genesis; do not change modes in place.

Source and replacement must use the same guard version and durability.
The operator sets `RHIZA_GENERATION_GUARD` from the profile on both. For
Async, the source's `status.authority.transition` records
`guardVersion: async-guard-v1`, `durability: async`, and
`acceptedUnpublishedTailLoss: true`. These fields record authorization,
not a measured loss count. An absent, empty or unverifiable source archive
cannot be promoted. Immutable voter membership and durability must match
before reservation and sealing.

### Guarded read cost

Linearizable SQL, KV and Graph reads wait for snapshot durability and a live
archive HEAD check after materialization. A slow HEAD can block responses
even with quorum; a sealed or unavailable HEAD prevents success. Concurrent
reads may share an observation only if they are ready before it starts.
The result is not a lease or a cache for later reads.

In CI, use the same runner for both revisions. On the reference revision,
include `pkg/node/guard_cost_test.go` and the `testing.TB` parameter change
to `managedAppendOnlyMembershipCores` in
`pkg/node/managed_append_only_membership_test.go`:

```sh
go test ./pkg/node -run '^$' -bench '^BenchmarkGuardedRead$' -benchmem -cpu 1,8 -count 5
```

`head-attrs/op` counts archive HEAD Attributes calls per read against an
in-memory bucket. The benchmark uses three WAL-backed voters and a published
seed snapshot; it does not measure cloud latency or publication throughput.

### Source and routing

Create the source with the exact `WriterImage` below. For Graph, change
**all three** protocol/evidence fields to
`rhiza-managed-request-graph-append-only/v1` and use a Graph-capable build.

```yaml
apiVersion: rhiza.mrchypark.dev/v1alpha2
kind: RhizaCluster
metadata:
  name: source
spec:
  logicalID: source
  genesisIntent: Create
  replicas: 3
  automaticRecovery: "A"
  applicationProtocol: rhiza-managed-request-append-only/v1
  runtimeProfileRef: {name: runtime, key: runtime.json}
  workload:
    podTemplate:
      spec:
        containers:
          - {name: sql, image: "<repository>@sha256:<digest>"}
```

Once the source is ready, create an independent ClusterIP Service named
`rhiza-sql`, port 8080, with exactly these selectors. Substitute the source
CR's actual `metadata.uid`, not its logical ID. Keep this Service and its UID.

```yaml
selector:
  rhiza.mrchypark.dev/cluster-uid: "<source-uid>"
  rhiza.mrchypark.dev/generation: "0"
```

## Permissions and trust

Apply [guard-only-rbac.yaml](../deploy/operator/guard-only-rbac.yaml) in
addition to the base roles. Adjust namespaces, ServiceAccount subjects and
the exact Service name. The operator gains namespace-wide RhizaCluster and
ConfigMap creation, ReplicaSet listing and named Service update. The host
gains ConfigMap get. Both accounts must already be able to create
`SelfSubjectAccessReview` requests. Before sealing, the operator checks pin
creation/read, Service update, target status update and PodDisruptionBudget
creation/read; the staged host checks read access to its exact anchor pin.

Restrict Service edits like recovery commands. Protect CR status, workloads,
images, Secrets, anchor ConfigMaps and storage credentials. The controller
checks the original Deployment revision, one owned ReplicaSet, bootstrap
identities and guarded Pod templates. This cannot exclude out-of-band writers
with stolen credentials. Mixed writers, ambiguous history, untrusted embedded runtimes,
PVC workloads and custom writer commands or environment are unsupported.

## Activation and failure handling

- Automatic modes `A` and `B` require sustained failure to verify quorum.
  Operator network isolation can trigger this even if voters still agree.
  Use `"OFF"` for manual-only operation. To request manual recovery, set the
  **Service** annotation `rhiza.mrchypark.dev/recover-source-uid` to the
  current source UID. This bypasses the incident timer, not safety checks.
  A healthy quorum sample during rehearsal resets the automatic grace period.
- Both paths stage a gated replacement and rehearse a nonempty read-only
  restore. The controller reserves the exact transition, permanently seals
  the source, then forks the latest sealed view into an isolated prefix under
  a new CR UID at generation zero. It verifies the fork and installs an
  immutable anchor pin before releasing the matching bootstrap plan.
- Every target voter must report ready, quorum, the selected durability and certified and
  applied tips at least at the restored cut. The controller rechecks the
  consumed anchor, binding and live reservation before updating the original
  Service selector with its resource version. Verify the new selector,
  application readback and rejection of direct stale writes; a selector
  change alone is not proof of recovery.
- A seal cannot be rolled back. Preserve the source, Service, reservation,
  target and pin on failure. Restore missing permissions or connectivity and
  let the same operation reconcile. Never clear the reservation or redirect
  traffic back to the sealed source. The generated `rhiza-dr-` target has
  automatic recovery disabled; this is not a chained failover mechanism.

## Resuming after a Service replacement

The source's `status.authority.transition` records the original `serviceUID`,
`manual` flag and exact target. The controller rechecks the source and Service
before reservation and again before sealing. These checks are not atomic
across Kubernetes objects and object storage. A concurrent change may leave a
reservation without a seal, or a sealed source awaiting cutover.

If the Service was lost **after sealing**, retain the original source and
target. Recreate the independent Service under the same name, with the exact
source selectors above, and explicitly set its
`rhiza.mrchypark.dev/recover-source-uid` annotation to the **source CR UID**.
The replacement can resume only the original, verified seal and reserved
target. It cannot initiate a seal for an existing reservation. If the source
is still unsealed, the target was replaced, or reservation evidence is
missing, stop and escalate. Do not synthesize status or remove the guard.
