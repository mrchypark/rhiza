# Guarded BeforeAck and Async recovery

Use this only for a **new** managed v1alpha2 NoPVC embedded deployment in a
dedicated namespace. A permanent archive HEAD compare-and-swap seal and
writer admission checks replace physical shutdown **only on this path**.
A live, healthy source quorum can lose authority. Do not retrofit a legacy
cluster or use this to skip physical fencing elsewhere.

## Configuration

Install the [managed operator](../deploy/operator-managed) and its normal RBAC.
Use the matching operator image digest for `InitImage`. Its multi-call binary
provides `/usr/local/bin/rhiza-ha-init` for `prepare-identity`,
`await-bootstrap-plan` and `check-ready`; the application serves requests.
Start from the [NoPVC profile](../deploy/operator-managed/profile.nopvc.example.json).
Store `runtime.json` in an **immutable** Secret named `runtime` in the CR's
namespace. Replace all placeholders privately.
The HTTP VersityGW example is for isolated tests only; create the bucket first.
The storage backend must support conditional HEAD updates.

```json
{
  "InitImage": "<repository>@sha256:<digest>",
  "ProfileSecretName": "runtime",
  "PeerPort": 9090,
  "ApplicationProtocol": "rhiza-managed-request-append-only/v1",
  "EvidenceFormat": "rhiza-managed-request-append-only/v1",
  "WriterImage": "<application>@sha256:<digest>",
  "Service": "rhiza-sql",
  "Policy": {"failureGraceSeconds": 60, "cooldownSeconds": 600, "maxRecoveriesPerDay": 1},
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

### Optional archive format

For a new multi-voter cluster with a fresh storage prefix, choose the format
in the `Storage` object above before creating the immutable Secret:

- Omit both flags for the default uncompressed archive.
- Set `"objstore_archive_compression": true` for `s2-v1`.
- Set both `"objstore_archive_compression": true` and
  `"objstore_archive_inline": true` for `inline-s2-v1`. Inline alone is invalid.

Use matching operator, initializer and writer builds. Keep the same format
on restart and across guarded recovery: the target generation inherits
the source format. Neither changing the profile nor forking a generation
migrates an existing archive. The choice does not change the BeforeAck or
Async durability contract or the fencing requirements.

### Embedded writer

`WriterImage`, `Service` and `Policy` are top-level fields. Do not add
`EmbeddedRuntime`, `GuardOnly`, `SQLSecret` or a guard version. Use the same
application digest in `WriterImage` and the single container below. The app
owns client authentication; never use the admin bearer as a client credential.
Only `RHIZA_APP_MODE=managed` may be explicitly supplied among `RHIZA_`
variables. Leave guard and identity injection to the operator. An arbitrary
binary is not made safe by pinning it.

The app must also serve the authenticated nonce/HMAC `GET /recovery/probe`
on the readiness HTTP port (8080 below). Protect Pod traffic and restrict that route to the
operator: the probe sends the admin bearer over HTTP. The independent
Service must expose at least one TCP port targeting that port by number or name
`http` (and must not target `peer-quic`/`PeerPort`). A replacement uses the same app and its own cluster name, UID
and anchor. Traffic switches only after all replacement Pods are Ready
and authenticated probes confirm quorum and the applied, certified cut.
For automatic recovery, all original voters must first be Ready and pass
authenticated quorum checks. The operator records this on the Service
(`rhiza.mrchypark.dev/embedded-guard-armed`) and starts with no failure
clock. Never copy or edit this annotation. Missing probes at first startup
do not arm recovery. After arming, sustained probe failure can trigger
sealing; manual requests do not require prior arming.

### Async: explicit acceptance of lost acknowledgments

For a **new** Async deployment only, set `Storage.objstore_durability` to
`"async"` and `Policy.allowDataLoss` to `true` together. For BeforeAck,
omit `allowDataLoss` or set it to `false`. The operator derives the guard
version (`before-ack-v1` or `async-v1`) from durability.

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
`guardVersion: async-v1`, `durability: async`, and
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
          - name: app
            image: "<application>@sha256:<digest>"
            ports:
              - {name: http, containerPort: 8080, protocol: TCP}
              - {name: peer-quic, containerPort: 9090, protocol: UDP}
            readinessProbe:
              httpGet: {path: /readyz, port: 8080}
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

Apply [guarded-recovery-rbac.yaml](../deploy/operator/guarded-recovery-rbac.yaml) in
addition to the base roles. Adjust namespaces, ServiceAccount subjects and
the exact Service name. The operator gains namespace-wide RhizaCluster and
ConfigMap creation, ReplicaSet listing, named Service update, and
`serviceaccounts/token` creation for `rhiza-managed-host` (so it can mint
short-lived Pod-bound tokens for host access verification). The host gains
ConfigMap get, named Service get (to observe recovery annotations before
proposing replica scale), and cluster-wide `SelfSubjectReview` /
`SelfSubjectAccessReview` creation; the operator must already be able to create
`SelfSubjectAccessReview` requests. Before sealing, the operator checks pin and
handoff ConfigMap access, Service update, target status update, and (unless
`spec.podDisruptionBudget.enabled` is `false`) PodDisruptionBudget
creation/read; the staged host is reviewed via its Pod-bound token for access
to its exact anchor pin as well as target `RhizaCluster`, `RhizaCluster/status`,
`Pods`, `ReplicaSet`, and `Deployment` reads/updates.

Restrict Service edits like recovery commands. Protect CR status, workloads,
images, Secrets, anchor ConfigMaps and storage credentials. The controller
checks the original Deployment revision, one owned ReplicaSet, bootstrap
identities and guarded Pod templates. This cannot exclude out-of-band writers
with stolen credentials. Mixed writers, ambiguous history, unguarded apps and
PVC workloads are unsupported.

### Embedded writer boundary ([#453](https://github.com/mrchypark/rhiza/issues/453))

Since v0.38.0, an application can open `managedruntime.OpenAppFromEnvironment`
in managed mode and wrap its HTTP handler with
`managedruntime.WithGuardProbe(handler, app)`. Since v0.57.1,
`WithGuardProbe` also wires embedded pod-native `LiveBlueGreen` handoff
(`managedruntime.WithLiveHandoff`), enabling zero-downtime `LiveBlueGreen`
upgrades (`rhiza.mrchypark.dev/upgrade-strategy: LiveBlueGreen`) without a
separate gateway Pod (an external `serve-handoff-gateway` remains optional
when needed for large streaming uploads). Route **every** SQL writer,
including migrations, background jobs and restarted processes, through that
guarded runtime. Do not start a parallel direct database. The seal revokes
authority for new writes and linearizable reads; it does not kill processes,
prevent Kubernetes from creating Pods, fence external effects or turn local
reads into fresh reads. Keep the old deployment under the same controls.

The immutable ConfigMap pins the replacement's recovery anchor. It is **not**
the [external recovery coordinator](recovery-anchor.md) or its CAS record.
If your application uses that contract, preserve its evidence and
`PendingWrite`; recovery reserves `Transition`, not a new application write.
A missing external anchor is an error. Neither a pin nor a Service switch
resolves an unknown commit or authorizes replay of an external effect.

### Reproduce the checks

The [v0.39.1 Linux provider job](https://github.com/mrchypark/rhiza/actions/runs/49551849169/job/152584099724)
passed `TestEmbeddedGuardedGenerationTransition` for BeforeAck and Async on
Floci S3 and verified container cleanup. The current [provider runner](../scripts/test-embedded-object-providers.sh)
checks both modes on the S3 FFI shard. The test checks the restored ACK cut
for BeforeAck, direct rejection on each old voter and refusal to reopen the
sealed source. Without `RHIZA_EMBEDDED_GUARD_S3_ENDPOINT` the test skips;
a package pass alone is not evidence. This fixture simulates Kubernetes status.
From the repository root, exercise the live BeforeAck
fork and refusal to reopen the sealed source separately:

```sh
go test ./pkg/managedsql -run '^TestManagedBeforeAckForkLiveQuorums$' -count=1 -v
```

For full end-to-end Kubernetes verification on an isolated Kind cluster
(covering guarded `before-ack-v1`, `async-v1`, `LiveBlueGreen` cutover, and
retired workload/PDB cleanup), trigger the GitHub Actions workflow
[guard-quorum.yml](../.github/workflows/guard-quorum.yml) (which runs
[guard-quorum-kind.sh](../scripts/guard-quorum-kind.sh) on a GitHub-hosted
runner; direct local execution of `guard-quorum-kind.sh` exits with status 2):

```sh
gh workflow run guard-quorum.yml
# Optional focused modes:
# gh workflow run guard-quorum.yml -f bluegreen_only=true
# gh workflow run guard-quorum.yml -f rolling_only=true
```

Verify unchanged Service UID, replacement endpoints, restored SQL/KV data,
direct probe and write rejection on surviving source Pods, and retired
Deployment/PDB cleanup. This procedure does not establish physical node loss
or safe integration of an arbitrary application.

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
  traffic back to the sealed source. The generated `rhiza-dr-` target preserves
  `spec.automaticRecovery` and arms for subsequent recovery bounded by
  `Policy.cooldownSeconds` and `Policy.maxRecoveriesPerDay` (tracked in
  `status.recoveryHistory`).
- After Service cutover, the operator verifies cutover lineage and records
  `status.recoveryHistory` on the successor CR and `status.retired` on the
  retired predecessor CR. Once `spec.provisionalRetentionSeconds` elapses
  (default 48h; `0` disables automatic deletion) and the successor is armed
  with durable lineage history, the operator deletes the retired Deployment
  (and cleans up its managed `<deployment>-pdb` PodDisruptionBudget) while
  preserving S3 archives and the retired CR audit record.

## Resuming after a Service replacement

The source's `status.authority.transition` records the original `serviceUID`,
`operationID`, `expectedGeneration`, `targetAssignment`, and `targetClusterUID`
(plus optional scale/repair preemption or Async loss-consent metadata). The
controller rechecks the source and Service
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
