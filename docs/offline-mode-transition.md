# Offline transition between Local and persistent HA

Use this embedded Go API for a planned outage, not for failover or disaster
recovery. It moves a **nonempty** database to the opposite mode. It does not
fence writers or change the mode of an existing data directory.

- Local → HA requires a new fixed roster of at least three persistent,
  disk-only voters. An object-store-backed HA target is not supported.
- HA → Local requires **all** fixed voters, not a quorum or an archive.
  Use `CloseForTransition` for open, ready handles in one process, or the
  [distributed Job procedure](#distributed-transfer-with-a-kubernetes-job)
  for separate eligible Pods. For opted-in workloads use the
  [mode controller](#automatic-planned-workload-transition).
  Use one Local source in the other direction.
- Do not use learners, reconfiguration, managed startup, or prepared recovery.
  Reserve separate trusted paths for sources, export, targets and backups.
  Prevent concurrent access and automatic restarts. The checkpoint contains
  application data; checksums detect corruption, not a malicious replacement.

## Close and export

Stop incoming traffic and background jobs, drain requests and let all voters
catch up. Use a live context. Call `CloseForTransition` **instead of** ordinary
`Close`. The export path must not exist; its parent must already exist and be
private. For a Local source, including one with asynchronous backup:

```go
if err := rhiza.CloseForTransition(ctx, "/private/transfer/to-ha", localDB); err != nil {
    return err
}
```

Shutdown checks for unresolved slots and requires the same final slot and
decision-prefix hash on every voter. It captures SQL, KV, graph and retained
receipts at that slot, not just the last periodic backup. If export fails,
do not import anything, even if the path exists. Preflight can leave handles
open; once shutdown begins it closes the supplied handles even on cancellation.
Check the source state before deciding how to proceed.

## Install a new HA roster

The example uses `github.com/mrchypark/rhiza` and
`github.com/mrchypark/rhiza/pkg/node`. Provide three distinct fresh data
directories, reachable UDP peer addresses in host:port form and private,
independent peer tokens from your secret store. Never derive tokens from IDs.

```go
func installHA(ctx context.Context, dirs, addrs, tokens [3]string) ([]rhiza.Config, error) {
    ids := make([]rhiza.NodeID, 3)
    for i, dir := range dirs {
        id, err := node.PreparePersistentVoter(dir)
        if err != nil {
            return nil, err
        }
        ids[i] = id
    }
    cluster, err := node.PersistentClusterID(ids)
    if err != nil {
        return nil, err
    }
    members := make([]rhiza.Member, 3)
    for i, id := range ids {
        members[i] = rhiza.Member{
            ID: id, WALIdentity: string(id), PeerURL: "quic://" + addrs[i],
            PublicKey: rhiza.PeerPublicKey(cluster, string(id), tokens[i]),
        }
    }
    configs := make([]rhiza.Config, 3)
    for i, id := range ids {
        configs[i] = rhiza.Config{
            ClusterID: cluster, NodeID: string(id), DataDir: dirs[i],
            Members: members, PeerAddr: addrs[i], PeerToken: tokens[i],
        }
    }
    if err := rhiza.RestoreModeCheckpoint(ctx, "/private/transfer/to-ha", configs...); err != nil {
        return nil, err
    }
    return configs, nil
}
```

Only after the whole install succeeds, persist the configurations securely
and call `rhiza.Open(ctx, cfg)` for each voter. Start all voters before waiting
for them to become ready. Keep the same identities and configurations on
restart; do not prepare those directories again.

## Return to Local

Drain the HA application again. Here `voters` contains every live voter in
the same process. Use a new export path and a nonexistent Local data directory
with an existing parent. Leave all object-store settings unset during restore.
Only at **Open** may you enable Local backup, using a fresh empty destination.

```go
func returnToLocal(ctx context.Context, voters []*rhiza.DB) (*rhiza.DB, error) {
    const export = "/private/transfer/to-local"
    if err := rhiza.CloseForTransition(ctx, export, voters...); err != nil {
        return nil, err
    }
    cfg := rhiza.Config{Local: true, NodeID: "new-local", DataDir: "/private/new/data"}
    if err := rhiza.RestoreModeCheckpoint(ctx, export, cfg); err != nil {
        return nil, err
    }
    cfg.ObjStoreProvider = "filesystem"
    cfg.ObjStoreDir = "/private/new/empty-backup"
    cfg.ObjStoreDurability = rhiza.ObjectStoreDurabilityBeforeAck
    return rhiza.Open(ctx, cfg)
}
```

## Distributed transfer with a Kubernetes Job

Use this path when the handles live in different processes. It requires
application integration on both sides. The one-shot `transition` subcommand
verifies a planned stop; it does **not** stop Pods, fence writers, prevent
recreation, or perform the import. It is not a command for the normal
managed operator reconciliation loop.

### Decide whether the source qualifies

Use trusted, ownerless, single-container source Pods already configured
with `restartPolicy: Never`. No init, ephemeral or sidecar containers, per-container
restart overrides or restart rules are allowed. Retain each original Pod
object in the same namespace. The Job requires the planned name and UID,
no deletion in progress, phase `Succeeded`, zero restarts, no prior state,
and a matching container terminated with reason `Completed`, signal 0 and
exit code 0.

Deployment, StatefulSet, Job and managed-controller **source** Pods do not
qualify **for this Job**. For opted-in Deployment and StatefulSet sources,
use the [separate mode controller](#automatic-planned-workload-transition).
Do not strip owner references, recreate a Pod to manufacture exit
evidence, or treat a deletion response as termination. Block all external
relaunch paths, including GitOps and manual restarts, before draining.
Ensure all writers and outstanding storage work are accounted for. If you
cannot prove this, **do not proceed**. Keep the original disks offline and
available; a transfer bucket is not an independent backup.

### Prepare the transfer store and access

Pre-create a private bucket or container. Use a fresh, unpredictable operation
ID for each export, including the reverse direction (for example,
`op=move-$(openssl rand -hex 16)`). IDs must match
`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$`. Reserve the empty prefix
`transitions/<operation>/`; never recycle an ID, delete partial evidence to
retry, or share the prefix with an archive. Provide private writable temporary
space for a full checkpoint on each source, each target and the transition
Job. The Job downloads the first planned source's complete checkpoint.

Inject the following environment variables separately for each role via
Secrets. All roles must resolve the same store for a given operation.
These are transfer settings, not the database's `ObjStore*` configuration.

- Set `RHIZA_TRANSITION_BUCKET` and `RHIZA_TRANSITION_PROVIDER`.
- `s3` (default): `RHIZA_TRANSITION_ENDPOINT` is a scheme and host with
  optional port, no path or trailing slash. Use HTTPS outside isolated tests.
  Set `RHIZA_TRANSITION_ACCESS_KEY`, `RHIZA_TRANSITION_SECRET_KEY` and,
  if needed, `RHIZA_TRANSITION_REGION` (default `us-east-1`).
- `gcs`: set `RHIZA_TRANSITION_SERVICE_ACCOUNT` to service account JSON.
- `azure`: both `RHIZA_TRANSITION_AZURE_STORAGE_ACCOUNT` and
  `RHIZA_TRANSITION_AZURE_CONNECTION_STRING` are required. The bucket
  variable names the container. Filesystem is not a transfer provider.

Enforce these object permissions relative to the operation prefix. The
library uses conditional creation, but checksums and conditional writes
cannot protect against a principal allowed to replace or delete evidence.

| Principal | Read | Create only |
| --- | --- | --- |
| Each source | No transfer payload required | Its own `<podUID>/checkpoint/{sqlite,graph-data,manifest}` and `<podUID>/receipt.json` |
| Transition Job | Every expected `<podUID>/receipt.json` and `<podUID>/checkpoint/manifest`, plus the first planned source's `<podUID>/checkpoint/sqlite` and `<podUID>/checkpoint/graph-data` | `ready` only |
| Each target | `ready` and the selected source's three checkpoint files | Nothing |

Deny overwrites and deletes. Only the Job may write `ready`; it must not
write receipts. If the available credentials cannot enforce this separation,
do not use them for a production transfer. Protect the plan, credentials,
Pod creation privileges and Job image as part of the trust boundary.

Generate a fresh Ed25519 key pair in a trusted environment. Inject
`RHIZA_TRANSITION_VERIFY_KEY` (base64 SPKI DER) into all participants via
trusted configuration independent of the transfer store. Only the Job
receives `RHIZA_TRANSITION_SIGNING_KEY` (base64 PKCS#8 DER) via a separate
Secret. For example, with a private working directory and OpenSSL:

```sh
umask 077
openssl genpkey -algorithm ED25519 -out signer.pem
openssl pkcs8 -topk8 -nocrypt -in signer.pem -outform DER -out signer.der
openssl pkey -in signer.pem -pubout -outform DER -out verify.der
openssl base64 -A -in signer.der -out RHIZA_TRANSITION_SIGNING_KEY
openssl base64 -A -in verify.der -out RHIZA_TRANSITION_VERIFY_KEY
```

Include the verification variable in each role's settings Secret. Keep
private key files out of source control and logs; remove these temporary
files after secure provisioning. A signed approval is not a writer fence.

### Publish and verify the source

Record the trusted **source** cluster ID, mode and complete expected roster
before shutdown. Match each configured node ID to its actual Pod name and
UID. Pass `POD_UID` to the application from the downward API
(`valueFrom.fieldRef.fieldPath: metadata.uid`). Stop traffic and background
work, drain requests and let all voters converge. Coordinate this call
instead of ordinary `Close` on each live, ready source:

```go
if err := rhiza.PublishTransition(ctx, db, operation, os.Getenv("POD_UID")); err != nil {
    return fmt.Errorf("publish stopped voter: %w", err)
}
```

Return process exit 0 only after successful publication and clean shutdown;
propagate errors to a nonzero exit. Each voter publishes its checkpoint
before its receipt. A receipt alone is insufficient. Keep every source
offline throughout the rest of the procedure.

Create a private `plan.json` using the recorded identities. This Local example
has illustrative values only. For HA use `"local": false` and include
**every** fixed voter (at least three), not just a quorum or surviving Pods.
Names, UIDs and node IDs must each be distinct.

```json
{
  "operation": "move-74b63e329e8c4b62b7d1",
  "clusterID": "local-origin",
  "local": true,
  "sources": [
    {"pod": "origin", "podUID": "0d69ce7b-c633-46c1-a269-da116f622ad4", "nodeID": "local"}
  ]
}
```

### Run the operator once

Use a trusted image containing the binary built from `./cmd/rhiza-operator`
as `rhiza-operator` (the `Dockerfile.operator` entrypoint). Provision a Secret named `transition-finalizer` with **only**
the Job's transfer environment above. Give its service account `get` on
the planned Pods in the source namespace. For example, with a fresh set
of names for this run, an explicit kubeconfig and `ns` set to the source
namespace:

```sh
k() { kubectl --kubeconfig="${KUBECONFIG:?}" -n "${ns:?}" "$@"; }
k create serviceaccount transition
k create role transition --verb=get --resource=pods --resource-name=origin
k create rolebinding transition --role=transition --serviceaccount="$ns:transition"
k create configmap transition-plan --from-file=plan.json
k create secret generic transition-signer --from-file=RHIZA_TRANSITION_SIGNING_KEY
```

For HA repeat `--resource-name` for each expected Pod. Save the following
as `transition-job.yaml`, replacing the example image with your pinned image.
The Job runs **after** all source Pods have completed. It uses the mounted
in-cluster service account, not a workstation kubeconfig.

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: transition-check
spec:
  backoffLimit: 0
  template:
    spec:
      serviceAccountName: transition
      restartPolicy: Never
      containers:
        - name: operator
          image: registry.example.org/rhiza-operator:example
          command: ["rhiza-operator", "transition"]
          envFrom:
            - secretRef: {name: transition-finalizer}
            - secretRef: {name: transition-signer}
          env:
            - name: POD_NAMESPACE
              valueFrom:
                fieldRef: {fieldPath: metadata.namespace}
          volumeMounts:
            - {name: plan, mountPath: /plan, readOnly: true}
      volumes:
        - name: plan
          configMap: {name: transition-plan}
```

```sh
k create -f transition-job.yaml
k wait --for=condition=complete job/transition-check --timeout=180s
k logs job/transition-check
```

Require confirmed Job completion. It reads `/plan/plan.json`, checks each
retained Pod, verifies the receipts against the plan and manifest hashes,
and requires a common nonzero slot and decision prefix. It downloads and
verifies the first planned source's SQLite and graph files before signing
that source's receipt and publishing the approval as `ready`.
On timeout, missing evidence or errors, keep traffic blocked. Investigate
the Job and retained evidence; never synthesize `ready` or retry blindly.

### Install behind a start barrier

Prepare one fresh Local target or a fresh fixed disk-only HA roster as
above. For HA, call `node.PreparePersistentVoter` once on each new disk,
exchange the resulting IDs and peer public keys through a trusted channel,
and distribute one identical ordered roster and derived cluster ID.
Keep private tokens local. Do not reuse previous voter identities. Leave
database object storage disabled during installation.

Call this on each target **before** opening the database:

```go
if err := rhiza.FetchTransition(ctx, operation, cfg); err != nil {
    return fmt.Errorf("install transition: %w", err)
}
```

Each call verifies the selected manifest, file hashes and approved history,
then installs **one** target. It does not check peer install results or
prevent a second deployment from importing the same operation. Enforce a
single destination and collect success from every target before opening any.
Then open all targets, wait for readiness and apply the checks below.
If a target fails, keep the approved export and follow the all-target
discard rule below. Never start a partial roster.

For a disposable functional example, build `./e2e/mode-transition` as
`/fixture` alongside the operator (the test image uses `/operator`) and run the
[driver](../e2e/mode-transition/run.sh) in an isolated cluster:

```sh
KUBECONFIG=/private/test.kubeconfig RHIZA_MODE_IMAGE=example/rhiza-fixture:test \
  sh e2e/mode-transition/run.sh
```

The harness uses synthetic data, disposable disks and shared test credentials.
Do not copy its storage or credential model into a deployment.

## Automatic planned workload transition

This is an alternative to the ownerless Pod Job, not automatic failover.
It scales **existing** workloads in a dedicated, trusted namespace. It
does not provision disks, generate identities, rewrite templates, move
traffic, or make arbitrary applications safe to terminate.

1. Reserve a fresh transfer prefix and keys as in
   [transfer store setup](#prepare-the-transfer-store-and-access). Use a
   unique lowercase DNS label of at most 63 characters for the operation.
   Do not reuse the example ID. Keep the CR and prefix after completion.
   Only trusted operators may create requests or change workloads, status,
   Pods, or finalizers. Run one exclusive controller with no other signers,
   scalers, GitOps, rollout, manual restarts or automatic recovery. Disable
   any PVC deletion on scale-down. Keep source disks offline after export.
2. Prepare one Local Deployment and one zero-based Parallel StatefulSet
   (at least three fixed disk-only voters). Both must already exist and
   carry the workload **metadata label** `rhiza.io/mode-transition` set to
   the operation ID. Use simple, disjoint matchLabels selectors. The source
   must be fully rolled out and ready; the fresh target must be idle at
   zero replicas with no previous instances or shared source storage.
3. Stop incoming traffic and background jobs. Each source Pod must run
   one application container, without init/ephemeral containers or restart
   overrides, with zero restarts. On SIGTERM the application must drain,
   call `PublishTransition` with that operation and its downward API Pod UID,
   then exit zero only on success. Budget terminationGracePeriodSeconds for
   the entire export. Require a cluster that preserves terminal Pod and
   container status under a finalizer. A lost Pod is not a shutdown proof.
4. Each target must already be configured to `FetchTransition` for the
   same operation on fresh disks and implement the
   [all-target start barrier](#install-behind-a-start-barrier).
   Configure readiness probes to report ready only after installation,
   coordinated open and application checks. Require application-side
   protection against restarting a failed or partial installation.
5. Install [the CRD](../deploy/operator/mode-crd.yaml) and apply the
   [namespace RBAC](../deploy/operator/mode-rbac.yaml) in that namespace.
   Run `rhiza-operator mode-controller` as ServiceAccount `rhiza-mode-controller`
   with `POD_NAMESPACE` and the same transfer settings, verification and
   signing secrets and temporary storage as the Job. The Role grants Pod
   updates for finalizers; do not use it in a shared namespace.
   The controller polls its namespace once per second. Alternatively run
   `rhiza-operator mode-controller <name>` for a single existing request, **not**
   alongside the polling controller.

For the watcher, replace the placeholder image in the
[example Deployment](../deploy/operator/mode-controller.example.yaml)
with your pinned build from `Dockerfile.operator`. Apply it in the same
namespace after provisioning `transition-finalizer` (transfer settings and
`RHIZA_TRANSITION_VERIFY_KEY`) and `transition-signer`
(`RHIZA_TRANSITION_SIGNING_KEY`). Size node-local scratch space for the full
checkpoint. Keep a single replica and never roll out or replace the watcher
during a transition. Recreate strategy is not leader election or fencing.

Create an immutable request when ready to stop. For example:

```yaml
apiVersion: rhiza.mrchypark.dev/v1alpha1
kind: RhizaModeTransition
metadata:
  name: move-74b63e329e8c4b62b7d1
spec:
  operation: move-74b63e329e8c4b62b7d1
  clusterID: local-origin
  sourceLocal: true
  deployment: local-origin
  statefulSet: new-ha
  haReplicas: 3
  sourceNodeIDs: [local]
```

For HA → Local use a fresh operation and Local target, set
`sourceLocal: false`, and provide the HA cluster ID and **every** source
node ID in StatefulSet ordinal order (exactly `haReplicas`, 3–128).
Workload names must be DNS labels. Request name must equal operation.

Inspect `status.phase` with `kubectl get rhizamodetransitions`. The
controller records workload and container identities (`Captured`) before
placing any Pod holds. It resumes partial holds only for that saved roster,
rechecks it before scaling the source to zero (`Stopping`), checks each
original container's clean exit and the controlled workload roster, then
reserves `Signing` and calls the same signed finalizer as the Job.
Only after durable `Approved` status does it release holds and scale the
target (`Starting`). `Succeeded` requires all desired replicas updated,
ready and available. Verify application data and receipts before traffic.

On `Failed`, stalled progress or interrupted signing/scale, block traffic,
keep disks, transfer objects, status and Pod evidence, and inspect controller
logs. Never remove holds to manufacture success, blindly replay approval,
or bring the old writers back online. Ambiguous actions require manual
investigation; there is no automatic rollback. The controller cannot
prove safety against malicious status changes or out-of-band restarts.

## Failure and retention

Installation is not atomic across directories. If preparation or restore
fails or is interrupted, **start none of the targets**. Discard the entire
set of newly allocated target directories, including any successful ones.
Keep the source and verified export. Start over with fresh paths and, for HA,
a newly prepared roster. Never overwrite an old source or reuse an old archive.

Before admitting writes, verify readiness, application reads and retained
receipts with `RequestStatus` on each target. New writes advance beyond the
exported slot. The transition does not renew receipt retention or recover
expired receipts; respect each receipt's `RetryThroughSlot`. Keep old sources
offline and protect the export until the new deployment and its independent
backup or recovery procedure are verified. Once the target accepts writes,
the old source and export are stale, not a rollback point.

See [the round-trip test](../mode_transition_test.go) for receipt comparisons,
restart checks and recovery from the new Local backup.
