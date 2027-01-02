# Rhiza recovery operator: v1alpha2 managed HA

## Compatibility matrix

The operator and its Helm chart (`deploy/helm/rhiza-operator`) share an
independent semantic version (`operator/v<X.Y.Z>` / chart `<X.Y.Z>` / image
`v<X.Y.Z>`) starting at `0.1.0`. Compatibility with Rhiza core (`v<A.B.C>`) is
tracked by minor version in [`compatibility.json`](./compatibility.json); patch
releases on either side are bumped independently for bug fixes.

| Operator / Helm Chart Minor | Supported Rhiza Core Minors | Notes |
| --- | --- | --- |
| `0.1.x` (`operator/v0.1.x`) | `0.55.x`, `0.56.x`, `0.57.x` | Independent operator release series for Rhiza v1alpha2 (Go submodule tag `operator/v0.1.x`). |
| `0.55.x` (legacy) | `0.55.x` | Legacy synchronized release series prior to independent `0.1.x` versioning. |

## Responsibilities and deployment shape

This guide covers the NoPVC managed host: two init containers and
the application container share an `emptyDir` in each Deployment Pod.
For a Go app that opens the managed runtime in its own process, see the
[embedded app](../../examples/managed-embedded-app/) and
[Korean operator guide](../../docs/operator-guide-ko.md).
`rhiza-ha-init serve-managed-sql` can also be run explicitly as a standalone
reference application container via `command`/`args` in `podTemplate`.
The released operator's `rhiza-ha-init` link handles initialization only.
[Build the separate workload](../operator-managed/README.md#build-the-reference-workload)
using `Dockerfile.operator --target managed-reference`. This Core binary is
not a second image published by the operator release.

| Component | Current responsibility |
| --- | --- |
| `rhiza-operator` | Validate the profile Secret, create and verify the Deployment, and commit genesis/bootstrap authority. Apply Host-approved replica changes. Only an explicitly guarded reference host or embedded app wrapped with `managedruntime.WithGuardProbe` supports the generation switch described below. |
| Kubernetes Deployment/kubelet | Maintain Pod count and restart containers. A replacement Pod has a new identity; Pod loss is not a certified leave, and restart alone does not grant voting authority. |
| Reference managed host | Run the background replacement loop, discover gated candidates, admit one learner at a time through certified ADD-first repair, and serve authenticated private leave from a surviving Host. |
| Rhiza engine | Validate WAL identity, membership and certified history, catch up the learner, and certify/apply decisions. |

See the [operator entry point](../../operator/cmd/rhiza-operator/main.go),
[initialization reconciler](../../pkg/operator/initializer_v1alpha2.go),
[Pod/init contract](../../pkg/operator/bootstrap_members_v1alpha2.go),
[reference-host replacement loop](../../cmd/rhiza-ha-init/serve.go), and
[Host replacement coordinator](../../pkg/managedsql/replacement.go).
The managed CLI loads each CR's same-namespace runtime profile Secret.
An unavailable profile blocks that cluster before deployment, without stopping
other managed clusters. The library initializer can create a zero-replica candidate when
given an explicit provider; that is not the managed database startup path.
The base manifest uses the same-namespace profile Secret directly without
`rhiza-config` or `rhiza-object-store`.

## Installing the managed reference host

Without a profile file or watch overrides, the CLI watches the control namespace
and resolves each CR's profile reference. Use the
[managed overlay](../operator-managed/) or the [Helm chart](../helm/rhiza-operator/)
for a single namespace. With Helm, follow the chart installation instructions
instead of applying the overlay in step 4.

1. Choose the namespace, a reachable shared object-store namespace, the explicit
   append-only application profile (9 or 10), peer networking and private admin
   authentication. Provision storage and supply credentials through your own
   authorized mechanism; do not copy CI emulator credentials into a deployment.
2. Prepare a private runtime profile with the chosen protocol/evidence identity,
   `before-ack` durability, reconfiguration enabled, peer port and `InitImage`.
   Use reviewed immutable image references. `InitImage` must contain
   `/usr/local/bin/rhiza-ha-init`; the operator Deployment image must provide
   `rhiza-operator`. The workload image must implement the reference host
   contract, not merely expose an application executable.
3. Install the profile as a Secret in that cluster's namespace and
   reference its name/key with `spec.runtimeProfileRef`. `ProfileSecretName`
   must match that name. The Host mounts the selected key at
   `/etc/rhiza/managed/runtime.json`; the operator reads it through Kubernetes
   without a shared profile-file mount. The initialized storage binding remains
   authoritative; changing profile data is not a storage migration.
4. Render and review `kubectl kustomize deploy/operator-managed` with your
   namespace and operator image overrides, then apply that reviewed output with
   strict server-side validation. This installs the operator/host ServiceAccounts
   and RBAC; it does not supply your private runtime profile or storage.
   Keep each cluster's Host RoleBindings, Secret and CR in its own namespace.
   The operator may live in a separate control namespace; see the managed
   overlay's explicit multi-namespace and all-namespace RBAC instructions.
5. Create a status-free `RhizaCluster` from the
   [managed example](automatic-example.yaml), with `genesisIntent: Create`,
   matching application protocol and the verified reference-host digest in
   place of the `registry.invalid` placeholder. Do not pre-create
   its managed Deployment or write genesis/bootstrap authority into status.
6. Observe the operator-created Deployment and its owner UID, completed identity
   init containers, committed bootstrap plan and the exact cluster-labelled
   Pods becoming Ready. A successful CR create or operator rollout alone is
   not a ready database. Use the overlay guide's first-install checks and an
   authenticated linearizable query to verify current quorum.

The existing six-lane Kind qualification covers this managed bootstrap and
healthy-quorum repair path with isolated provider emulators. It does not grant
live-cloud parity, install credentials for consumers, or implement automatic DR.

The same CI driver has a historical installation-only scope selected by
`RHIZA_MANAGED_PUBLISHED_INSTALL_ONLY=true`. It uses the pinned published image
`ghcr.io/mrchypark/rhiza-operator@sha256:2f7752353aa8796a074cf8cf3d91102f206d30cc0628cfd5fff4fcd37e555f40`
for the operator, init containers and host, without building a CI application
image. This legacy single-image check is not a deployment recipe for the
independently versioned operator. It stops after a status-free CR produces an owned Deployment, three
Ready NoPVC Pods and committed SQL ACK/exact readback. Its distinct
`ha-managed-published-install/published-install-result.txt` artifact is not
evidence for Rust/C ABI, Pod replacement, C3/C5 or Chaos. Without this explicit
flag, the original six-lane qualification continues unchanged.

`rhiza-prepare-identity` binds the actual Pod UID to its identity handoff.
`rhiza-await-bootstrap-plan` waits for the committed bootstrap/repair preparation
before the main runtime opens. They share the data `emptyDir` with the main
container. Main-container restart retains that directory; Pod replacement loses
it and must follow authenticated bootstrap/adoption and catch-up.

The [cluster schema](cluster-crd.yaml) requires `spec.replicas` from 3 through 64.
Consensus does not require a running operator after bootstrap, but replica
control does. See [Replica control](#replica-control).
Each new Pod remains behind the identity gate until the Rhiza Host admits one learner.
Managed leave is one voter at a time and waits for the certified exact target and
live write/readback. Pod loss does not trigger leave. Removed IDs cannot
re-enroll; leave uses no fence and claims neither storage completion nor DR.
Retry an unknown result only with the same ID while the current repair record
exists. This is bounded membership management. The initializer does not enforce
`Recreate` or create/manage peer and client Services; those remain explicit
deployment configuration.

### Replica control

Set `spec.replicas` to seed the voter roster. After genesis it is the desired
size, not proof of certified membership. Choose a single writer: a manual
change to the CR's `/scale` or one autoscaler. A guarded recovery deployment
participates through the same Host-approved steps when reconfiguration is
enabled; 1-Pod replacement repair and `BlueGreen`/`LiveBlueGreen`/`Rolling`
upgrades remain supported, while automatic recovery/arming pauses while a
scale step is active.
Recovery annotations on the guarded Service take precedence over new scale
proposals; an already-active step pauses recovery without clearing those
annotations, and arming resumes against the certified roster after completion.

The examples below target the three-voter [reference cluster](automatic-example.yaml)
named `rhiza` in namespace `rhiza`. First [install the reference host](#installing-the-managed-reference-host)
with the verified `managed-reference` workload digest. Scale the existing CR;
do not create a second cluster or replace its workload with the operator image.

For autoscaling, HPA or KEDA uses the `RhizaCluster` scale
subresource. Keep the operator loop running so it can write approved steps to
Deployment `/scale`. Never target the generated Deployment.

```yaml
scaleTargetRef:
  apiVersion: rhiza.mrchypark.dev/v1alpha2
  kind: RhizaCluster
  name: rhiza
minReplicas: 3
maxReplicas: 10
```

The same proposal can be made directly:

```sh
kubectl scale rhizacluster/rhiza --replicas=5 -n rhiza
kubectl get rhizacluster/rhiza -n rhiza \
  -o jsonpath='{.status.replicas}{"\t"}{.status.appliedVoterCount}{"\n"}'
```

`status.replicas` is the observed Deployment replica count.
`status.appliedVoterCount` is the certified voter count and can lag while the
operator applies the target one step at a time.

The operator remains the sole writer of the Deployment's `/scale` resource. A
Host records a durable, unexpired approval tied to the active CR UID/generation
and Deployment UID/revision. Downscale additionally requires a fresh, one-use
proof after the Host rechecks quorum. Missing, stale, expired, or mismatched
proof fails closed. A changed proposal does not rewrite or strand an in-flight
step.

Targets below 3 are rejected. A physically forced one-Pod state is a disaster
state, not an autoscaled cluster: local reads may continue, while writes and
linearizable reads fail closed until the original WAL-backed voters and network
are restored or a separately authorized generation recovery establishes
certified state and a new quorum. Recreating or rescaling empty Pods is
insufficient. This path performs no automatic DR or physical fencing.

QuePaxa requires a majority of the certified voter roster. Thus 4 and 5
voters both require 3 responses; 7 requires 4 and 10 requires 6. The leader fast
path means one epoch leader submits first, not that one voter decides alone.

The shipped [RBAC](rbac.yaml) grants more than this reconciliation path uses.
The operator Role can get, create and delete Secrets across its namespace;
it can also get/update `RhizaCluster` status and manage Pods, Services,
Deployments and PodDisruptionBudgets across its namespace. The Host Role can
read cluster resources and get/update cluster status across the namespace by
default. If the optional legacy fencer manifest is applied, its Role can also
get every Secret and get/create/update every ConfigMap in the namespace. Secret
and recovery names are dynamic, so they cannot all be expressed with static
`resourceNames`. These grants do not imply that a Service, fencer or DR
controller runs. Use a namespace containing only Rhiza-managed objects, and add
`resourceNames` to both Host cluster rules when installed cluster names are
known. Do not grant Host access to CR main-resource updates or unrelated Secret
access.

Each fenced `(StatefulSet UID, source cluster)` has one cooperative ledger
ConfigMap containing its complete run and receipt history. A transition whose
serialized ledger exceeds 700000 bytes fails closed before the ConfigMap write;
the last persisted evidence remains unchanged and the fence stays pending until
the evidence can be handled without discarding history. The current
implementation has no ledger compaction. Monitor ledger ConfigMap size as an
availability limit for long-lived or restart-heavy generations. Raising the
limit toward Kubernetes' default 1 MiB object bound, deleting evidence, or
replacing the single object is not a recovery action and requires a separately
tested fencing contract.

The operator image provides the controller and init commands. A separate fencer
Deployment or external lease service is not required for normal quorum repair.
The reference-host loop adds a fresh voter ID/WAL, verifies certified admission,
then removes the failed identity. Lost WALs never reuse voter IDs;
same-identity rejoin requires the original WAL and current certified membership.
HA object data is append-only, with no online delete GC or reclamation. Positive
`ObjStoreGCInterval` settings are accepted but do not enable HA GC.
Normal managed HA supports only the explicit policy-9 request and policy-10
Graph append-only profiles. Retired policy-7/8 profiles are not success lanes
or implicit defaults; their data must not be relabeled or silently migrated.
After startup and initial live admission, ordinary requests use the engine;
they do not reserve/finalize a Kubernetes CR for every application request.
Preserve pending state and UNKNOWN outcomes; use the exact-original recovery
contract in the [managed API guide](../../docs/managed-internal-request-api.md).

Without quorum, writes and linearizable reads fail while local reads remain
available on ready nodes. Restore the original quorum for ordinary managed
deployments. Neither a Pod deletion nor a timeout proves termination,
recreation prevention or completion of outstanding storage work.

## Guarded recovery

Managed storage defaults to `before-ack` and also accepts `async`. Neither
durability setting alone enables recovery. Both a NoPVC reference host and an
embedded Go application wrapped with `managedruntime.WithGuardProbe` (using an
immutable runtime profile, pinned images, additional RBAC and a dedicated
Service) support [guarded recovery](../../docs/guarded-before-ack-recovery.md)
and `LiveBlueGreen` cutover.
The controller permanently seals the source archive and verifies the replacement
before switching the Service. Automatic modes A/B can trigger on operator
isolation even if the source still has quorum. OFF permits manual requests only.
Guarded Async requires `async-v1` and `allowDataLoss: true`; manual and
automatic recovery can both lose acknowledged writes beyond the sealed prefix.
This path excludes PVC workloads.

For the before-ack guard, the `guarded-recovery-rbac.yaml` supplement grants the
operator `create` on `serviceaccounts/token` for the named managed-host
ServiceAccount. This is a trust boundary: it lets the operator mint tokens for
that ServiceAccount, not merely inspect permissions. Restrict the operator
principal and namespace accordingly. The guard requests short-lived tokens
bound to the exact staged Pods and authenticates each token before reviewing
the host's permissions; the host also needs the self-review permissions in the
supplement. Scope the supplement to the exact guard Service for annotation reads
and the host access to the target RhizaCluster and its status, Pods, ReplicaSet
and Deployment. Do not grant SQL clients access to the host's runtime-profile
Secret or admin credentials.

These identity and authorization checks are point-in-time evidence. Permission
or identity may change between the last review and the archive seal; the check
is not an authorization lease or an atomic fence. Missing, denied or
indeterminate evidence blocks a new before-ack seal. AsyncGuard retains its
separate profile and does not use the before-ack SQL Secret contract.

## Physical fencing design (not the guarded workflow)

Automatic DR attempts default to OFF. Explicit policy may allow preparation
after sustained actual ReadIndex/quorum failures, not just Pod readiness or a
failed probe. Activation requires evidence for the complete old runtime,
voter and sidecar scope: termination, recreation prevention and completion of
in-flight storage work. The verified source must cover every successful ACK,
and the replacement must form a new ready quorum before service resumes.
Unknown evidence or network partition leaves recovery Blocked for manual
action. Infrastructure fencing semantics remain necessary at this boundary;
an always-on fencer service is not mandatory for normal HA. This design adds
no new lease, epoch or live permissions. Preserve pending application state,
UNKNOWN outcomes and live anchor/Transition validation. The current runtime
does not yet implement or qualify this automatic-attempt policy.

The legacy `Controller.Run` entry point has been removed, so the old alpha1
success-recovery loop is not executable. The alpha1 success-recovery CI and
qualification-image publication paths are retired, not passed or carried
forward as alpha2 evidence. The current managed contract, provider and kubelet
workflows run on pull requests and main.
These examples are not a claim of complete disaster recovery qualification:
Chaos Mesh, isolated-process physical fencing and live-cloud parity require
separate evidence. Existing private HA code does not provide legacy API support.
Both HA kinds serve and store v1alpha2 only; there is no v1alpha1 conversion or
compatibility path. Existing object lifecycle is an installation prerequisite;
these files do not authorize deletion, adoption, or migration.

Submit resources with strict server-side field validation (for example,
`kubectl apply --validate=strict -f resource.yaml`); unknown fields may
otherwise be pruned before admission. Actual API-server admission validation
is required in CI; schema inspection alone is not that validation.

Managed workloads support 1..64 containers (the primary app container plus
optional sidecars); schema acceptance is not proof that an arbitrary image
implements the reference host or a safe restore integration. Automatic recovery
defaults to OFF, provisional retention defaults to 48 hours, and deletion
defaults to Orphan. Managed PodDisruptionBudgets (`maxUnavailable: 1`) are
enabled by default and can be disabled per cluster with
`spec.podDisruptionBudget.enabled: false` (which also removes any existing
managed PDB for that cluster and skips activation PDB SSAR checks). Newly
created managed PDBs reference the generation's workload (`Deployment` or
`StatefulSet`) as their owner so Kubernetes garbage collection removes the PDB
automatically whenever the workload is deleted; legacy pre-upgrade PDBs
matching `deletionPolicy` (`Orphan` unowned or `Delete` CR-owned) remain
accepted for zero-downtime upgrades and are explicitly cleaned up alongside the
retired Deployment after `provisionalRetentionSeconds` (when greater than 0).
Before rolling back the operator to `v0.1.12` or earlier, remove
`spec.podDisruptionBudget` from CRs and delete workload-owned `*-pdb` objects
so the older operator recreates legacy-owned PDBs cleanly. Even with `Orphan`,
the generated Deployment references the CR as its owner. Deleting the CR can
therefore remove the workload. Neither policy authorizes deletion of
application storage evidence.

Recovery targets the exact same-namespace cluster name and UID. Read the live
authorized binding and fresh UID before creating a request: the example UID
and generation 0 are placeholders, not authority. Retry limit defaults to six
and is immutable in effective value; the optional positive deadline is also
immutable. TTL is mutable before or after completion, applies to Complete and
Failed request records only, and remains subject to finalizer and evidence
gates. Omitted TTL retains the record; it does not delete workloads or data.

Legacy alpha1 operational examples have no conversion path, and
`RHIZA_AUTOMATIC_RECOVERY=true` is rejected. Outside guarded recovery, manual
DR still requires complete independent evidence and live activation authority.

## Phase-two status and queue components

The status adapter updates only `status.recoveryQueue` with exact cluster UID
and resourceVersion preconditions. Missing or mismatched authority refuses;
ambiguous writes need exact readback, not a blind retry. Authority, pending
writes and unrelated status fields are preserved.

The queue selects from a complete current request list by creationTimestamp,
using UID to break equal timestamps deterministically. An existing claim is
never overtaken or released by these components. A protected request finalizer
and fresh request/authority observations are required; unknown, deleted or
changed records block. A [finalizer-install primitive](../../pkg/operator/finalizer_v1alpha2.go)
exists for an exact UID and resourceVersion, but no running recovery controller
invokes it. Safe claim release and trusted retention are not implemented in
this path. Two-resource observations
are not atomic, and a claim is bookkeeping, not permission to perform recovery.
The legacy recovery loop is not exposed by `Controller`. CI seeds authority only
as a test fixture; that seed is not a production genesis or recovery procedure.
