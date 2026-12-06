# Cluster-scoped profiles and multi-namespace managed installation

## Isolated autoscaler functional check

See the [revision-specific validation summary](../../docs/reviews/operator-autoscale-validation.md)
for checkpoint safety boundaries, actual HPA/KEDA results and remaining gaps.

After source review and explicit execution approval, run
`sh scripts/test-operator-autoscale.sh --local /absolute/new/evidence-directory`
with `RHIZA_AUTOSCALE_APPROVED=yes`. Supply reviewed official metrics-server
v0.9.1 and KEDA v2.21.1 installation manifests as `RHIZA_METRICS_MANIFEST` and
`RHIZA_KEDA_MANIFEST`, with their SHA-256 values in `RHIZA_METRICS_SHA256` and
`RHIZA_KEDA_SHA256`. Render KEDA's pinned Helm chart with CRDs for namespace
`keda`; the manifest must contain its three Deployments and no Secret. For
the disposable Kind node only, configure metrics-server's kubelet address
selection and `--kubelet-insecure-tls` in that reviewed manifest before hashing.
The driver creates and removes its own single-node Kind v1.35.8 cluster,
private kubeconfig, candidate image, actual controllers and pinned VersityGW.
It never uses the current Kubernetes context.
The GNU `timeout` command must be on `PATH` to bound failure evidence collection
before cleanup. On macOS with Homebrew coreutils, prepend its `libexec/gnubin`
directory to `PATH` (for example, `$(brew --prefix coreutils)/libexec/gnubin`).

Both native HPA and KEDA's generated HPA target only RhizaCluster `/scale`,
each exercising 3→4→5→4→3. The script derives thresholds from actual voter
memory metrics, changes only the HPA/ScaledObject threshold, and uses min 3,
max 5, zero down-stabilization and one-Pod-per-minute policies. Raw controller
status/events, scale-writer audit, exact certified rosters and per-step committed
SQL/readback are retained. This checks the control path, not realistic load,
performance, chaos recovery, GCS/Azure adapters or production-cloud parity.
After both controllers finish, a linearizable query must return every committed
test row, including the initial bootstrap row, with exact IDs and values.
Run `sh scripts/test-operator-autoscale.sh --self-test` without a cluster first.

The fixture pins the name/UID of one initially Ready bootstrap Pod and sets its
`controller.kubernetes.io/pod-deletion-cost` to `10000` using a JSON Patch with
UID and resourceVersion tests, preserving existing annotations. This requests
best-effort retention during downscale; it does not guarantee deletion protection.
Each create, write/readback pair and final query opens a fresh forward to that
same Ready name/UID within the initial qualified cluster UID, authority generation
and full binding. Loss of the fixed UID fails without selecting a replacement.
The pair keeps that same Pod and forward throughout; lost readiness,
PID/HTTP failures or observed scope drift fail without reconnecting or retrying.
Successful units close and verify their owned client forward. Pod UID/container
identities and restart counts remain checked across units and roster snapshots;
a new unit cannot hide a retained Pod's restart. The storage forward stays separate.
These retained-bootstrap-client canaries do not qualify arbitrary client-Pod
loss or continuous Service availability. They do not wait for extra repair
stabilization or reuse past repair completion certificates.

The profile-reference and multi-namespace options below require v0.29.0 or
later. The previously published v0.28.0 image predates these options.
The manifests select v0.29.0 for the operator, profile `InitImage` and workload
image. For an unreleased candidate, override all three with the same tested
image.

For example, create a private Kustomize overlay next to the checkout (`rhiza`
and `rhiza-candidate` are sibling directories):

```yaml
resources:
  - ../rhiza/deploy/operator-managed
images:
  - name: ghcr.io/mrchypark/rhiza-operator
    newName: registry.example/rhiza-operator
    newTag: reviewed-source-sha
```

Build and publish that candidate from the reviewed source using your existing
image workflow, then render and apply the private overlay with `kubectl
kustomize /path/to/private-overlay` and `kubectl apply -k
/path/to/private-overlay`. Set the private runtime profile's `InitImage` and
the CR workload image to that same candidate separately; the Kustomize override
does not rewrite Secret contents.

This overlay selects the existing generation-zero managed initialization path.
Each managed CR selects its own same-namespace profile Secret; the
operator no longer needs a copy of all profiles mounted in its Pod. Neither overlay nor base creates a
RhizaCluster, provisions storage, or enables whole-generation disaster recovery.

1. Copy `profile.example.json` to a private file outside the repository. Replace
   every `REPLACE_WITH_` value with your existing storage configuration and a
   private admin token; do not commit the resulting file. The example is a
   schema illustration, not usable credentials or an automatically provisioned
   endpoint. For S3, use `host[:port]`, not a URL; TLS is the default
   (`objstore_insecure: false`). Use the supported provider-specific fields for
   GCS/Azure instead of the S3 fields when appropriate. Managed HA defaults to
   `before-ack`. In the **unreleased feature candidate only**, explicit
   `Storage.objstore_durability: "async"` is also supported at creation, but loses
   the remote-publication-before-ACK guarantee. Published v0.29.0 images/SDK still
   reject managed Async: keep the pinned v0.29.0 examples in BeforeAck mode, and
   do not merely change this field without matching candidate operator,
   init/runtime images and native SDK code. No next version is specified. Normal
   surviving-quorum failover and membership changes must still preserve ACK data;
   only object-store-only recovery after authoritative WAL loss can omit the
   unpublished tail. The mode is immutable after installation. See the
   [Async and read-only restore boundary](../../docs/managed-async-recovery.md).
2. Create namespace `rhiza` if absent, then install the required Secret:

   ```sh
   kubectl apply -f deploy/operator-managed/namespace.yaml
   kubectl create secret generic runtime -n rhiza \
     --from-file=runtime.json=/absolute/path/to/private/runtime.json
   ```

3. Render and apply the overlay from the repository root:

   ```sh
   kubectl kustomize deploy/operator-managed
   kubectl apply --validate=strict -k deploy/operator-managed
   kubectl rollout status deployment/rhiza-operator -n rhiza
   kubectl apply --validate=strict -f deploy/operator/automatic-example.yaml
   ```

Each CR sets `spec.runtimeProfileRef.name` and optionally `.key` (default
`runtime.json`). The Secret must be in that CR's namespace and
contain the existing runtime JSON. `ProfileSecretName` must match the referenced
Secret name. The Host receives the selected key at the fixed path
`/etc/rhiza/managed/runtime.json`, with mode 0440 and group 65532.
The reference is creation-only. Changing a profile is not an in-place storage
migration: the reconciler checks the initialized storage binding rather than
silently redirecting an existing cluster. Missing or inconsistent configuration
blocks only the affected cluster; it never falls back to another profile.
Credential and admin-token fields are not a physical storage binding, but this
does not implement a coordinated, zero-downtime credential rotation. Existing
Hosts and peers may still hold their startup configuration; coordinate storage
IAM, profile updates and workload rollout through your deployment procedure.
For a different namespace, adjust the overlay's Namespace and namespaced
resources (including RoleBinding subjects), Secret and CR together. For an
image override, review the operator image, profile `InitImage` and CR workload
image separately; changing one does not replace the others.

The example CR selects policy 9 and the public v0.29.0 reference-host image.
The managed reconciler requires exactly one workload container, although the
CRD admits a list of up to 64. Its image must provide `rhiza-ha-init`; arbitrary
app command/env/ports are not supported.
Pods require direct peer connectivity on the installed `PeerPort`; the reference
HTTP host listens on 8080. This overlay does not create client/peer Services or
grant service-controller behavior. Observe the generated Deployment and Pod
readiness before using an explicitly configured client endpoint. The overlay
installs the existing namespace-scoped Roles, including Service creation for
the operator and CR status updates for the Host; it does not start a Service
controller.

## First-install checks

Operator rollout only checks the operator Deployment. After creating the
example CR, inspect its status and the workload resources selected by its
actual UID:

```sh
uid=$(kubectl -n rhiza get rhizacluster rhiza -o jsonpath='{.metadata.uid}')
kubectl -n rhiza get rhizacluster rhiza -o jsonpath='{.status.bootstrapPlan.clusterID}{"\n"}'
kubectl -n rhiza get deployments,pods -l "rhiza.mrchypark.dev/cluster-uid=$uid"
kubectl -n rhiza get deployment -l "rhiza.mrchypark.dev/cluster-uid=$uid" \
  -o jsonpath='{range .items[*]}{.metadata.name}{" owner="}{.metadata.ownerReferences[?(@.controller==true)].uid}{"\n"}{end}'
```

Check that the Deployment owner is the CR UID, the bootstrap plan is present,
and the expected three Pods become Ready. If a Pod stalls, use
`kubectl -n rhiza describe pod POD_NAME` and
`kubectl -n rhiza logs deployment/rhiza-operator --tail=100`; inspect the two
init containers' logs for identity or bootstrap errors. Do not dump the
runtime Secret. Workload readiness checks initial admission and local health,
not current quorum on every probe. Verify current quorum with an authenticated
linearizable query through your configured client endpoint.

## Two clusters sharing an existing bucket

[shared-prefix.example.yaml](shared-prefix.example.yaml) contains two
three-voter CRs, database-alpha and database-beta, and their separate
runtime-alpha and runtime-beta Secrets in the existing rhiza namespace.
It uses the same runtime profile schema as profile.example.json. Both profiles
select one S3 provider, endpoint, existing bucket and region; their base prefixes
are team-alpha and team-beta. Each cluster still has only one provider/bucket:
there are no independent DATA/CONTROL bucket settings.

Install only the namespace/operator overlay for this recipe; do not also apply
automatic-example.yaml or create its unrelated runtime Secret:

    kubectl apply --validate=strict -k deploy/operator-managed
    kubectl rollout status deployment/rhiza-operator -n rhiza

Its default namespace watch, operator permissions and shared rhiza-managed-host
account already cover both CRs;
no all-namespace grant or second operator is needed. If that Host Role was
previously narrowed with resourceNames, include both installed CR names.
This same-namespace example assumes mutually trusted workloads. Separate
Secrets and derived paths do not replace namespace or storage IAM isolation.

Make a private copy outside the checkout, protect it, and replace every
REPLACE_WITH_ value before applying it. Use the same existing bucket and
endpoint in both profiles, and credentials with the intended storage access.
The endpoint is host[:port], not a URL; TLS remains enabled by default.
Do not commit the private copy or print its Secret contents.

    umask 077
    cp deploy/operator-managed/shared-prefix.example.yaml /absolute/private/shared-prefix.yaml
    chmod 600 /absolute/private/shared-prefix.yaml
    # Edit the private file: replace every REPLACE_WITH_ value.
    kubectl apply --validate=strict -f /absolute/private/shared-prefix.yaml
    kubectl -n rhiza get rhizaclusters database-alpha database-beta

These are manual deployment commands, not an automatic cloud test. The example
does not provision a bucket, endpoint or credentials. For another namespace,
reuse the explicit watch/RBAC installation below and adjust the Secret/CR
namespace together.

The operator derives the actual object-key scope for each cluster:

    <base>/clusters/<hex CR UID>/generations/0/assignments/<hex assignment ID>/<clusterID>/...

The assignment ID is derived from the CR UID and initialized Deployment UID;
users do not fill in these generated path components. Sharing the same base
prefix is also supported: distinct CR UIDs still produce disjoint scopes.
This is destination binding for managed writers, not a bucket ACL against
another identity with unrestricted bucket credentials.

Choose the base prefix before genesis. The Secret reference is creation-only,
and changing an initialized profile's provider, bucket, endpoint or base prefix
is rejected rather than migrating or redirecting the existing cluster.
Credential changes are not a coordinated zero-downtime rotation; use the
deployment procedure described above. The operator does not support managed
filesystem/NFS storage or explicit async durability. Keep automaticRecovery OFF;
this example does not enable whole-generation disaster recovery.

The example/profile and in-memory namespace tests check configuration wiring,
different-base and shared-base isolation, and committed-profile retargeting
rejection. They are not evidence of a successful Kubernetes deployment,
real-provider IAM isolation, load performance or chaos recovery.

## One operator, multiple namespaces

`--namespace` (default `POD_NAMESPACE`) is the operator's control namespace,
including its leader-election Lease. `--watch-namespaces=app-a,app-b` selects
managed namespaces without moving that Lease. An omitted watch option selects
only the control namespace. `--watch-namespaces=*` selects all namespaces and
requires the separate all-namespace grant below. A watch flag selects scope;
it does not grant Kubernetes permissions or create namespaces.

1. Install the managed overlay in the control namespace `rhiza`.
2. Apply `watch-rbac.yaml`. It defines a reusable ClusterRole but grants nothing
   until bound. Adapt `target-namespace.example.yaml` for each application
   namespace. Its RoleBinding grants the operator access in that namespace
   only; the Host account has no Secret access or cross-namespace permissions.
3. Create a runtime Secret in each target namespace. Profiles may
   use different supported providers, buckets, credentials, base prefixes,
   application protocols and admin tokens. Use a distinct Secret per cluster
   when credentials or profiles differ, including within the same namespace.
4. In each CR, set a same-namespace reference, for example:

   ```yaml
   metadata:
     name: database
     namespace: app-a
   spec:
     runtimeProfileRef:
       name: app-a-runtime
       key: runtime.json
   ```

   This is a fragment; retain the required logical ID, voter count, protocol
   and workload from the full managed example. The same CR name in `app-b` is
   independent. Secret references have no namespace field and cannot point
   into another namespace. Never put credentials in a CR, annotation or status.
5. Change the operator arguments to select the target namespaces. Keep its
   `--namespace` set to its own control namespace. The installed profile-file
   flag and watch-namespace mode cannot be combined.

For an explicit all-namespace installation, review and apply
`watch-all.example.yaml`, then use `--watch-namespaces=*`. This is a broad
privilege: the operator can read Secrets in all namespaces. Prefer explicit
namespace lists and RoleBindings when that authority is unnecessary. Even in
all-namespace mode, install the Host account and RBAC in each target namespace.
The controller does not provision arbitrary namespaces or their trust policy.

The operator is a trusted administrator across its granted namespaces. The
strong isolation boundary described here is the namespace, not mutually
untrusted clusters sharing one namespace. The default Host Role is shared
within a namespace; the target example narrows CR access to the named
`database` CR. Extend that example deliberately for additional trusted CRs.
Per-CR/generation storage paths do not themselves replace storage IAM isolation.

After genesis/bootstrap, no running operator is required for
healthy-quorum join or replacement, which remains the Host/engine's job. The
operator is retained for separately authorized DR work, but no generation DR
executor, fencer or lease is added here.

See the [operator contract](../operator/README.md) for ownership and recovery limits.

## Local simultaneous-cluster qualification

After committing the integrated operator change, run:

```sh
sh scripts/test-operator-multins.sh --self-test
sh scripts/test-operator-multins.sh --local /absolute/path/to/new-evidence-directory
```

The functional driver builds the exact checkout and creates a disposable,
single-node Kind cluster using a private kubeconfig. It does not change the
current Kubernetes context. It runs one operator and two three-voter managed
SQL clusters with the same CR name in separate namespaces, distinct pinned
VersityGW endpoints/buckets/credentials, and different Secret names/keys.
It submits writes to both clusters concurrently, verifies committed receipts
and exact linearizable readback, and checks that data does not mix. It also
checks a missing profile, cross-namespace Secret denial, initialized
bucket/protocol/peer-port drift rejection, Host RBAC, selected
namespaces, default control-namespace scope, explicit all-namespace scope,
and control-namespace leader election.

The driver removes only its own Kind cluster, candidate image, port-forward
processes and private test files, and verifies cluster/container absence.
It preserves logs and actual exit status in the supplied evidence directory.
This is not a performance measurement, physical multi-node fault test,
Chaos Mesh qualification or production-cloud parity claim. Automated provider
contract coverage continues to use the existing pinned Floci S3/GCS/Azure
SDK tests; this opt-in local S3 functional driver uses VersityGW, not MinIO.
