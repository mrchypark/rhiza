# Managed Rhiza operator

Install one release per dedicated namespace. By default the operator watches
only its release namespace; set `watchNamespaces` to a comma-separated list of
namespaces (to provision per-namespace Roles/RoleBindings) or `"*"` (for
cluster-wide watching via a ClusterRole/ClusterRoleBinding). The Deployment,
Roles and service accounts keep their managed names. The cluster-wide Node
identity grant (get only) has a namespace suffix so installations in different
namespaces do not collide. Do not install over resources owned by Kustomize or
a different release.

From the repository root:

```sh
chart=deploy/helm/rhiza-operator
helm template rhiza "$chart" -n rhiza --include-crds
helm install rhiza "$chart" -n rhiza --create-namespace --wait
kubectl rollout status deployment/rhiza-operator -n rhiza
```

The default operator image is `ghcr.io/mrchypark/rhiza-operator:v0.1.14`.
Override `image.repository` and `image.tag` for a reviewed build. Set
`replicaCount` to 2 for active/standby operation. The operator can get,
create and delete Secrets in its namespace; the managed Host account has
no Secret access but can update RhizaCluster status.

The chart creates neither credentials nor a database. Follow the
[managed installation](../../operator-managed/README.md) for the private
runtime Secret, RhizaCluster and workload checks, skipping the Kustomize
installation. Match the CR namespace to the release and separately pin
the profile InitImage and workload image to the tested version. Never
pass credentials as chart values. Operator readiness is not a quorum test.

## Compatibility

The Helm chart version and `appVersion` (`rhiza-operator` image tag) always
match (`0.1.x` ↔ `v0.1.x`, git tag `operator/v0.1.x`). Supported Rhiza core
minor versions are tracked in
[`deploy/operator/compatibility.json`](../../operator/compatibility.json):

| Operator / Helm Chart | Supported Rhiza Core |
| --- | --- |
| `0.1.x` | `0.55.x`, `0.56.x`, `0.57.x` |
| `0.55.x` (legacy) | `0.55.x` |

> Explicitly setting `spec.podDisruptionBudget` in a `RhizaCluster` CR requires
> Operator/`InitImage` `v0.1.13+` and Rhiza Core `v0.57.2+` (omitting the field
> keeps default enabled PDBs on Core `<= v0.57.1`).

## Upgrades

The RhizaCluster CRD is shared cluster-wide. Helm installs
missing definitions from `crds/` but does not upgrade or remove them.
Coordinate changes with every operator owner. Back up existing resources,
review schema and stored-version compatibility and complete any required
migration before applying reviewed CRDs. A Helm rollback does not roll back
CRDs. Never delete a CRD to refresh its schema.

```sh
kubectl diff -f "$chart/crds"
# After review and approval (server-side apply keeps CRD schemas in sync on upgrade):
kubectl apply --server-side -f "$chart/crds"
helm upgrade rhiza "$chart" -n rhiza --wait
```

If the platform owner manages CRDs, have them install the matching schemas
first and use `--skip-crds` on install. Plan for managed workloads before
uninstalling: removal of the release also removes Host accounts and RBAC.

## Maintainers

Package a byte-for-byte copy of `deploy/operator/cluster-crd.yaml`
in `crds/` so the chart works outside the checkout. After changing the
canonical file, refresh its copy and run `sh scripts/check-operator-chart.sh`
from the repository root with Helm, kubectl, Mike Farah yq v4 and jq.
This compares rendered resources, including the operator image, with the
managed overlay except for namespace handling, the Node grant name, and
ValidatingAdmissionPolicy/Binding names and ServiceAccount usernames.
