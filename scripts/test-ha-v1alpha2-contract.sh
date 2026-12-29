#!/bin/sh
set -eu
umask 077

admission_error() {
  file=$1 expected=$2
  if grep -Ei 'connection refused|timed out|timeout|unable to connect|no such host|i/o timeout|EOF|Error from server \((Forbidden|NotFound)\)' "$file" >/dev/null; then return 1; fi
  grep -F "$expected" "$file" >/dev/null || return 1
  grep -E 'Error from server \((Invalid|BadRequest)\)|strict decoding error|^The RhizaCluster "[^"]+" is invalid:' "$file" >/dev/null
}

cel_namespace_cost_error() {
  file=$1
  if grep -Ei 'connection refused|timed out|timeout|unable to connect|no such host|i/o timeout|EOF|Error from server \((Forbidden|NotFound)\)' "$file" >/dev/null; then return 1; fi
  # Bind path and reason to the same error item, even when kubectl joins
  # multiple validation errors on one line.
  grep -F 'openAPIV3Schema.x-kubernetes-validations[1].rule: Forbidden: estimated rule cost exceeds budget' "$file" >/dev/null || return 1
  grep -E 'Error from server \(Invalid\)|^The CustomResourceDefinition "[^"]+" is invalid:' "$file" >/dev/null
}

if [ "${1:-}" = --self-test-oracle ]; then
  tmp=$(mktemp -d "${TMPDIR:-/tmp}/ha-oracle.XXXXXXXX")
  trap 'rm -f "$tmp/case"; rmdir "$tmp"' EXIT HUP INT TERM
  printf '%s\n' 'The RhizaCluster "cluster" is invalid: spec.logicalID: Invalid value: "other": logicalID is immutable' > "$tmp/case"
  admission_error "$tmp/case" 'logicalID is immutable' || exit 1
  if admission_error "$tmp/case" 'target is immutable'; then exit 1; fi
  for line in \
    'Error from server (Invalid): target is immutable' \
    'Error from server (BadRequest): strict decoding error: unknown field "spec.target.typo"'; do
    printf '%s\n' "$line" > "$tmp/case"
    case "$line" in *Invalid*) expected='target is immutable';; *) expected='spec.target.typo';; esac
    admission_error "$tmp/case" "$expected" || exit 1
  done
  for line in \
    'Error from server (NotFound): target is immutable' \
    'Error from server (Forbidden): target is immutable' \
    'connection refused: target is immutable' \
    'timeout: target is immutable'; do
    printf '%s\n' "$line" > "$tmp/case"
    if admission_error "$tmp/case" 'target is immutable'; then exit 1; fi
  done
  cost='spec.validation.openAPIV3Schema.x-kubernetes-validations[1].rule: Forbidden: estimated rule cost exceeds budget by factor of more than 100x'
  printf '%s\n' "The CustomResourceDefinition \"rhizaclusters.rhiza.mrchypark.dev\" is invalid: $cost" > "$tmp/case"
  cel_namespace_cost_error "$tmp/case" || exit 1
  for line in \
    "Error from server (Forbidden): $cost" \
    "timeout: $cost" \
    'The CustomResourceDefinition "cluster" is invalid: spec.validation.openAPIV3Schema.x-kubernetes-validations[2].rule: estimated rule cost exceeds budget' \
    'The CustomResourceDefinition "cluster" is invalid: spec.validation.openAPIV3Schema.x-kubernetes-validations[1].rule: undeclared reference'; do
    printf '%s\n' "$line" > "$tmp/case"
    if cel_namespace_cost_error "$tmp/case"; then exit 1; fi
  done
  printf '%s\n' \
    'The CustomResourceDefinition "cluster" is invalid: spec.validation.openAPIV3Schema.x-kubernetes-validations[1].rule: undeclared reference' \
    'spec.validation.openAPIV3Schema.x-kubernetes-validations[2].rule: Forbidden: estimated rule cost exceeds budget' > "$tmp/case"
  if cel_namespace_cost_error "$tmp/case"; then
    echo 'cost oracle combined unrelated rule[1] and rule[2] errors' >&2
    exit 1
  fi
  printf '%s\n' 'The CustomResourceDefinition "cluster" is invalid: spec.validation.openAPIV3Schema.x-kubernetes-validations[1].rule: undeclared reference, spec.validation.openAPIV3Schema.x-kubernetes-validations[2].rule: Forbidden: estimated rule cost exceeds budget' > "$tmp/case"
  if cel_namespace_cost_error "$tmp/case"; then
    echo 'cost oracle combined unrelated errors on one line' >&2
    exit 1
  fi
  printf '%s\n' \
    "The CustomResourceDefinition \"cluster\" is invalid: $cost" \
    'spec.validation.openAPIV3Schema: Forbidden: estimated rule cost exceeds budget for the entire schema' > "$tmp/case"
  cel_namespace_cost_error "$tmp/case" || exit 1
  exit 0
fi

: "${RUNNER_TEMP:?RUNNER_TEMP is required}"
: "${GITHUB_RUN_ID:?GITHUB_RUN_ID is required}"
: "${GITHUB_RUN_ATTEMPT:?GITHUB_RUN_ATTEMPT is required}"
logs="$RUNNER_TEMP/ha-v1alpha2-contract"
mkdir -p "$logs"
nonce=$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')
[ "${#nonce}" -eq 16 ] || { echo 'random nonce unavailable' >&2; exit 1; }
cluster="ha-contract-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}-${nonce}"
context="kind-$cluster"
namespace="ha-contract-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"
kubeconfig="$RUNNER_TEMP/ha-contract-$nonce.kubeconfig"
tokenfile="$RUNNER_TEMP/ha-contract-$nonce.token"
cafile="$RUNNER_TEMP/ha-contract-$nonce.ca"
owned=0

cleanup() {
  result=$?
  trap - EXIT HUP INT TERM
  if [ "$owned" -eq 1 ]; then
    kubectl --kubeconfig "$kubeconfig" --context "$context" get crd -o wide > "$logs/crds.txt" 2>&1 || :
    kubectl --kubeconfig "$kubeconfig" --context "$context" -n "$namespace" get rhizaclusters -o yaml > "$logs/resources.yaml" 2>&1 || :
    if ! kind delete cluster --name "$cluster" > "$logs/delete.txt" 2>&1; then
      echo "failed to delete owned cluster $cluster; see delete.txt" >&2
      result=1
    fi
    if ! kind get clusters > "$logs/clusters-after.txt" 2>&1; then
      echo "could not verify cleanup of owned cluster $cluster; see clusters-after.txt" >&2
      result=1
    elif grep -Fx "$cluster" "$logs/clusters-after.txt" >/dev/null; then
      echo "owned cluster remains: $cluster" >&2
      result=1
    fi
  fi
  # The kubeconfig contains credentials and must not be uploaded.
  rm -f "$kubeconfig" "$tokenfile" "$cafile"
  if [ -e "$kubeconfig" ] || [ -e "$tokenfile" ] || [ -e "$cafile" ]; then
    echo "credential cleanup incomplete for contract $nonce" >&2
    result=1
  fi
  exit "$result"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
kind version > "$logs/versions.txt"
kubectl version --client >> "$logs/versions.txt"
kind get clusters > "$logs/clusters-before.txt"
if grep -Fx "$cluster" "$logs/clusters-before.txt" >/dev/null; then
  echo "refusing existing cluster $cluster" >&2
  exit 1
fi
owned=1
if ! kind create cluster --name "$cluster" --kubeconfig "$kubeconfig" --wait 120s > "$logs/create-cluster.txt" 2>&1; then
  echo "cluster creation failed; cleaning up the exact preflight-absent cluster $cluster" | tee "$logs/partial-cluster.txt" >&2
  exit 1
fi
k() { kubectl --kubeconfig "$kubeconfig" --context "$context" --request-timeout=30s "$@"; }
k version >> "$logs/versions.txt"
k create namespace "$namespace" > "$logs/namespace.txt" 2>&1
# Same API server and schema: preserve the original failure, then qualify the
# corrected spelling. This observes compilation rejection, not numeric MaxCost.
sed 's/self.status.authority.pendingRequest.reservation.__namespace__/self.status.authority.pendingRequest.reservation.namespace/g; s/self.status.authority.owner.__namespace__/self.status.authority.owner.namespace/g' deploy/operator/cluster-crd.yaml > "$logs/cel-original-namespace-crd.yaml"
if k apply --validate=strict --dry-run=server -f "$logs/cel-original-namespace-crd.yaml" > "$logs/cel-original-namespace.txt" 2>&1; then
  echo 'original namespace selectors unexpectedly compiled; inspect the pinned API environment' >&2
  exit 1
fi
if ! cel_namespace_cost_error "$logs/cel-original-namespace.txt"; then
  cat "$logs/cel-original-namespace.txt" >&2
  echo 'original CRD failed for a different reason, not the expected CEL cost rejection' >&2
  exit 1
fi
k apply --validate=strict --dry-run=server -f deploy/operator/cluster-crd.yaml > "$logs/cel-fixed-namespace.txt" 2>&1
k apply --validate=strict -f deploy/operator/cluster-crd.yaml > "$logs/apply-crds.txt" 2>&1
k wait --for=condition=Established --timeout=90s crd/rhizaclusters.rhiza.mrchypark.dev > "$logs/established.txt" 2>&1

ok() {
  label=$1; shift
  if ! k "$@" > "$logs/$label.txt" 2>&1; then cat "$logs/$label.txt" >&2; return 1; fi
}
reject() {
  label=$1; expected=$2; shift 2
  if k "$@" > "$logs/$label.txt" 2>&1; then echo "unexpected acceptance: $label" >&2; return 1; fi
  if ! admission_error "$logs/$label.txt" "$expected"; then
    echo "not an admission rejection: $label" >&2; cat "$logs/$label.txt" >&2; return 1
  fi
}
cluster_json() {
  printf '{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","metadata":{"name":"%s","namespace":"%s"},"spec":{"logicalID":"test","replicas":%s,"workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"example.invalid/app"}]}}}%s}}' "$1" "$namespace" "$2" "$3"
}
cluster_json cluster 3 '' > "$logs/cluster.json"
ok cluster-create create --validate=strict -f "$logs/cluster.json"
reject genesis-retrofit 'genesisIntent' patch rhizacluster cluster -n "$namespace" --type=merge -p '{"spec":{"genesisIntent":"Create"}}'
cluster_json genesis-admission 3 ',"genesisIntent":"Create","applicationProtocol":"rhiza-managed-request-append-only/v1"' > "$logs/genesis-admission.json"
ok genesis-create create --validate=strict -f "$logs/genesis-admission.json"
for retired in empty mixed request graph; do
  case "$retired" in
    empty) protocol='' ;;
    mixed) protocol=rhiza-managed-sql-kv/v1 ;;
    request) protocol=rhiza-managed-request/v1 ;;
    graph) protocol=rhiza-managed-request-graph/v1 ;;
  esac
  cluster_json "retired-profile-$retired" 3 ",\"genesisIntent\":\"Create\",\"applicationProtocol\":\"$protocol\"" > "$logs/retired-profile-$retired.json"
  reject "retired-profile-$retired" 'applicationProtocol' create --validate=strict --dry-run=server -f "$logs/retired-profile-$retired.json"
done
reject genesis-remove 'genesisIntent' patch rhizacluster genesis-admission -n "$namespace" --type=merge -p '{"spec":{"genesisIntent":null}}'
reject genesis-change 'genesisIntent' patch rhizacluster genesis-admission -n "$namespace" --type=merge -p '{"spec":{"genesisIntent":"other"}}'
ok genesis-mutable-spec patch rhizacluster genesis-admission -n "$namespace" --type=merge -p '{"spec":{"automaticRecovery":"A"}}'
reject cluster-logical 'logicalID is immutable' patch rhizacluster cluster -n "$namespace" --type=merge -p '{"spec":{"logicalID":"other"}}'
reject cluster-scale-before-genesis 'replicas cannot change before genesis' patch rhizacluster cluster -n "$namespace" --type=merge -p '{"spec":{"replicas":5}}'
cluster_json legacy 3 '' | sed 's/"replicas":/"voterCount":/' > "$logs/legacy.json"
reject cluster-legacy-size 'voterCount' create --validate=strict --dry-run=server -f "$logs/legacy.json"
reject cluster-container-name 'container identities are immutable' patch rhizacluster cluster -n "$namespace" --type=merge -p '{"spec":{"workload":{"podTemplate":{"spec":{"containers":[{"name":"other","image":"example.invalid/app"}]}}}}}'
reject cluster-container-image 'new or changed container images' patch rhizacluster cluster -n "$namespace" --type=merge -p '{"spec":{"workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"other"}]}}}}}'
reject cluster-container-list 'new or changed container images' patch rhizacluster cluster -n "$namespace" --type=merge -p '{"spec":{"workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"example.invalid/app"},{"name":"extra","image":"example.invalid/app"}]}}}}}'
ok cluster-container-add patch rhizacluster cluster -n "$namespace" --type=merge -p '{"spec":{"workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"example.invalid/app"},{"name":"extra","image":"example.invalid/helper@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}}}}}'
ok cluster-container-remove patch rhizacluster cluster -n "$namespace" --type=merge -p '{"spec":{"workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"example.invalid/app"}]}}}}}'
ok cluster-status patch rhizacluster cluster -n "$namespace" --subresource=status --type=merge -p '{"status":{"authority":{"everApplicationReserved":false,"opaque":"keep"}}}'
ok cluster-metadata patch rhizacluster cluster -n "$namespace" --type=merge -p '{"metadata":{"labels":{"test":"updated"}}}'
ok cluster-authority get rhizacluster cluster -n "$namespace" -o jsonpath='{.status.authority.opaque}'
[ "$(cat "$logs/cluster-authority.txt")" = keep ] || { echo 'cluster status authority lost' >&2; exit 1; }
ok cluster-defaults get rhizacluster cluster -n "$namespace" -o jsonpath='{.spec.automaticRecovery}{" "}{.spec.provisionalRetentionSeconds}{" "}{.spec.deletionPolicy}'
if [ "$(cat "$logs/cluster-defaults.txt")" != 'OFF 172800 Orphan' ]; then echo 'cluster defaults mismatch' >&2; exit 1; fi
for voters in 2 64 65; do
  cluster_json "voters-$voters" "$voters" '' > "$logs/voters-$voters.json"
  if [ "$voters" = 64 ]; then ok voters-64 create --validate=strict --dry-run=server -f "$logs/voters-$voters.json"; else reject "voters-$voters" 'spec.replicas' create --validate=strict --dry-run=server -f "$logs/voters-$voters.json"; fi
done
cluster_json unknown 3 '' | sed 's/"containers":/"securityContext":{},"containers":/' > "$logs/security-context.json"
reject security-context 'spec.workload.podTemplate.spec.securityContext' create --validate=strict --dry-run=server -f "$logs/security-context.json"
cluster_json command 3 '' | sed 's/"image":"example.invalid\/app"/"image":"example.invalid\/app","command":["x"]/' > "$logs/command.json"
ok command create --validate=strict --dry-run=server -f "$logs/command.json"
if k get --raw "/apis/rhiza.mrchypark.dev/v1alpha1" > "$logs/v1alpha1.txt" 2>&1; then
  echo 'unexpected v1alpha1 endpoint' >&2; exit 1
fi
if ! grep -F 'Error from server (NotFound)' "$logs/v1alpha1.txt" >/dev/null; then
  echo 'v1alpha1 check did not return NotFound' >&2; cat "$logs/v1alpha1.txt" >&2; exit 1
fi

# Administrative test fixtures only; this is not an authority genesis protocol.
for name in status-contract authority-contract missing-authority; do
  cluster_json "$name" 3 '' > "$logs/$name.json"
  ok "$name-create" create --validate=strict -f "$logs/$name.json"
done
authority_uid=$(k get rhizacluster authority-contract -n "$namespace" -o jsonpath='{.metadata.uid}')
: "${authority_uid:?}"
ok authority-contract-seed patch rhizacluster authority-contract -n "$namespace" --subresource=status --type=merge -p "{\"status\":{\"authority\":{\"owner\":{\"namespace\":\"$namespace\",\"name\":\"authority-contract\",\"uid\":\"$authority_uid\",\"logicalID\":\"test\"},\"generation\":2,\"binding\":{\"deploymentUID\":\"deployment\",\"storageID\":\"storage\"},\"pendingWrite\":false,\"everApplicationReserved\":false,\"evidence\":{\"host\":\"before\"},\"receipt\":{\"opaque\":\"keep\"}},\"other\":{\"opaque\":\"keep\"}}}"
cluster_json genesis-contract 3 ',"genesisIntent":"Create","applicationProtocol":"rhiza-managed-request-append-only/v1"' > "$logs/genesis-contract.json"
ok genesis-contract-create create --validate=strict -f "$logs/genesis-contract.json"
uid=$(k get rhizacluster status-contract -n "$namespace" -o jsonpath='{.metadata.uid}')
[ -n "$uid" ] || exit 1
ok status-contract-seed patch rhizacluster status-contract -n "$namespace" --subresource=status --type=merge -p "{\"status\":{\"authority\":{\"owner\":{\"namespace\":\"$namespace\",\"name\":\"status-contract\",\"uid\":\"$uid\",\"logicalID\":\"test\"},\"generation\":2,\"binding\":{\"deploymentUID\":\"deployment\",\"storageID\":\"storage\"},\"pendingWrite\":false,\"everApplicationReserved\":false,\"transition\":null,\"receipt\":{\"opaque\":\"keep\"}},\"other\":{\"opaque\":\"keep\"}}}"
k -n "$namespace" create serviceaccount phase2-contract > "$logs/serviceaccount.txt" 2>&1
k -n "$namespace" apply -f - > "$logs/role.txt" 2>&1 <<EOF
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: phase2-contract
  namespace: $namespace
rules:
- apiGroups: ["apps"]
  resources: ["deployments"]
  verbs: ["get", "list", "create"]
- apiGroups: ["apps"]
  resources: ["replicasets"]
  verbs: ["get"]
- apiGroups: [""]
  resources: ["pods"]
  verbs: ["get", "list"]
- apiGroups: [""]
  resources: ["secrets"]
  verbs: ["get"]
- apiGroups: [""]
  resources: ["serviceaccounts"]
  resourceNames: ["rhiza-managed-host"]
  verbs: ["get"]
# Controlled Pod status and Secret setup use the CI administrator kubeconfig,
# never this operator ServiceAccount. In particular, no pods/status writes.
- apiGroups: ["rhiza.mrchypark.dev"]
  resources: ["rhizaclusters"]
  verbs: ["get", "list"]
- apiGroups: ["rhiza.mrchypark.dev"]
  resources: ["rhizaclusters/status"]
  verbs: ["update"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: phase2-contract
  namespace: $namespace
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: phase2-contract
subjects:
- kind: ServiceAccount
  name: phase2-contract
  namespace: $namespace
EOF
k -n "$namespace" create token phase2-contract --duration=10m > "$tokenfile"
k config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' | base64 -d > "$cafile"
server=$(k config view --raw --minify -o jsonpath='{.clusters[0].cluster.server}')
status_uid=$(k get rhizacluster status-contract -n "$namespace" -o jsonpath='{.metadata.uid}')
missing_uid=$(k get rhizacluster missing-authority -n "$namespace" -o jsonpath='{.metadata.uid}')
genesis_uid=$(k get rhizacluster genesis-contract -n "$namespace" -o jsonpath='{.metadata.uid}')
: "${server:?}" "${status_uid:?}" "${missing_uid:?}" "${genesis_uid:?}" "${authority_uid:?}"
[ -s "$tokenfile" ] && [ -s "$cafile" ] || exit 1
export RHIZA_CONTRACT_REQUIRED=1 RHIZA_CONTRACT_SERVER="$server" RHIZA_CONTRACT_CA="$cafile" RHIZA_CONTRACT_TOKEN="$tokenfile" RHIZA_CONTRACT_NAMESPACE="$namespace" RHIZA_CONTRACT_STATUS_UID="$status_uid" RHIZA_CONTRACT_MISSING_UID="$missing_uid"
export RHIZA_CONTRACT_LOG_DIR="$logs"
export RHIZA_CONTRACT_GENESIS_UID="$genesis_uid" RHIZA_CONTRACT_KUBECONFIG="$kubeconfig" RHIZA_CONTRACT_CONTEXT="$context"
export RHIZA_CONTRACT_AUTHORITY_UID="$authority_uid"
go test ./pkg/operator -run '^TestV1Alpha2(Status|Authority|Genesis|Initializer|Repair|ReplicaScale)APIServerContract$|^TestRepairIntegerBoundAPIServerContract$|^TestAuthorityV1Alpha2HistoricalUnknownRemainsReadOnly$|^TestApplicationInitHistoricalUnusedCannotActivateRetiredProfile$|^TestGenesisRetiredProfilesRejectBeforeKubernetes$' -count=1 -timeout=60s
reject genesis-receipt-remove 'genesis receipt cannot be removed or changed and requires authority' patch rhizacluster genesis-contract -n "$namespace" --subresource=status --type=merge -p '{"status":{"genesis":null}}'
reject genesis-receipt-change 'genesis receipt cannot be removed or changed and requires authority' patch rhizacluster genesis-contract -n "$namespace" --subresource=status --type=merge -p '{"status":{"genesis":{"logicalID":"different"}}}'
reject genesis-status-wipe 'genesis receipt cannot be removed or changed and requires authority' patch rhizacluster genesis-contract -n "$namespace" --subresource=status --type=merge -p '{"status":null}'
reject genesis-authority-remove 'genesis receipt cannot be removed or changed and requires authority' patch rhizacluster genesis-contract -n "$namespace" --subresource=status --type=merge -p '{"status":{"authority":null}}'

# Test admission of a first bootstrap, not edits to an immutable live plan.
# Reuse the three-voter fixture's shape for server dry-runs only; the API
# server checks the schema, not the operator's bootstrap digest.
admission_uid=$(k get rhizacluster genesis-admission -n "$namespace" -o jsonpath='{.metadata.uid}')
: "${admission_uid:?}"
k get rhizacluster genesis-contract -n "$namespace" -o json > "$logs/genesis-fixture.json"
for mode in before-ack async unsupported; do
  patch=$(jq -ec --arg mode "$mode" --arg uid "$admission_uid" '
    .status | {status:{
      genesis:(.genesis | .ownerUID=$uid),
      applicationInit:{state:"Unused",plan:(.applicationInit.plan | .clusterUID=$uid)},
      authority:{everApplicationReserved:false},
      bootstrapPlan:(.bootstrapPlan | .durability=$mode)
    }}' "$logs/genesis-fixture.json")
  set -- patch rhizacluster genesis-admission -n "$namespace" --subresource=status --type=merge --dry-run=server -p "$patch" -o json
  if [ "$mode" = unsupported ]; then
    reject "bootstrap-$mode" 'status.bootstrapPlan.durability: Unsupported value' "$@"
  else
    ok "bootstrap-$mode" "$@"
    jq -e --arg mode "$mode" '.status.bootstrapPlan.durability==$mode' "$logs/bootstrap-$mode.txt" >/dev/null
  fi
done
