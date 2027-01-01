#!/bin/sh
# Only a fresh, runner-owned Kind cluster. No registry push, external cluster
# credentials, image inputs or caller-selected chaos targets.
set -eu
umask 077
[ "${GITHUB_ACTIONS:-}" = true ] && [ "${RHIZA_RUNNER:-}" = github-hosted ] || exit 2
case "$GITHUB_EVENT_NAME:$GITHUB_REF" in
  workflow_dispatch:*|push:refs/heads/feature/graph-managed-040) ;;
  push:refs/heads/feature/async-handoff-tls) [ "${RHIZA_GUARD_SCENARIO:-}" = handoff-async ] || exit 2 ;;
  *) exit 2 ;;
esac
[ "$(git rev-parse HEAD)" = "$GITHUB_SHA" ]
git diff --quiet HEAD --
export RHIZA_GUARD_SCENARIO="${RHIZA_GUARD_SCENARIO:-quorum}"
case "$RHIZA_GUARD_SCENARIO" in
  rolling|bluegreen) chaos_kind= ;;
  quorum|handoff-async) chaos_kind=networkchaos ;;
  restart-before-ack|restart-async) chaos_kind=podchaos ;;
  *) exit 2 ;;
esac
cluster="rhiza-guard-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
printf '%s\n' "$cluster" | grep -Eq '^rhiza-guard-[0-9]+-[0-9]+$'
case "$RUNNER_TEMP" in /*) ;; *) exit 2 ;; esac
logs=$RUNNER_TEMP/guard-quorum-evidence
private=$RUNNER_TEMP/$cluster
mkdir "$logs" "$private"
export KUBECONFIG="$private/kubeconfig" KIND_EXPERIMENTAL_PROVIDER=docker
k() { kubectl --kubeconfig "$KUBECONFIG" --context "kind-$cluster" --request-timeout=200s "$@"; }
created=false
uid=
image="localhost/$cluster:ci"
reference="localhost/$cluster-reference:ci"
next="localhost/$cluster-next:ci"
next_built=
built=
reference_built=
stage() {
  phase=$1
  printf 'kind phase=%s\n' "$phase" | tee -a "$logs/phases.txt"
}
stage preflight
cleanup() {
  rc=$?
  trap - EXIT INT TERM HUP
  set +e
  if [ "$rc" != 0 ] && [ -s "$KUBECONFIG" ]; then
    printf 'Kind failed at %s\n' "$phase" >&2
    k --request-timeout=10s get pods -A -o json |
      jq '[.items[]|{ns:.metadata.namespace,pod:.metadata.name,node:.spec.nodeName,phase:.status.phase,
        containers:[(.status.initContainerStatuses[]?,.status.containerStatuses[]?) |
          {name,ready,restartCount,imageID,waiting:.state.waiting.reason,exit:.state.terminated.exitCode}]}]' > "$logs/failure-pods.json"
    k --request-timeout=10s get events -A -o json |
      jq '[.items[]|select(.type=="Warning")|{ns:.metadata.namespace,name:.involvedObject.name,reason,count}]' > "$logs/warnings.json"
  fi
  if [ -n "$uid" ]; then
    if [ "$(k get namespace "$cluster" -o jsonpath='{.metadata.uid}')" = "$uid" ]; then
      k -n "$cluster" get pods -o wide > "$logs/pods.txt" || rc=1
      if [ -n "$chaos_kind" ]; then
        k -n "$cluster" get "$chaos_kind" -o json | jq -e '.items==[]' >/dev/null || rc=1
      fi
      jq -n --arg uid "$uid" '{apiVersion:"v1",kind:"DeleteOptions",preconditions:{uid:$uid}}' |
        k delete --raw "/api/v1/namespaces/$cluster" -f - >/dev/null || rc=1
      k wait --for=delete "namespace/$cluster" --timeout=100s || rc=1
      k get namespace "$cluster" --ignore-not-found -o name > "$private/check" && [ ! -s "$private/check" ] || rc=1
    else
      rc=1
    fi
  fi
  if [ "$created" = true ]; then
    kind delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG" || rc=1
    kind get clusters > "$logs/after.txt" || rc=1
    if grep -Fxq "$cluster" "$logs/after.txt"; then rc=1; fi
    docker ps -aq --filter "label=io.x-k8s.kind.cluster=$cluster" > "$private/check" && [ ! -s "$private/check" ] || rc=1
  fi
  remove_image() {
    [ -n "$2" ] || return 0
    [ "$(docker image inspect -f '{{.Id}}' "$1")" = "$2" ] && docker image rm "$1" || rc=1
    docker image ls -q "$1" > "$private/check" && [ ! -s "$private/check" ] || rc=1
  }
  remove_image "$next" "$next_built"
  remove_image "$reference" "$reference_built"
  remove_image "$image" "$built"
  case "$private" in "$RUNNER_TEMP"/rhiza-guard-*) rm -rf "$private" || rc=1 ;; *) rc=1 ;; esac
  [ ! -e "$private" ] || rc=1
  printf 'phase=%s\nnamespace_uid=%s\nfinal_exit=%s\n' "$phase" "$uid" "$rc" > "$logs/final.txt" || rc=1
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 1' INT TERM HUP
kind get clusters > "$logs/before.txt"
if grep -Fxq "$cluster" "$logs/before.txt"; then exit 1; fi
for ref in "$image" "$reference" "$next"; do
  docker image ls -q "$ref" > "$private/check"
  test ! -s "$private/check"
done
stage build
docker build --platform linux/amd64 --provenance=false --label "org.opencontainers.image.revision=$GITHUB_SHA" \
  -t "$image" -f Dockerfile.operator .
built=$(docker image inspect -f '{{.Id}}' "$image")
test -n "$built"
docker build --platform linux/amd64 --provenance=false --label "org.opencontainers.image.revision=$GITHUB_SHA" \
  -t "$reference" -f Dockerfile.operator --target managed-reference .
reference_built=$(docker image inspect -f '{{.Id}}' "$reference")
test -n "$reference_built"
test "$reference_built" != "$built"
set -- "$image" "$reference"
if [ -z "$chaos_kind" ]; then
  # Build a different executable with a startup marker. Never edit the
  # checkout or ship the test marker in either production image.
  awk -v scenario="$RHIZA_GUARD_SCENARIO" '{print} $0=="FROM builder AS reference-builder" {
    if (scenario=="bluegreen") {
      while ((getline line < "scripts/testdata/guard-bluegreen/incompatible.Dockerfile")>0) {print line; extra++}
      if (!extra) exit 1
    }
    print "COPY scripts/testdata/guard-rolling/revision.go ./cmd/rhiza-ha-init/rolling_revision.go"; n++
  } END {if (n!=1) exit 1}' Dockerfile.operator > "$private/next.Dockerfile"
  docker build --platform linux/amd64 --provenance=false --label "org.opencontainers.image.revision=$GITHUB_SHA" \
    -t "$next" -f "$private/next.Dockerfile" --target managed-reference .
  next_built=$(docker image inspect -f '{{.Id}}' "$next")
  test -n "$next_built"
  test "$next_built" != "$reference_built"
  set -- "$@" "$next"
fi
docker save "$@" -o "$private/image.tar"
stage create-kind
created=true
kind create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --wait 180s --config=- <<'KIND'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - role: worker
    labels: {rhiza-ci-worker: "true"}
  - role: worker
    labels: {rhiza-ci-worker: "true"}
  - role: worker
    labels: {rhiza-ci-worker: "true"}
KIND
k wait --for=condition=Ready node --all --timeout=180s
k get nodes -o json | jq -e '.items | select(length==4) | map({name:.metadata.name,uid:.metadata.uid})' > "$logs/nodes.json"
# Use the imported descriptor, NOT the Docker config ID, as the workload pin.
ctr() { docker exec -i "$node" ctr -n k8s.io "$@"; }
digest_of() {
  ctr images ls </dev/null | awk -v ref="$1" '$1==ref {print $3}' | grep -E '^sha256:[a-f0-9]{64}$'
}
verify_import() {
  digest=$(digest_of "$1")
  pin="${1%:ci}@$digest"
  [ -z "$3" ] || [ "$3" = "$pin" ]
  ctr images ls -q </dev/null > "$private/list"
  if ! grep -Fxq "$pin" "$private/list"; then ctr images tag "$1" "$pin" </dev/null; fi
  [ "$(digest_of "$pin")" = "$digest" ]
  docker exec "$node" crictl inspecti "$pin" | jq -e --arg pin "$pin" --arg built "$2" '
    .status.id==$built and (.status.repoDigests|index($pin)!=null)' >/dev/null
  printf '%s %s %s %s\n' "$node" "$GITHUB_SHA" "$pin" "$2" >> "$logs/images.txt"
}
operator_pin=
reference_pin=
next_pin=
stage image-import
for node in "$cluster-worker" "$cluster-worker2" "$cluster-worker3" "$cluster-control-plane"; do
  docker exec "$node" test -S /run/containerd/containerd.sock
  ctr images import - < "$private/image.tar"
  verify_import "$image" "$built" "$operator_pin"
  operator_pin=$pin
  verify_import "$reference" "$reference_built" "$reference_pin"
  reference_pin=$pin
  if [ -z "$chaos_kind" ]; then
    verify_import "$next" "$next_built" "$next_pin"
    next_pin=$pin
  fi
done
stage crds-rbac
k create -f deploy/operator/cluster-crd.yaml
k wait --for=condition=Established crd/rhizaclusters.rhiza.mrchypark.dev --timeout=90s
uid=$(k create namespace "$cluster" -o jsonpath='{.metadata.uid}')
test -n "$uid"
# The namespace-only driver deliberately drops ClusterRoles. Bind only the
# repository's review/node-reader permissions in this disposable cluster.
yq -N -o=json -I=0 '.' deploy/operator/rbac.yaml deploy/operator/guarded-recovery-rbac.yaml |
  jq -se --arg ns "$cluster" '
    map(select(.kind=="ClusterRole" or .kind=="ClusterRoleBinding") |
      if .kind=="ClusterRoleBinding" then .subjects[].namespace=$ns else . end)
    | select(length==4) | {apiVersion:"v1",kind:"List",items:.}' > "$private/cluster.json"
k create -f "$private/cluster.json"
# Install the shipped scale guard only in this disposable cluster and scope
# both the admission binding and its operator exception to the test namespace.
yq -N -o=json -I=0 '.' deploy/operator/replica-protection.yaml |
  jq -se --arg ns "$cluster" '
    select(map(.kind)|sort==["ValidatingAdmissionPolicy","ValidatingAdmissionPolicyBinding"]) |
    map(if .kind=="ValidatingAdmissionPolicyBinding" then
      .spec.matchResources.namespaceSelector.matchLabels["kubernetes.io/metadata.name"]=$ns
    else
      .spec.validations[].expression |= gsub("system:serviceaccount:rhiza:rhiza-operator";"system:serviceaccount:"+$ns+":rhiza-operator")
    end) | {apiVersion:"v1",kind:"List",items:.}' > "$private/replica-protection.json"
k create -f "$private/replica-protection.json"
if [ -z "$chaos_kind" ]; then
  export RHIZA_GUARD_NEXT_IMAGE="$next_pin"
else
stage chaos-install
curl -fsS --max-time 60 https://charts.chaos-mesh.org/chaos-mesh-2.8.7.tgz -o "$private/chart.tgz"
printf '%s  %s\n' c963e0f4ed2e30c1c7e236477f1c31fcf988b171991801bbe392546948436d38 "$private/chart.tgz" | sha256sum --check
k create namespace guard-chaos
# In Chaos Mesh 2.8.7 controllers/common/fx.go, Bootstrap returns on the
# first disabled *-records entry in an unordered group. Keep all 14 for both
# scenarios. Only the selected kind gets the steps leading to records.Step.
controllers=$(jq -cn --arg kind "$chaos_kind" '
  (["awschaos","azurechaos","blockchaos","dnschaos","gcpchaos","httpchaos","iochaos",
    "jvmchaos","kernelchaos","networkchaos","physicalmachinechaos","podchaos","stresschaos","timechaos"]
   | map(.+"-records")) +
  (["initFinalizers","desiredphase","condition","cleanFinalizers"] | map($kind+"-"+.)) +
  (if $kind=="networkchaos" then ["podnetworkchaos"] else [] end)')
webhooks=$(jq -cn --arg kind "$chaos_kind" '[$kind]')
helm template guard "$private/chart.tgz" --namespace guard-chaos --include-crds --no-hooks \
  --set clusterScoped=false --set-string controllerManager.targetNamespace="$cluster" \
  --set controllerManager.replicaCount=1,controllerManager.leaderElection.enabled=false,controllerManager.enableFilterNamespace=false \
  --set-json "controllerManager.enabledControllers=$controllers" \
  --set-json "controllerManager.enabledWebhooks=$webhooks" --set-json "webhook.CRDS=$webhooks" \
  --set dashboard.create=false,dnsServer.create=false,prometheus.create=false,bpfki.create=false,enableProfiling=false \
  --set chaosDaemon.runtime=containerd,chaosDaemon.socketPath=/run/containerd/containerd.sock,chaosDaemon.privileged=true > "$private/chart.yaml"
yq -o=json -I=0 'select(.kind != null)' "$private/chart.yaml" > "$private/chart.jsonl"
jq -se --arg ns "$cluster" --arg kind "$chaos_kind" --argjson controllers "$controllers" '
  map(select(.metadata.labels["app.kubernetes.io/component"]!="chaos-dashboard" and .metadata.name!="chaos-mesh-validation-auth") |
    if (.kind|endswith("WebhookConfiguration")) then
      .webhooks[].namespaceSelector={matchLabels:{"kubernetes.io/metadata.name":$ns}}
    elif $kind=="podchaos" and .kind=="DaemonSet" and .metadata.name=="chaos-daemon" then
      .spec.template.spec |= (.hostPID=false |
        .containers[0].securityContext={privileged:false,allowPrivilegeEscalation:false,capabilities:{drop:["ALL"]}} |
        (.containers[0].volumeMounts,.volumes) |= map(select(.name!="sys-path" and .name!="lib-modules")))
    elif .kind=="ClusterRole" and (.metadata.name|endswith("-target-namespace")) then
      .rules=[
        {apiGroups:[""],resources:["pods"],verbs:["get","list","watch"]},
        {apiGroups:[""],resources:["events"],verbs:["get","list","watch","create","patch"]},
        {apiGroups:["chaos-mesh.org"],resources:["*"],verbs:["get","list","watch"]},
        {apiGroups:["chaos-mesh.org"],resources:(if $kind=="podchaos" then ["podchaos","podchaos/status","podchaos/finalizers"] else ["networkchaos","networkchaos/status","networkchaos/finalizers","podnetworkchaos","podnetworkchaos/status","podnetworkchaos/finalizers"] end),verbs:["get","list","watch","create","update","patch","delete"]}
      ]
    else . end) |
  select([.[]|select(.kind=="Deployment" and .metadata.name=="chaos-controller-manager") |
          .spec.template.spec.containers[].env[]? | select(.name=="ENABLED_CONTROLLERS") | .value]
         == [($controllers|join(","))]) |
  select(($controllers|map(select(endswith("-records")))|unique|length)==14 and
         ($controllers|index("networkchaos-records"))!=null and ($controllers|index("podchaos-records"))!=null) |
  select([.[]|select(.kind|endswith("WebhookConfiguration"))]|length==2 and all(.[].webhooks[].rules[];.resources==[$kind])) |
  select(any(.[];.kind=="RoleBinding" and .metadata.namespace==$ns and (.metadata.name|endswith("-target-namespace")))) |
  {apiVersion:"v1",kind:"List",items:.}' "$private/chart.jsonl" > "$private/chaos.json"
k create -f "$private/chaos.json"
k wait --for=condition=Established "crd/$chaos_kind.chaos-mesh.org" --timeout=90s
if [ "$chaos_kind" = networkchaos ]; then
  k wait --for=condition=Established crd/podnetworkchaos.chaos-mesh.org --timeout=90s
fi
k -n guard-chaos rollout status deployment/chaos-controller-manager --timeout=180s
k -n guard-chaos rollout status daemonset/chaos-daemon --timeout=180s
k -n guard-chaos get daemonset chaos-daemon -o json | jq -e '.status.numberReady>=3 and .status.numberReady==.status.desiredNumberScheduled' >/dev/null
fi
export RHIZA_HOST_KUBECONFIG="$KUBECONFIG" RHIZA_HOST_NAMESPACE="$cluster" RHIZA_HOST_NAMESPACE_UID="$uid"
export RHIZA_RELEASE_IMAGE="$operator_pin" RHIZA_GUARD_WRITER_IMAGE="$reference_pin" RHIZA_GUARD_NAMESPACE_FINALIZER=caller-verified
export RHIZA_GUARD_MODE=ci RHIZA_MANAGED_FIXTURE_CASE=graph
stage recovery-test
sh scripts/guard-recovery-ci.sh
stage cleanup
