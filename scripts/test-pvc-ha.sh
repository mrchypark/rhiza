#!/bin/sh
# CI only. One Kind node with dynamic local-path claims, not node-loss recovery.
set -eu
umask 077
[ "${GITHUB_ACTIONS:-}" = true ] && [ "${RHIZA_RUNNER:-}" = github-hosted ] || exit 2
case "$GITHUB_EVENT_NAME:$GITHUB_REF" in
  workflow_dispatch:*|push:refs/heads/feature/pvc-ha) ;;
  *) exit 2 ;;
esac
[ "$(git rev-parse HEAD)" = "$GITHUB_SHA" ]
logs="$RUNNER_TEMP/pvc-ha"
mkdir "$logs"
echo "$GITHUB_SHA" > "$logs/head"
private=$(mktemp -d "$RUNNER_TEMP/pvc-private.XXXXXX")
export KUBECONFIG="$private/kubeconfig"
cluster="pvc-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
namespace=rhiza
control=chaos-control
release=pvc-chaos
image="rhiza-operator:$cluster"
app="rhiza-embedded-app:$cluster"
created=false
k() { kubectl --context "kind-$cluster" "$@"; }
ns() { k -n "$namespace" "$@"; }
chaos_k() { ns "$@"; }
chaos_scope_guard() {
  [ "$(ns get rhizacluster example -o jsonpath='{.metadata.uid}')" = "$uid" ]
}
cleanup() {
  result=$?
  trap - EXIT INT TERM
  set +e
  if [ "$created" = true ]; then
    if [ "$result" != 0 ]; then
      ns get sts,pods,pvc -o wide > "$logs/status.txt"
      ns get events --sort-by=.metadata.creationTimestamp > "$logs/events.txt"
      ns logs deployment/rhiza-operator --tail=100 > "$logs/operator.log" 2>&1
      ns logs -l rhiza.mrchypark.dev/cluster-uid --prefix --all-containers --tail=100 > "$logs/voters.log" 2>&1
    fi
    kind delete cluster --name "$cluster" > "$logs/delete.txt" 2>&1 || result=1
    kind get clusters > "$logs/remaining.txt" || result=1
    if grep -Fxq "$cluster" "$logs/remaining.txt"; then result=1; fi
    for tag in "$image" "$app"; do
      if docker image inspect "$tag" >/dev/null 2>&1; then docker image rm "$tag" || result=1; fi
    done
  fi
  rm -rf "$private"
  echo "$result" > "$logs/result.exit"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 1' INT TERM
. scripts/ha-managed-bootstrap-fixture.sh
. scripts/ha-managed-podchaos.sh

# Keep the same namespace-scoped, unprivileged chart profile as managed bootstrap.
kind_chaos_profile_valid() {
  jq -s -e --arg ns "$namespace" --argjson controllers "$controllers" '
    [.[]|select(.kind=="Deployment" and .metadata.name=="chaos-controller-manager")|.spec.template.spec.containers[]|select(.name=="chaos-mesh")|.env|map(select(has("value"))|{key:.name,value:.value})|from_entries] as $envs |
    ($envs|length)==1 and $envs[0].ENABLED_CONTROLLERS==($controllers|join(",")) and
    $envs[0].CLUSTER_SCOPED=="false" and $envs[0].TARGET_NAMESPACE==$ns and ($ns|length)>0 and
    $envs[0].ENABLE_FILTER_NAMESPACE=="false" and $envs[0].ENABLED_WEBHOOKS=="podchaos" and
    ([.[]|select(.kind=="RoleBinding" and (.metadata.name|endswith("-chaos-controller-manager-target-namespace")))]|length==1 and .[0].metadata.namespace==$ns and .[0].roleRef.kind=="ClusterRole" and .[0].roleRef.name==.[0].metadata.name) and
    all(.[]|select(.kind=="ClusterRoleBinding");(.roleRef.name|endswith("-chaos-controller-manager-target-namespace"))|not) and
    any(.[];.kind=="DaemonSet" and .metadata.name=="chaos-daemon" and .spec.template.spec.hostPID==false and
      .spec.template.spec.containers[0].securityContext=={privileged:false,allowPrivilegeEscalation:false,capabilities:{drop:["ALL"]}} and
      any(.spec.template.spec.volumes[]; .name=="socket-path" and .hostPath.path=="/run/containerd") and
      any(.spec.template.spec.containers[0].volumeMounts[]; .name=="socket-path" and .mountPath=="/host-run") and
      ((.spec.template.spec.containers[0].command|index("--runtime-socket-path")) as $socketArg |
        $socketArg!=null and .spec.template.spec.containers[0].command[$socketArg+1]=="/host-run/containerd.sock") and
      all(.spec.template.spec.volumes[]; .hostPath.path!="/sys" and .hostPath.path!="/lib/modules")) and
    all(.[];.metadata.labels["app.kubernetes.io/component"]!="chaos-dashboard" and .metadata.labels["app.kubernetes.io/component"]!="dns-server")
  ' "$1" >/dev/null
}
install_kind_chaos() {
  command -v helm >/dev/null && command -v yq >/dev/null
  helm version --short > "$logs/helm-version.txt"
  yq --version > "$logs/yq-version.txt"
  controllers='["awschaos-records","azurechaos-records","blockchaos-records","dnschaos-records","gcpchaos-records","httpchaos-records","iochaos-records","jvmchaos-records","kernelchaos-records","networkchaos-records","physicalmachinechaos-records","podchaos-records","stresschaos-records","timechaos-records","podchaos-initFinalizers","podchaos-desiredphase","podchaos-condition","podchaos-cleanFinalizers"]'
  docker exec "$cluster-control-plane" test -S /run/containerd/containerd.sock
  k create namespace "$control"
  helm template "$release" chaos-mesh --repo https://charts.chaos-mesh.org --version 2.8.7 --include-crds --namespace "$control" \
    --set clusterScoped=false --set controllerManager.targetNamespace="$namespace" \
    --set controllerManager.enableFilterNamespace=false --set controllerManager.replicaCount=1 \
    --set-json "controllerManager.enabledControllers=$controllers" --set-json 'controllerManager.enabledWebhooks=["podchaos"]' \
    --set dashboard.create=false --set dnsServer.create=false --set enableProfiling=false --set bpfki.create=false \
    --set chaosDaemon.runtime=containerd --set chaosDaemon.socketPath=/run/containerd/containerd.sock \
    --set chaosDaemon.privileged=false --set-json 'chaosDaemon.capabilities={"drop":["ALL"]}' > "$private/chaos-chart.yaml"
  yq -o=json -I=0 '
    select(.kind != null) |
    select(.metadata.labels."app.kubernetes.io/component" != "chaos-dashboard" and .metadata.labels."app.kubernetes.io/component" != "dns-server") |
    (select(.kind == "DaemonSet" and .metadata.name == "chaos-daemon") | .spec.template.spec.hostPID) = false |
    (select(.kind == "DaemonSet" and .metadata.name == "chaos-daemon") | .spec.template.spec.containers[0].securityContext) = {"privileged":false,"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}} |
    (select(.kind == "DaemonSet" and .metadata.name == "chaos-daemon") | .spec.template.spec.containers[0].volumeMounts) |= map(select(.name != "sys-path" and .name != "lib-modules")) |
    (select(.kind == "DaemonSet" and .metadata.name == "chaos-daemon") | .spec.template.spec.volumes) |= map(select(.name != "sys-path" and .name != "lib-modules"))
  ' "$private/chaos-chart.yaml" > "$private/chaos-render.jsonl"
  kind_chaos_profile_valid "$private/chaos-render.jsonl"
  sha256sum "$private/chaos-render.jsonl" > "$logs/chaos-manifest.sha256"
  k create -f "$private/chaos-render.jsonl" > "$logs/chaos-create.txt"
  k wait --for=condition=Established crd/podchaos.chaos-mesh.org --timeout=90s
  k -n "$control" rollout status deployment/chaos-controller-manager --timeout=180s
  k -n "$control" rollout status daemonset/chaos-daemon --timeout=180s
}

kind get clusters > "$logs/before.txt"
if grep -Fxq "$cluster" "$logs/before.txt"; then exit 1; fi
created=true
kind create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --wait 120s
docker build -f Dockerfile.operator -t "$image" .
docker build -f examples/managed-embedded-app/Dockerfile -t "$app" .
kind load docker-image --name "$cluster" "$image" "$app"
k get storageclass standard -o json | jq -e '.provisioner=="rancher.io/local-path" and .reclaimPolicy=="Delete"'
k create namespace "$namespace"
install_kind_chaos
k apply --validate=strict -f deploy/operator/cluster-crd.yaml -f deploy/operator/crd.yaml
k wait --for=condition=Established crd/rhizaclusters.rhiza.mrchypark.dev --timeout=90s
kubectl kustomize deploy/operator-managed | yq -o=json -I=0 '.' > "$private/install.jsonl"
managed_fixture_render_install "$private/install.jsonl" "$namespace" "$image" false > "$private/operator.json"
k apply --validate=strict -f "$private/operator.json"
yq '.metadata.namespace="rhiza"' deploy/operator-managed/pvc-rbac.example.yaml > "$private/pvc-rbac.yaml"
k apply --validate=strict -f "$private/pvc-rbac.yaml"
ns rollout status deployment/rhiza-operator --timeout=120s
jq -n --arg image "$image" '{InitImage:$image,PeerPort:9090,ProfileSecretName:"runtime"}' > "$private/runtime.json"
openssl rand -hex 32 | tr -d '\n' > "$private/token"
ns create secret generic runtime --from-file="$private/runtime.json" --from-file=RHIZA_PVC_PEER_TOKEN="$private/token" --dry-run=client -o json |
  jq '.immutable=true' | ns create -f -
ns create --validate=strict -f - <<EOF
apiVersion: rhiza.mrchypark.dev/v1alpha2
kind: RhizaCluster
metadata: {name: example}
spec:
  logicalID: pvc-ci
  genesisIntent: Create
  replicas: 3
  persistentVolume: {size: 1Gi, storageClassName: standard}
  runtimeProfileRef: {name: runtime}
  workload:
    podTemplate:
      spec:
        containers:
          - name: sql
            image: $app
            ports:
              - {name: http, containerPort: 8080, protocol: TCP}
              - {name: peer-quic, containerPort: 9090, protocol: UDP}
            readinessProbe:
              httpGet: {path: /readyz, port: 8080}
EOF
uid=$(ns get rhizacluster example -o json | jq -er '.metadata.uid')
tries=0
until sts=$(ns get sts -o json | jq -er --arg uid "$uid" '
  .items | select(length==1 and any(.[0].metadata.ownerReferences[]; .uid==$uid and .controller)) | .[0].metadata.name'); do
  tries=$((tries+1)); [ "$tries" -lt 60 ] || exit 1
  sleep 2
done
target="$sts-2"
snapshot() {
  ns rollout status "sts/$sts" --timeout=300s
  ns get pods -l "rhiza.mrchypark.dev/cluster-uid=$uid" -o json |
    jq -e --arg app "$app" --arg sts "$sts" '
      [.items[] | select(.metadata.deletionTimestamp==null and .spec.containers[0].image==$app and
        any(.status.conditions[]; .type=="Ready" and .status=="True")) |
        {pod:.metadata.name,uid:.metadata.uid,claim:(.spec.volumes[]|select(.name=="data").persistentVolumeClaim.claimName),
         voter:(.status.initContainerStatuses[]|select(.name=="prepare-pvc").state.terminated.message|gsub("\\s";""))}]
      | sort_by(.pod) | select(map(.pod)==[range(3)|$sts+"-"+tostring] and
        all(.[]; .claim=="data-"+.pod and (.voter|test("^[0-9a-f]{64}$"))) and (map(.voter)|unique|length)==3)
    ' > "$logs/$1-pods.json"
  ns get pvc -o json | jq -e --slurpfile pods "$logs/$1-pods.json" '
    [.items[] | select(.status.phase=="Bound") | {name:.metadata.name,uid:.metadata.uid,pv:.spec.volumeName}]
    | sort_by(.name) | select(map(.name)==($pods[0]|map(.claim)) and (map(.pv)|unique|length)==3)
  ' > "$logs/$1-claims.json"
}
sql() {
  printf '%s' "$3" | k --request-timeout=20s create --raw "/api/v1/namespaces/$namespace/pods/$1:8080/proxy/$2" -f -
}
verify() {
  for ordinal in 0 1 2; do
    sql "$sts-$ordinal" query '{"sql":"SELECT id,value FROM application_items ORDER BY id","consistency":"linearizable"}' > "$logs/$1-$ordinal.json"
    jq -e '.rows==[[1,"keep"]]' "$logs/$1-$ordinal.json"
  done
}
snapshot before
if ns scale rhizacluster/example --replicas=4 > "$logs/fixed-scale.txt" 2>&1; then
  echo 'fixed PVC accepted a replica change' >&2
  exit 1
fi
grep -E 'persistent voter configuration is immutable|replicas cannot change before genesis' "$logs/fixed-scale.txt" >/dev/null || { cat "$logs/fixed-scale.txt" >&2; exit 1; }
ns get rhizacluster example -o json | jq -e '.spec.replicas==3 and (.spec|has("applicationProtocol")|not)' >/dev/null
sql "$target" execute '{"request_id":"pvc-ack","sql":"INSERT INTO application_items (id,value) VALUES (1,?)","args":["keep"]}' > "$logs/ack.json"
managed_initial_ack_oracle "$logs/ack.json" insert_ack
verify before
old=$(jq -er '.[2].uid' "$logs/before-pods.json")
direct_chaos_fault pod-kill pod-kill "$target" "$old"
# The StatefulSet's rollout status may still describe the pre-kill replicas.
ns wait --for=create "pod/$target" --timeout=90s
ns wait --for=condition=Ready "pod/$target" --timeout=300s
snapshot after
cmp "$logs/before-claims.json" "$logs/after-claims.json"
jq -e --slurpfile before "$logs/before-pods.json" '
  .[2].uid!=$before[0][2].uid and (.[2].uid=null)==($before[0]|.[2].uid=null)
' "$logs/after-pods.json"
verify after

# The StatefulSet retains claims. Stop reconciliation before explicitly removing
# this disposable workload and verify dynamic volume reclamation before Kind exits.
ns scale deployment/rhiza-operator --replicas=0
ns rollout status deployment/rhiza-operator --timeout=90s
ns delete sts "$sts" --cascade=foreground --timeout=90s
for claim in $(jq -r '.[].name' "$logs/after-claims.json"); do
  ns delete pvc "$claim" --timeout=60s
done
for pv in $(jq -r '.[].pv' "$logs/after-claims.json"); do
  k wait --for=delete "pv/$pv" --timeout=90s
done
k get pv -o json | jq -e '.items|length==0'
