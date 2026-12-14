#!/bin/sh
# Parent creates and removes a dedicated test namespace. No experiment is
# submitted here. Delete the NetworkChaos and verify recovery before cleanup.
# render CONTEXT NAMESPACE: chart download and client-only rendering.
# install|verify|cleanup CONTEXT NAMESPACE /absolute/private/receipt.jsonl
# Caller owns the receipt; keep it across retries, including partial installs.
set -eu
umask 077
die() { echo "$*" >&2; exit 1; }
[ "$#" -ge 3 ] || die "usage: $0 render|install|verify|cleanup CONTEXT NAMESPACE [RECEIPT]"
action=$1 ctx=$2 ns=$3
case $action in
  render) [ "$#" = 3 ] || die "render takes no receipt";;
  install|verify|cleanup)
    [ "$#" = 4 ] || die "absolute private receipt path required"
    receipt=$4
    case $receipt in /*) ;; *) die "absolute receipt path required";; esac
    ;;
  *) die "invalid action";;
esac
case $ctx in ''|-*) die "explicit test context required";; esac
case $ns in default|kube-*|rhiza|chaos-mesh|''|*[!a-z0-9-]*|-*|*-) die "dedicated test namespace required";; esac
[ "${#ns}" -le 63 ] || die "invalid namespace"
k() { kubectl --context="$ctx" --namespace="$ns" --request-timeout=30s "$@"; }
socket_dir=/run/k3s/containerd
if [ -n "${RHIZA_GUARD_KIND-}" ]; then
  [ "${GITHUB_ACTIONS-}" = true ] && [ "${RHIZA_RUNNER-}" = github-hosted ] &&
    [ "$RHIZA_GUARD_KIND" = "rhiza-guard-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT" ] &&
    [ "$ns" = "$RHIZA_GUARD_KIND" ] && [ "$ctx" = "kind-$ns" ] || die "invalid isolated Kind scope"
  socket_dir=/run/containerd
fi
work=$(mktemp -d)
trap 'rm -f "$work/chart.tgz" "$work/render" "$work/docs" "$work/plan" "$work/list" "$work/obj" "$work/check"; rmdir "$work"' EXIT
trap 'exit 1' HUP INT TERM
if [ "$action" = render ]; then
  uid=00000000-0000-0000-0000-000000000000
  export KUBECONFIG=/dev/null
else
  uid=$(k get namespace "$ns" -o json | jq -er '. | select(.status.phase=="Active") | .metadata.uid | select(test("^[0-9a-f-]{36}$"))')
fi
label=rhiza.mrchypark.dev/guard-chaos
release=guard-$uid
faults=networkchaos.chaos-mesh.org,podnetworkchaos.chaos-mesh.org
localKinds=deployments.apps,daemonsets.apps,services,secrets,serviceaccounts,roles.rbac.authorization.k8s.io,rolebindings.rbac.authorization.k8s.io
hooks=mutatingwebhookconfigurations.admissionregistration.k8s.io,validatingwebhookconfigurations.admissionregistration.k8s.io
crds() {
  k get crd networkchaos.chaos-mesh.org podnetworkchaos.chaos-mesh.org -o json |
    jq -er '[.items[] | select(.spec.scope=="Namespaced" and any(.spec.versions[]; .name=="v1alpha1" and .served) and any(.status.conditions[]; .type=="Established" and .status=="True")) | [.metadata.uid,.metadata.generation]] | sort | select(length==2) | @json'
}
identity() {
  [ "$(k get namespace "$ns" -o jsonpath='{.metadata.uid}')" = "$uid" ] || die "namespace changed"
}
inventory() {
  k get "$localKinds" -l "$label=$uid" -o json > "$work/obj"
  k get "$hooks" -l "$label=$uid" -o json > "$work/check"
  jq -s -e --arg ns "$ns" --arg release "$release" '
    [.[].items[] | if .metadata.namespace==$ns or
        (.metadata.namespace==null and .metadata.name==$release and
          (.kind=="MutatingWebhookConfiguration" or .kind=="ValidatingWebhookConfiguration"))
      then {kind,name:.metadata.name,uid:.metadata.uid,apiVersion} else error("unexpected scope") end]
  ' "$work/obj" "$work/check" > "$work/list"
}
idle() {
  # PodNetworkChaos belongs to the Pod, not the experiment. A successful
  # rollback can therefore leave an empty, reconciled object until Pod GC.
  k get "$faults" -o json > "$work/check"
  jq -e --arg action "$action" '
    (.items|type)=="array" and all(.items[];
      $action=="cleanup" and .kind=="PodNetworkChaos" and
      .metadata.deletionTimestamp==null and .metadata.generation>0 and
      .status.observedGeneration==.metadata.generation and
      (.status.failedMessage // "")=="" and
      (.metadata.ownerReferences|length)==1 and
      .metadata.ownerReferences[0].kind=="Pod" and
      .metadata.ownerReferences[0].name==.metadata.name and
      (.spec|type)=="object" and (.spec|keys-["ipsets","iptables","tcs"]|length)==0 and
      all(.spec[]; .==null or .==[]))
  ' "$work/check" >/dev/null || die "experiment or unconfirmed network rollback; keep controller and daemon running"
}
check_receipt() {
  [ -f "$receipt" ] && [ ! -L "$receipt" ] || die "missing or unsafe install receipt"
  jq -se --arg ctx "$ctx" --arg ns "$ns" --arg uid "$uid" --arg crds "$before" \
    --arg action "$action" --slurpfile live "$work/list" '
    .[0] as $h | .[1:] as $created |
    $h.context==$ctx and $h.namespace==$ns and $h.uid==$uid and $h.crds==$crds and
    ($h.expected|type)=="array" and ($h.expected|length)>0 and
    ($created|map(del(.uid)))==$h.expected[:($created|length)] and
    all($created[]; (.uid|type)=="string" and (.uid|length)>0) and
    ($live[0]-$created)==[] and
    ($action=="cleanup" or
      (($created|length)==($h.expected|length) and ($created-$live[0])==[]))
  ' "$receipt" >/dev/null || die "receipt mismatch: do not remove unknown or replaced resources"
  # A missing ownership label must not masquerade as a completed delete.
  jq -sr --slurpfile live "$work/list" '
    (.[1:] - $live[0])[] | (.kind|ascii_downcase)+"s/"+.name
  ' "$receipt" > "$work/check"
  while read -r ref; do
    k get "$ref" --ignore-not-found -o name > "$work/obj"
    [ ! -s "$work/obj" ] || die "receipt object changed ownership: $ref"
  done < "$work/check"
}
create_owned() {
  # No credentials or rendered Secret contents in the durable receipt.
  (set -C; jq -c --arg ctx "$ctx" --arg ns "$ns" --arg uid "$uid" --arg crds "$before" '
    {context:$ctx,namespace:$ns,uid:$uid,crds:$crds,
     expected:[.items[]|{kind,name:.metadata.name,apiVersion}]}
  ' "$work/plan" > "$receipt") || die "need a new receipt in a private directory"
  count=$(jq -er '.items|length' "$work/plan")
  i=0
  while [ "$i" -lt "$count" ]; do
    identity
    jq -e --argjson i "$i" '.items[$i]' "$work/plan" > "$work/obj"
    k create -f "$work/obj" -o json > "$work/check"
    jq -ce --slurpfile requested "$work/obj" --arg label "$label" --arg uid "$uid" '
      select(.metadata.labels[$label]==$uid and .metadata.namespace==$requested[0].metadata.namespace
        and .kind==$requested[0].kind and .apiVersion==$requested[0].apiVersion
        and .metadata.name==$requested[0].metadata.name and (.metadata.uid|length)>0) |
      {kind,name:.metadata.name,uid:.metadata.uid,apiVersion}
    ' "$work/check" >> "$receipt"
    i=$((i+1))
  done
}
cleanup() {
  identity
  idle
  inventory
  check_receipt
  # Remove admissions first, then stop the controller and daemon. Never
  # delete by namespace, label alone, or the chart (which can include CRDs).
  jq -r 'sort_by(if (.kind|endswith("WebhookConfiguration")) then 0 elif .kind=="Deployment" then 1 elif .kind=="DaemonSet" then 2 else 3 end)[] |
    [.kind,.name,.uid,.apiVersion] | @tsv' "$work/list" > "$work/plan"
  while read -r kind name id api; do
    identity
    case $kind in Deployment|DaemonSet) idle;; esac
    case "$kind" in
      MutatingWebhookConfiguration|ValidatingWebhookConfiguration) base="/apis/$api";;
      Deployment|DaemonSet|Role|RoleBinding) base="/apis/$api/namespaces/$ns";;
      Service|Secret|ServiceAccount) base="/api/v1/namespaces/$ns";;
      *) die "unexpected kind $kind";;
    esac
    resource=$(printf '%ss' "$kind" | tr '[:upper:]' '[:lower:]')
    jq -n --arg id "$id" '{apiVersion:"v1",kind:"DeleteOptions",preconditions:{uid:$id},propagationPolicy:"Foreground"}' |
      k delete --raw "$base/$resource/$name" -f - >/dev/null
    k wait --for=delete "$resource/$name" --timeout=60s
  done < "$work/plan"
  inventory
  check_receipt
  jq -e 'length==0' "$work/list" >/dev/null
  k get pods -l "$label=$uid" -o json | jq -e '(.items|length)==0' >/dev/null
  idle
}
# v2.8.7 controllers/common/fx.go returns from the ENTIRE registration
# loop at the first disabled records entry. Keep these watches read-only;
# only NetworkChaos and its PodNetworkChaos executor may write chaos APIs.
records=awschaos,azurechaos,blockchaos,dnschaos,gcpchaos,httpchaos,iochaos,jvmchaos,kernelchaos,networkchaos,physicalmachinechaos,podchaos,stresschaos,timechaos
controllers=$(jq -cn --arg names "$records" '($names|split(",")|map(.+"-records")) + ["networkchaos-initFinalizers","networkchaos-desiredphase","networkchaos-condition","networkchaos-cleanFinalizers","podnetworkchaos"]')
render() {
  curl -fsS --max-time 60 https://charts.chaos-mesh.org/chaos-mesh-2.8.7.tgz -o "$work/chart.tgz"
  [ "$(shasum -a 256 "$work/chart.tgz" | cut -d' ' -f1)" = c963e0f4ed2e30c1c7e236477f1c31fcf988b171991801bbe392546948436d38 ] || die "chart digest mismatch"
  helm template "$release" "$work/chart.tgz" --namespace "$ns" --skip-crds --no-hooks \
    --set clusterScoped=false --set-string controllerManager.targetNamespace="$ns" \
    --set controllerManager.replicaCount=1,controllerManager.leaderElection.enabled=false \
    --set-json "controllerManager.enabledControllers=$controllers" \
    --set-json 'controllerManager.enabledWebhooks=["networkchaos"]' --set-json 'webhook.CRDS=["networkchaos"]' \
    --set dashboard.create=false,dnsServer.create=false,prometheus.create=false,bpfki.create=false,enableProfiling=false \
    --set "chaosDaemon.runtime=containerd,chaosDaemon.socketPath=$socket_dir/containerd.sock,chaosDaemon.privileged=true" > "$work/render"
  yq -o=json -I=0 'select(.kind != null)' "$work/render" > "$work/docs"
  jq -se --arg socket "$socket_dir" --arg ns "$ns" --arg label "$label" --arg uid "$uid" --arg release "$release" --argjson controllers "$controllers" '
    map(
      select(.metadata.labels["app.kubernetes.io/component"]!="chaos-dashboard" and
             .metadata.labels["app.kubernetes.io/component"]!="dns-server") |
      if .kind=="ClusterRole" and (.metadata.name|endswith("-target-namespace")) then
        .kind="Role" | .metadata.namespace=$ns |
        .rules=[
          {apiGroups:[""],resources:["pods"],verbs:["get","list","watch"]},
          {apiGroups:[""],resources:["events"],verbs:["get","list","watch","create","patch"]},
          {apiGroups:["chaos-mesh.org"],resources:["*"],verbs:["get","list","watch"]},
          {apiGroups:["chaos-mesh.org"],resources:["networkchaos","networkchaos/status","networkchaos/finalizers","podnetworkchaos","podnetworkchaos/status","podnetworkchaos/finalizers"],verbs:["get","list","watch","create","update","patch","delete"]}
        ]
      elif .kind=="RoleBinding" and (.metadata.name|endswith("-target-namespace")) then .roleRef.kind="Role"
      elif .kind=="Role" then .rules |= map(select(.apiGroups!=["authorization.k8s.io"] and .resources!=["pods/exec"]))
      elif (.kind=="MutatingWebhookConfiguration" or .kind=="ValidatingWebhookConfiguration") then
        select((.webhooks|length)==1 and .webhooks[0].rules[0].resources==["networkchaos"] and .webhooks[0].clientConfig.service.namespace==$ns) |
        .metadata.name=$release | .webhooks[].namespaceSelector={matchLabels:{"kubernetes.io/metadata.name":$ns}}
      elif .kind=="Deployment" or .kind=="DaemonSet" then
        .spec.template.metadata.labels[$label]=$uid
      elif .kind=="Service" or .kind=="ServiceAccount" or .kind=="Secret" or .kind=="RoleBinding" then .
      else empty end |
      .metadata.labels[$label]=$uid
    ) |
    select(all(.[]; (.kind|endswith("WebhookConfiguration")) or .metadata.namespace==$ns)) |
    select([.[]|select(.kind|endswith("WebhookConfiguration"))]|length==2) |
    select([.[]|select(.kind=="Role" or .kind=="RoleBinding")]|length==4) |
    select([.[]|select(.kind=="Deployment" or .kind=="DaemonSet")]|length==2) |
    select(any(.[]; .kind=="DaemonSet" and .metadata.name=="chaos-daemon" and
      (.spec.template.spec | .hostPID and .containers[0].securityContext.privileged and
        any(.volumes[]; .name=="socket-path" and .hostPath.path==$socket) and
        (.containers[0].command|index("/host-run/containerd.sock")!=null and index("containerd")!=null)))) |
    select(any(.[]; .kind=="Deployment" and .metadata.name=="chaos-controller-manager" and
      (.spec.template.spec.containers[0].env|map({key:.name,value:.value})|from_entries|
        .CLUSTER_SCOPED=="false" and .TARGET_NAMESPACE==$ns and
        .ENABLED_CONTROLLERS==($controllers|join(",")) and .ENABLED_WEBHOOKS=="networkchaos"))) |
    sort_by(if (.kind|endswith("WebhookConfiguration")) then 2 elif .kind=="Deployment" or .kind=="DaemonSet" then 1 else 0 end) |
    {apiVersion:"v1",kind:"List",items:.}
  ' "$work/docs" > "$work/plan"
}
verify() {
  identity
  inventory
  check_receipt
  k rollout status daemonset/chaos-daemon --timeout=180s --request-timeout=190s
  k rollout status deployment/chaos-controller-manager --timeout=180s --request-timeout=190s
  k get daemonset/chaos-daemon -o json | jq -e --arg socket "$socket_dir" --arg uid "$uid" --arg label "$label" '
    .metadata.labels[$label]==$uid and .status.numberReady==1 and .status.desiredNumberScheduled==1 and
    (.spec.template.spec | .hostPID and .containers[0].securityContext.privileged and
      any(.volumes[];.name=="socket-path" and .hostPath.path==$socket) and
      (.containers[0].command|index("/host-run/containerd.sock")!=null and index("containerd")!=null))' >/dev/null
  k get deployment/chaos-controller-manager -o json | jq -e --arg uid "$uid" --arg label "$label" --arg ns "$ns" --argjson controllers "$controllers" '
    .metadata.labels[$label]==$uid and .status.readyReplicas==1 and
    (.spec.template.spec.containers[0].env|map({key:.name,value:.value})|from_entries|
     .CLUSTER_SCOPED=="false" and .TARGET_NAMESPACE==$ns and .ENABLED_CONTROLLERS==($controllers|join(",")) and .ENABLED_WEBHOOKS=="networkchaos")' >/dev/null
  k get "$hooks" -l "$label=$uid" -o json | jq -e --arg ns "$ns" '
    (.items|length)==2 and all(.items[].webhooks[]; .namespaceSelector.matchLabels["kubernetes.io/metadata.name"]==$ns and .rules[0].resources==["networkchaos"])' >/dev/null
}
if [ "$action" = render ]; then
  render
  jq -r '.items[] | [.kind,.metadata.name,(.metadata.namespace // "namespace-selector")] | @tsv' "$work/plan"
  exit 0
fi
before=$(crds)
case $action in
  install)
    idle
    if [ -n "${RHIZA_GUARD_KIND-}" ]; then
      k get nodes -o json | jq -e --arg node "$ns-control-plane" '
        (.items|length)==1 and .items[0].metadata.name==$node and
        (.items[0].status.nodeInfo.containerRuntimeVersion|startswith("containerd://"))' >/dev/null
      docker exec "$ns-control-plane" test -S "$socket_dir/containerd.sock"
    else
      k get nodes -o json | jq -e '(.items|length)==1 and (.items[0].status.nodeInfo | (.kubeletVersion|contains("k3s")) and (.containerRuntimeVersion|startswith("containerd://")))' >/dev/null
    fi
    k get deployments.apps,daemonsets.apps -A -o json | jq -e 'all(.items[];.metadata.name!="chaos-controller-manager" and .metadata.name!="chaos-daemon")' >/dev/null
    k get "$hooks" -o json | jq -e 'all(.items[].webhooks[]?.rules[]?.apiGroups[]?; .!="chaos-mesh.org")' >/dev/null
    inventory
    jq -e 'length==0' "$work/list" >/dev/null
    render
    identity
    k create --dry-run=server -f "$work/plan" >/dev/null
    identity
    # On a partial create, leave the ownership labels intact so cleanup
    # can be retried without deleting any conflicting pre-existing objects.
    create_owned
    verify
    ;;
  verify) verify ;;
  cleanup) cleanup ;;
esac
[ "$(crds)" = "$before" ] || die "CRD identity or generation changed"
echo "guard chaos $action verified: $ns ($uid)"
