#!/bin/sh
# Explicit disposable kubeconfig only. Image contains /fixture and /operator.
set -eu
: "${KUBECONFIG:?set isolated kubeconfig}" "${RHIZA_MODE_IMAGE:?set fixture image}"
[ -f "$KUBECONFIG" ] || exit 2
case "${1:-}" in
  ""|controller|watch) ;;
  *) echo "usage: $0 [controller|watch]" >&2; exit 2 ;;
esac
nonce=$(openssl rand -hex 12)
ns=mode-$nonce
outbound=promote-$nonce
inbound=demote-$nonce
first=origin-$nonce
second=return-$nonce
voters="ha-1 ha-2 ha-3"
pod_uids='{}'
mode=${1:-}
if [ "$mode" = watch ]; then second=$first; fi
k() { kubectl --kubeconfig="$KUBECONFIG" --request-timeout=200s -n "$ns" "$@"; }

cleanup() {
  code=$?
  trap - EXIT INT TERM
  set +e
  if [ "$(k get namespace "$ns" -o jsonpath='{.metadata.uid}')" != "$nsuid" ]; then
    echo "Cannot verify namespace ownership: $ns" >&2
    exit 1
  fi
  if [ "$code" != 0 ]; then
    k get pods,jobs -o wide >&2
    for resource in $(k get pods -o name); do
      k logs "$resource" --tail=50 --prefix >&2
    done
    k get events --sort-by=.metadata.creationTimestamp >&2
    if [ -n "$mode" ]; then
      for op in "$outbound" "$inbound"; do
        k get rhizamodetransition "$op" --ignore-not-found \
          -o custom-columns='NAME:.metadata.name,PHASE:.status.phase,REASON:.status.reason' >&2
      done
      # Stop reconciliation before removing holds. Only the failed run's
      # two exact finalizers are eligible, never another controller's.
      if [ "$mode" = watch ]; then
        k delete pod watcher --ignore-not-found --timeout=40s
      else
        k delete job "$outbound" "$inbound" --ignore-not-found --cascade=foreground --timeout=30s
      fi || {
        echo "Cannot stop transition controller; retaining holds in $ns" >&2
        exit 1
      }
      k get pods -o json | jq -r --arg ns "$ns" --arg a "transition.rhiza.io/$outbound" \
        --arg b "transition.rhiza.io/$inbound" '
        .items[].metadata | select(.namespace==$ns and (.uid|length)>0) |
        . as $m | (.finalizers // [] | to_entries | reverse[]) |
        select(.value==$a or .value==$b) |
        ("/metadata/finalizers/"+(.key|tostring)) as $path |
        [$m.name, ([{op:"test",path:"/metadata/uid",value:$m.uid},
                    {op:"test",path:$path,value:.value},{op:"remove",path:$path}]|tojson)] | @tsv' |
      while read -r pod_name patch; do
        k patch pod "$pod_name" --type=json -p "$patch" >&2
      done
      # Keep the gateway alive while source SIGTERM publishes its checkpoint.
      k delete deployment/origin deployment/returned statefulset/ha \
        --ignore-not-found --cascade=foreground --timeout=45s
    fi
  fi
  if [ "$(k get namespace "$ns" -o jsonpath='{.metadata.uid}')" != "$nsuid" ]; then
    echo "Cannot verify namespace ownership: $ns" >&2
    exit 1
  fi
  if ! kubectl --kubeconfig="$KUBECONFIG" delete namespace "$ns" --wait=true --timeout=120s; then
    echo "Cleanup incomplete: $ns" >&2
    exit 1
  fi
  exit "$code"
}

pod() {
  created_uid=$(jq -n --arg name "$1" --arg phase "$2" --arg bucket "$3" --arg acks "${4:-}" --arg image "$RHIZA_MODE_IMAGE" '
    {apiVersion:"v1",kind:"Pod",metadata:{name:$name},spec:{
      restartPolicy:"Never",activeDeadlineSeconds:660,automountServiceAccountToken:false,enableServiceLinks:false,
      volumes:[{name:"work",emptyDir:{}}],
      containers:[{name:"fixture",image:$image,imagePullPolicy:"IfNotPresent",command:["/fixture",$phase],
        envFrom:[{secretRef:{name:"settings"}}],
        env:[{name:"POD_UID",valueFrom:{fieldRef:{fieldPath:"metadata.uid"}}},
             {name:"RHIZA_TRANSITION_BUCKET",value:$bucket},{name:"ACKS",value:$acks}],
        volumeMounts:[{name:"work",mountPath:"/work"}]}]}}' | k create -f - -o jsonpath='{.metadata.uid}')
  [ -n "$created_uid" ]
  pod_uids=$(printf '%s' "$pod_uids" | jq -ce --arg pod "$1" --arg uid "$created_uid" '.[$pod]=$uid')
}

pinned_pod() {
  observed=$(k get pod "$1" -o json) || return 1
  printf '%s' "$observed" | jq -ce --arg name "$1" --argjson uids "$pod_uids" '
    if .metadata.name==$name and ($uids[$name] | length)>0 and .metadata.uid==$uids[$name] and .metadata.deletionTimestamp==null
    then . else error("source Pod identity changed: "+$name) end'
}

marker() {
  # Fail on terminal errors and on missing or ambiguous receipts.
  for _ in $(seq 1 180); do
    current=$(pinned_pod "$1") || return 1
    phase=$(printf '%s' "$current" | jq -er '.status.phase') || return 1
    case "$phase" in
      Failed) return 1 ;;
      Running|Succeeded)
        if line=$(k logs "$1" | jq -Rser --arg tag "$2 " '
          [split("\n")[] | select(startswith($tag)) | ltrimstr($tag)] |
          if length==1 then .[0] else false end'); then
          pinned_pod "$1" >/dev/null || return 1
          echo "$line"
          return
        fi
        [ "$phase" != Succeeded ] || return 1 ;;
    esac
    sleep 1
  done
  echo "Timeout waiting for $1 $2" >&2
  return 1
}

signal() {
  pinned_pod "$1" >/dev/null || return 1
  printf '%s\n' "$3" | k exec -i "$1" -- /fixture signal "$2" || return 1
  pinned_pod "$1" >/dev/null
}

source_record() {
  for _ in $(seq 1 180); do
    current=$(pinned_pod "$1") || return 1
    case "$(printf '%s' "$current" | jq -r '.status.phase')" in
      Succeeded) break ;;
      Failed) return 1 ;;
    esac
    sleep 1
  done
  printf '%s' "$current" | jq -ce --arg node "$2" '
    select(.status.phase=="Succeeded" and .spec.restartPolicy=="Never" and (.metadata.ownerReferences // [] | length)==0 and
           (.status.containerStatuses | length)==1 and .status.containerStatuses[0].restartCount==0 and
           .status.containerStatuses[0].state.terminated.exitCode==0) |
    {pod:.metadata.name,podUID:.metadata.uid,nodeID:$node}'
}

operator() {
  plan=$(jq -cn --arg op "$1" --arg id "$2" --argjson local "$3" --argjson sources "$4" '
    {operation:$op,clusterID:$id,local:$local,sources:$sources}')
  k create configmap "$1" --from-literal="plan.json=$plan"
  jq -n --arg name "$1" --arg bucket "$5" --arg image "$RHIZA_MODE_IMAGE" '
    {apiVersion:"batch/v1",kind:"Job",metadata:{name:$name},spec:{
      backoffLimit:0,activeDeadlineSeconds:150,template:{spec:{
        restartPolicy:"Never",serviceAccountName:"transition",enableServiceLinks:false,
        volumes:[{name:"plan",configMap:{name:$name}}],
        containers:[{name:"operator",image:$image,imagePullPolicy:"IfNotPresent",command:["/operator","transition"],
          envFrom:[{secretRef:{name:"settings"}},{secretRef:{name:"transition-signer"}}],
          env:[{name:"POD_NAMESPACE",valueFrom:{fieldRef:{fieldPath:"metadata.namespace"}}},
               {name:"RHIZA_TRANSITION_BUCKET",value:$bucket}],
          volumeMounts:[{name:"plan",mountPath:"/plan",readOnly:true}]}]}}}}' | k create -f -
  for _ in $(seq 1 180); do
    state=$(k get job "$1" -o json | jq -r '.status | if .failed then "failed" elif .succeeded==1 then "ok" else "pending" end')
    case "$state" in
      failed) return 1 ;;
      ok) k logs "job/$1"; return ;;
    esac
    sleep 1
  done
  return 1
}

nsuid=$(k create namespace "$ns" -o jsonpath='{.metadata.uid}')
[ -n "$nsuid" ]
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
echo "Isolated namespace $ns"
if [ -z "$mode" ]; then
  k create serviceaccount transition
  k create role transition --verb=get --resource=pods
  k create rolebinding transition --role=transition --serviceaccount="$ns:transition"
fi
# Keep the private key out of argv, logs and the fixture's settings.
signer=$(openssl genpkey -algorithm ED25519)
signing_key=$(printf '%s\n' "$signer" | openssl pkcs8 -topk8 -nocrypt -outform DER | openssl base64 -A)
verify_key=$(printf '%s\n' "$signer" | openssl pkey -pubout -outform DER | openssl base64 -A)
[ -n "$signing_key" ] && [ -n "$verify_key" ] || exit 1
printf '%s' "$signing_key" | jq -Rs '
  {apiVersion:"v1",kind:"Secret",metadata:{name:"transition-signer"},
   stringData:{RHIZA_TRANSITION_SIGNING_KEY:.}}' | k create -f -
unset signer signing_key
k create secret generic settings \
  --from-literal=RHIZA_TRANSITION_VERIFY_KEY="$verify_key" \
  --from-literal=RHIZA_TRANSITION_ENDPOINT=http://store:9000 \
  --from-literal=RHIZA_TRANSITION_ACCESS_KEY=fixture-local \
  --from-literal=RHIZA_TRANSITION_SECRET_KEY=fixture-local-secret \
  --from-literal=PEER_SEED="$nonce" --from-literal=OUTBOUND="$outbound" \
  --from-literal=INBOUND="$inbound" --from-literal=RETURN_BUCKET="$second"

case "${CI:-false}" in
  true|1)
    image=floci/floci:2.3.0@sha256:e0b292df4dc9559b7b1bf4f51bdda4bb8e269276236438cd03cae661260ea8a9
    port=4566
    args='[]' ;;
  false|0)
    image=versity/versitygw:v1.8.0
    port=9000
    args='["--port",":9000","posix","/data"]' ;;
  *) echo "Unsupported CI flag" >&2; exit 2 ;;
esac
jq -n --arg image "$image" --argjson args "$args" --argjson port "$port" '
  {apiVersion:"v1",kind:"Pod",metadata:{name:"store",labels:{app:"store"}},spec:{
    restartPolicy:"Never",automountServiceAccountToken:false,enableServiceLinks:false,
    volumes:[{name:"data",emptyDir:{}}],
    containers:[{name:"store",image:$image,args:$args,
      env:[{name:"ROOT_ACCESS_KEY",value:"fixture-local"},{name:"ROOT_SECRET_KEY",value:"fixture-local-secret"}],
      readinessProbe:{tcpSocket:{port:$port},periodSeconds:1},
      volumeMounts:[{name:"data",mountPath:"/data"}]}]}}' | k create -f -
k expose pod store --port=9000 --target-port="$port"
k wait --for=condition=Ready pod/store --timeout=120s

if [ -n "$mode" ]; then
  # shellcheck source-path=SCRIPTDIR source=controller.sh
  . "$(dirname "$0")/controller.sh"
  setup_controller
  voters="ha-0 ha-1 ha-2"
  workload Deployment origin origin "$first" "$outbound" 1
  workload StatefulSet ha ha "$first" "$outbound" 0
  k rollout status deployment/origin --timeout=150s
  origin_pod=$(pin_workload origin 1)
  pin_uid "$origin_pod"
  original=$(marker "$origin_pod" ORIGINAL)
  start_controller "$outbound" local-origin true origin "$first" '["local"]'
  for p in $voters; do pin_uid "$p"; done
else
  pod origin origin "$first"
  origin=$(source_record origin local)
  original=$(marker origin ORIGINAL)
  operator "$outbound" local-origin true "[$origin]" "$first"
  for p in $voters; do pod "$p" ha "$first"; done
fi

members='[]'
for p in $voters; do
  id=$(marker "$p" PREPARED)
  current=$(pinned_pod "$p")
  ip=$(printf '%s' "$current" | jq -er '.status.podIP')
  members=$(jq -cn --argjson list "$members" --arg id "$id" --arg ip "$ip" --arg pod "$p" '$list + [{ID:$id,IP:$ip,Pod:$pod}]')
done
roster=$(jq -cn --argjson voters "$members" --argjson original "$original" '{Voters:$voters,Original:$original}')
for p in $voters; do signal "$p" roster "$roster"; done
leader=${voters%% *}
cluster=$(marker "$leader" CLUSTER)
for p in $voters; do
  marker "$p" INSTALLED
  actual=$(marker "$p" CLUSTER)
  [ "$cluster" = "$actual" ]
done
for p in $voters; do signal "$p" open true; done
for p in $voters; do marker "$p" READY; done
signal "$leader" write true
ha=$(marker "$leader" HA_ACK)
for p in $voters; do signal "$p" verify "$ha"; done
for p in $voters; do marker "$p" VERIFIED; done
acks=$(jq -cn --argjson original "$original" --argjson ha "$ha" '{original:$original,ha:$ha}')

if [ -n "$mode" ]; then
  finish_controller "$outbound" origin ha 3
  k label statefulset ha rhiza.io/mode-transition="$inbound" --overwrite
  workload Deployment returned returned "$second" "$inbound" 0 "$acks"
  ids=$(printf '%s' "$members" | jq -ce 'map(.ID)')
  start_controller "$inbound" "$cluster" false returned "$second" "$ids"
  returned_pod=$(pin_workload returned 1)
  pin_uid "$returned_pod"
  marker "$returned_pod" PASS
  finish_controller "$inbound" ha returned 1
  echo "PASS $mode Local -> three persistent voters -> Local ($image)"
  exit 0
fi

pids=''
for p in $voters; do
  signal "$p" stop true &
  pids="$pids $!"
done
failed=0
for pid in $pids; do wait "$pid" || failed=1; done
[ "$failed" = 0 ]
sources='[]'
for p in $voters; do
  id=$(printf '%s' "$members" | jq -er --arg pod "$p" '.[] | select(.Pod==$pod) | .ID')
  record=$(source_record "$p" "$id")
  sources=$(jq -cn --argjson list "$sources" --argjson record "$record" '$list + [$record]')
done
operator "$inbound" "$cluster" false "$sources" "$second"
pod returned returned "$second" "$acks"
source_record returned local >/dev/null
marker returned PASS
echo "PASS Local -> three persistent voters -> Local ($image)"
