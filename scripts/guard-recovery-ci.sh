#!/bin/sh
# CI or explicitly approved local run. The caller owns the disposable namespace and MUST remove and verify
# it in an unconditional finalizer. This script never creates/deletes namespaces
# or changes contexts. CRDs, Chaos Mesh and namespace permissions are prerequisites.
# Invoke with sh scripts/guard-recovery-ci.sh. Provide RHIZA_HOST_KUBECONFIG,
# RHIZA_GUARD_CONTEXT (mandatory locally; no current-context required),
# RHIZA_HOST_NAMESPACE, RHIZA_HOST_NAMESPACE_UID, RHIZA_RELEASE_IMAGE (operator
# including init commands), and RHIZA_GUARD_WRITER_IMAGE (managed-reference),
# both pinned.
set -eu
set +x
umask 077
cd "$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
# shellcheck source=/dev/null
. scripts/ha-managed-bootstrap-fixture.sh
case "${RHIZA_GUARD_MODE:-ci}" in
  ci)
    [ "${GITHUB_ACTIONS-}" = true ] || exit 2
    : "${RUNNER_TEMP:?}" "${GITHUB_RUN_ID:?}" "${GITHUB_RUN_ATTEMPT:?}"
    scratch=$RUNNER_TEMP
    run_id="$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
    ;;
  local)
    : "${RHIZA_GUARD_CONTEXT:?explicit local context required}"
    [ -z "${GITHUB_ACTIONS-}" ] && [ -z "${CI-}" ] || exit 2
    [ "${RHIZA_GUARD_LOCAL_APPROVAL-}" = operator-to-three-voters-50s ] || exit 2
    scratch=${RHIZA_GUARD_TEMP:?}
    run_id=local
    ;;
  *) exit 2 ;;
esac
case "$scratch" in /*) test -d "$scratch" ;; *) exit 2 ;; esac
: "${RHIZA_HOST_KUBECONFIG:?}" "${RHIZA_HOST_NAMESPACE:?}" "${RHIZA_HOST_NAMESPACE_UID:?}"
: "${RHIZA_RELEASE_IMAGE:?}" "${RHIZA_GUARD_NAMESPACE_FINALIZER:?}"
[ "$RHIZA_GUARD_NAMESPACE_FINALIZER" = caller-verified ] || exit 2
namespace=$RHIZA_HOST_NAMESPACE
image=$RHIZA_RELEASE_IMAGE
writer=${RHIZA_GUARD_WRITER_IMAGE:?}
gateway=ghcr.io/versity/versitygw@sha256:30292fc2eeacc67a36993b01f7a7a5e3361a19cced0e80c1d71cfa2a4b0a2499
client=curlimages/curl:8.12.1@sha256:94e9e444bcba979c2ea12e27ae39bee4cd10bc7041a472c4727a558e213744e6
for ref in "$image" "$writer"; do
  printf '%s\n' "$ref" | grep -Eq '^[a-zA-Z0-9./:_-]+@sha256:[0-9a-f]{64}$' || exit 2
done
printf '%s\n' "$namespace" | grep -Eq '^rhiza-(guard|ha-chaos)-[a-z0-9-]+$' || exit 2
[ "${#namespace}" -le 63 ] || exit 2
printf '%s\n' "$RHIZA_HOST_NAMESPACE_UID" | grep -Eq '^[0-9a-fA-F-]{16,64}$' || exit 2
protocol=$(managed_fixture_profile_protocol "${RHIZA_MANAGED_FIXTURE_CASE:-internal}")
scenario=${RHIZA_GUARD_SCENARIO:-operator}
fault_count=1
chaos_kind=networkchaos
durability=before-ack
case "$scenario" in
  operator) ;;
  quorum|restart-before-ack|restart-async|handoff-async|rolling|bluegreen)
    [ "${RHIZA_GUARD_MODE:-ci}" = ci ] && [ "${RHIZA_RUNNER:-}" = github-hosted ] &&
      [ "$protocol" = rhiza-managed-request-graph-append-only/v1 ] &&
      [ "$namespace" = "rhiza-guard-$run_id" ] &&
      [ "${image%@*}" = "localhost/$namespace" ] && [ "${writer%@*}" = "localhost/$namespace-reference" ] &&
      [ "${image#*@}" != "${writer#*@}" ] &&
      [ "$RHIZA_HOST_KUBECONFIG" = "$RUNNER_TEMP/$namespace/kubeconfig" ] || exit 2
    fault_count=2
    if [ "$scenario" = handoff-async ] || [ "$scenario" = rolling ] || [ "$scenario" = bluegreen ]; then
      if [ "$scenario" != handoff-async ]; then
        chaos_kind=
        [ "${RHIZA_GUARD_NEXT_IMAGE%@*}" = "localhost/$namespace-next" ] || exit 2
        [ "${RHIZA_GUARD_NEXT_IMAGE#*@}" != "${writer#*@}" ] || exit 2
      else
        durability=async
      fi
      gateway=floci/floci:2.3.0@sha256:e0b292df4dc9559b7b1bf4f51bdda4bb8e269276236438cd03cae661260ea8a9
    elif [ "$scenario" != quorum ]; then
      chaos_kind=podchaos
      durability=${scenario#restart-}
    fi
    ;;
  *) exit 2 ;;
esac
kctl() {
  if [ "$scenario" != operator ]; then set -- --context="kind-$namespace" "$@"; fi
  if [ "${RHIZA_GUARD_MODE:-ci}" = local ]; then
    set -- --context="$RHIZA_GUARD_CONTEXT" "$@"
  fi
  kubectl --kubeconfig "$RHIZA_HOST_KUBECONFIG" "$@"
}
k() { kctl --request-timeout=15s -n "$namespace" "$@"; }
guard() {
  current=$(k get namespace "$namespace" -o json) || return 1
  printf '%s\n' "$current" | jq -e --arg uid "$RHIZA_HOST_NAMESPACE_UID" '
    .metadata.uid==$uid and .status.phase=="Active" and .metadata.deletionTimestamp==null' >/dev/null
}
if [ "$scenario" != operator ]; then
  kctl config view --minify -o json |
    jq -e '(.clusters|length)==1 and (.clusters[0].cluster.server|test("^https://127[.]0[.]0[.]1:[0-9]+$"))' >/dev/null
  workers=$(k get nodes -l rhiza-ci-worker=true -o json | jq -ce --arg name "$namespace" '
    [.items[].metadata.name]|sort|select(.==[$name+"-worker",$name+"-worker2",$name+"-worker3"])')
else
  workers='[]'
fi
guard
k get "pods,deployments,daemonsets,services,statefulsets,rhizaclusters${chaos_kind:+,$chaos_kind}" -o json | jq -e '
  all(.items[]; (.kind|IN("Pod","DaemonSet","Deployment","Service")) and
    (.metadata.labels["app.kubernetes.io/name"]=="chaos-mesh" or
     (.metadata.name|test("^chaos-(daemon|controller-manager|dashboard|dns-server|mesh)(-|$)"))))' >/dev/null
private=$(mktemp -d "$scratch/guard-private.XXXXXX")
logs=$(mktemp -d "$scratch/guard-receipts.XXXXXX")
nonce=$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')
source_name="source-$nonce"
bucket="rhiza-managed-$run_id-$nonce"
stage() {
  phase=$1
  printf 'guard phase=%s\n' "$phase" | tee -a "$logs/phases.txt"
}
stage setup
# Never archive free-form log lines, events, termination messages (identity
# reports), or kubectl stderr. Only emit known literals and line counts.
summarize_guard_log() {
  jq -Rn '
    ["v1alpha2 bootstrap identities pending","bootstrap init not gated",
     "invalid bootstrap report","invalid bootstrap public key","invalid managed pod",
     "candidate members changed","deployment changed","managed candidate template or identity mismatch",
     "guarded replacement requires a verified recovery cut","guarded target identity or spec mismatch",
     "invalid guarded replacement","invalid public identity report","invalid managed profile",
     "guard access not established","target ServiceAccount","unverified SQL credential Secret",
     "guard probe inventory changed","guard probe authority changed","writer count differs from bootstrap",
     "unverified writer deployment history","ambiguous writer ReplicaSet","invalid writer revision",
     "replacement initialization plan mismatch","replacement reuses source member",
     "managed authority is busy","automatic recovery not authorized","automatic recovery authority changed",
     "verify managed guards","preflight immutable managed source","preflight managed source",
     "rehearse managed restore","rehearsal differs from verified source","source changed during rehearsal",
     "source changed before reservation","transition reservation not confirmed","restore sealed source",
     "recovery anchor","checkpoint","node property index","graph index","digest mismatch",
     "hash mismatch","corrupt","database is locked","context deadline exceeded","context canceled",
     "kubernetes API returned HTTP 403","kubernetes API returned HTTP 404",
     "kubernetes API returned HTTP 409","kubernetes API returned HTTP 422",
     "guarded writers require original membership","guarded assignment requires matching generation guard",
     "guarded Async","guard-only writers","managed writer guard","live bootstrap","identity file",
     "managed profile","unsupported","invalid","required","mismatch","bootstrap","authority",
     "guard","archive","pin","object store","object storage","bucket","AccessDenied","NoSuchKey",
     "S3","PreconditionFailed","not found","permission denied","read-only file system",
     "no such host","connection refused","panic:","fatal error:"] as $known |
    [inputs | . as $line |
      {scope:(if contains("/rhiza-dr-") then "target" elif contains("/source-") then "source" else "other" end),
       matches:[$known[] as $label | select($line|contains($label)) | $label]}] |
    {lines:length,last:.[-1],groups:(group_by([.scope,.matches])|map(.[0]+{count:length}))}'
}
guard_diagnostics() {
  if [ "$chaos_kind" = podchaos ]; then
    # The rollout can be Ready even when the PodChaos pipeline never registered.
    # Count fixed signals only: never persist log lines or event messages.
    kctl --request-timeout=5s -n guard-chaos logs deployment/chaos-controller-manager -c chaos-mesh \
      --tail=500 --limit-bytes=131072 2>/dev/null |
      jq -Rn '["podchaos-pipeline","podchaos-initFinalizers","podchaos-desiredphase","podchaos-condition",
        "podchaos-cleanFinalizers","unable to get chaos","modify desiredPhase","fail to update",
        "fail to select","no target has been selected","iterating record","fail to apply chaos",
        "kill container error","forbidden","permission denied","connection refused","context deadline exceeded",
        "failed to list","failed to watch","panic:"] as $known |
        [inputs | . as $line | [$known[] as $hint | select($line|contains($hint)) | $hint]] |
        {lines:length,hints:(add // [] | group_by(.) | map({hint:.[0],lines:length}))}' > "$logs/chaos-controller.json"
    k --request-timeout=5s get events --field-selector=involvedObject.kind=PodChaos -o json 2>/dev/null |
      jq --arg prefix "kill-$nonce-" '[.items[] | select(.involvedObject.name|startswith($prefix)) |
        {warning:(.type=="Warning"),count,
         hints:[.message as $m | ["select targets","apply chaos","update records","update finalizer",
           "update desiredphase","update conditions","forbidden","permission denied","connection refused",
           "context deadline exceeded"][] as $hint | select(($m//"")|contains($hint)) | $hint]}][-32:]' \
      > "$logs/podchaos-events.json"
  fi
  if [ "$gateway_pod" = floci ]; then
    k --request-timeout=5s get pod floci -o json 2>/dev/null | jq '
      {phase:.status.phase, containers:[.status.containerStatuses[]? |
       {ready,restartCount,exit:.state.terminated.exitCode,reason:(.state.terminated.reason//.state.waiting.reason)}]}' > "$logs/gateway-state.json"
    k --request-timeout=5s logs pod/floci --tail=80 --limit-bytes=32768 2>/dev/null |
      jq -Rn '["Permission denied","AccessDeniedException","Read-only file system","No such file or directory",
        "OutOfMemoryError","Address already in use","Application run failed","Failed to bind",
        "Unable to create","UnsupportedOperationException","ExceptionInInitializerError"] as $known |
        [inputs|. as $line|$known[] as $msg|select($line|contains($msg))|$msg] |
        group_by(.)|map({hint:.[0],lines:length})' > "$logs/gateway-hints.json"
  fi
  k --request-timeout=5s logs deployment/rhiza-operator -c operator --tail=300 --limit-bytes=131072 2>/dev/null |
    summarize_guard_log > "$logs/operator-summary.json"
  k get pods -l rhiza.mrchypark.dev/cluster-uid -o json | jq --arg old "${uid:-}" '
    [.items[] | {pod:.metadata.name,uid:.metadata.uid,node:.spec.nodeName,
      source:(.metadata.labels["rhiza.mrchypark.dev/cluster-uid"]==$old),
      phase:.status.phase,conditions:[.status.conditions[]?|{type,status,reason}],
      writer:[.status.containerStatuses[]?|{name,restartCount,exit:(.state.terminated.exitCode//.lastState.terminated.exitCode)}],
      init:[.status.initContainerStatuses[]?|{name,restartCount,running:.state.running.startedAt,
        waiting:.state.waiting.reason,reason:.state.terminated.reason,exit:.state.terminated.exitCode,
        previousExit:.lastState.terminated.exitCode}]}]' > "$logs/voter-init.json"
  jq -r '.[]|.pod as $pod|.writer[]|select(.name=="sql")|[$pod,(.restartCount>0)]|@tsv' "$logs/voter-init.json" |
  while read -r pod previous; do
    k --request-timeout=3s logs "$pod" -c sql --previous="$previous" --tail=60 --limit-bytes=32768 2>/dev/null |
      summarize_guard_log > "$logs/$pod-writer.json"
  done
  k get events -o json | jq --slurpfile pods "$logs/voter-init.json" '
    [.items[] | .involvedObject.uid as $uid | select(any($pods[0][]; .uid==$uid and (.source|not))) |
      {pod:.involvedObject.name,reason,count,firstTimestamp,lastTimestamp,
       hints:[.message as $m | ["anti-affinity","node affinity","Insufficient cpu","Insufficient memory",
         "untolerated taint","FailedMount","image pull","Back-off"][] as $hint |
         select(($m//"")|contains($hint)) | $hint]}]' > "$logs/target-events.json"
  jq -r '.[]|select(.source|not)|.pod as $pod|.init[]|
    select(.name=="rhiza-prepare-identity" or .name=="rhiza-await-bootstrap-plan") |
    select(.restartCount>0 or (.exit//0)!=0 or .running!=null) |
    [$pod,.name,(.restartCount>0)]|@tsv' "$logs/voter-init.json" | head -n6 |
  while read -r pod container previous; do
    k --request-timeout=3s logs "$pod" -c "$container" --previous="$previous" --tail=30 --limit-bytes=16384 2>/dev/null |
      summarize_guard_log > "$logs/$pod-$container.json"
  done
}
cleanup() {
  rc=$?
  trap - EXIT INT TERM HUP
  set +e
  if [ "${watch_pids:-}" ]; then stop_handoff_watches; fi
  if [ "$rc" != 0 ] && guard; then
    printf 'guard failed at %s\n' "$phase" >&2
    if [ -n "$chaos_kind" ]; then
    k get "$chaos_kind" -o json | jq '[.items[]|{name:.metadata.name,finalizers:(.metadata.finalizers|length),
      desiredRunning:(.status.experiment.desiredPhase=="Run"),conditions:[.status.conditions[]?|{type,status}],
      records:[.status.experiment.containerRecords[]?|{id,selectorKey,phase,injectedCount,recoveredCount}]}]' > "$logs/fault-state.json"
    fi
    k get rhizaclusters -o json | jq '[.items[]|{name:.metadata.name,uid:.metadata.uid,
      init:.status.applicationInit.phase,bootstrap:(.status.bootstrapPlan.members|length),
      transition:(.status.authority.transition!=null),anchor:(.status.authority.evidence.Anchor!=null)}]' > "$logs/clusters.json"
    guard_diagnostics
  fi
  for fault in $faults ${short_fault:-}; do
  if [ -f "$private/$fault.owned" ]; then
    if guard && k get "$chaos_kind" "$fault" -o json | jq -e --arg id "$nonce" --rawfile owned "$private/$fault.owned" '.metadata.uid==$owned and .metadata.labels["rhiza-ci-run"]==$id' >/dev/null; then
      k --request-timeout=85s delete "$chaos_kind" "$fault" --wait=true --timeout=75s || rc=1
      k get "$chaos_kind" "$fault" --ignore-not-found -o json > "$private/absent" || rc=1
      [ ! -s "$private/absent" ] || rc=1
    else
      rc=1
    fi
  fi
  done
  case "$private" in "$scratch"/guard-private.??????) rm -rf "$private" || rc=1 ;; *) rc=1;; esac
  [ ! -e "$private" ] || rc=1
  printf 'phase=%s\nexit=%s\nnamespace_cleanup=caller_required\n' "$phase" "$rc" > "$logs/result.txt" || rc=1
  printf 'guard receipts: %s; caller must finalize namespace UID %s\n' "$logs" "$RHIZA_HOST_NAMESPACE_UID"
  exit "$rc"
}
faults="partition-$nonce"
if [ "$fault_count" = 2 ]; then faults="$faults partition-b-$nonce"; fi
if [ "$chaos_kind" = podchaos ] || [ -z "$chaos_kind" ]; then faults=; fi
trap cleanup EXIT
trap 'exit 1' INT TERM HUP
create() { guard && k create --validate=strict -f - -o name; }
random() { od -An -N32 -tx1 /dev/urandom | tr -d ' \n'; }
endpoint=versity:9000
gateway_pod=versity
if [ "$scenario" = handoff-async ] || [ -z "$chaos_kind" ]; then
  endpoint=floci:4566
  gateway_pod=floci
  printf %s rhiza-local-test > "$private/access"
  printf %s rhiza-local-test > "$private/secret"
else
  random > "$private/access"
  random > "$private/secret"
fi
random > "$private/admin"
printf 'header = "Authorization: Bearer %s"\n' "$(cat "$private/admin")" > "$private/http"
printf 'aws-sigv4 = "aws:amz:us-east-1:s3"\nuser = "%s:%s"\n' "$(cat "$private/access")" "$(cat "$private/secret")" > "$private/s3"
secret() {
  k create secret generic "$@" --dry-run=client -o json | jq '.immutable=true' | create
}
if [ "$gateway_pod" != floci ]; then secret gateway-auth --from-file="$private/access" --from-file="$private/secret"; fi
secret guard-client --from-file="$private/http" --from-file="$private/s3"
random > "$private/token"
secret rhiza-sql-client-credential --from-file="$private/token"
sql_uid=$(k get secret rhiza-sql-client-credential -o jsonpath='{.metadata.uid}')
test -n "$sql_uid"
# Same isolated POSIX gateway and S3 SigV4 setup as test-operator-multins.sh.
jq -n --arg gw "$gateway" --arg client "$client" --arg scenario "$scenario" '
  def cred($key): {valueFrom:{secretKeyRef:{name:"gateway-auth",key:$key}}};
  def pod($name;$container;$volume): {apiVersion:"v1",kind:"Pod",metadata:{name:$name,labels:{app:$name}},spec:{
    automountServiceAccountToken:false,restartPolicy:"Never",activeDeadlineSeconds:1200,
    securityContext:{runAsUser:65532,runAsGroup:65532,fsGroup:65532,runAsNonRoot:true,seccompProfile:{type:"RuntimeDefault"}},
    containers:[($container+{name:$name,securityContext:{allowPrivilegeEscalation:false,capabilities:{drop:["ALL"]}}})],volumes:[$volume]}};
  {apiVersion:"v1",kind:"List",items:[
    pod("versity";{image:$gw,args:["--port",":9000","--health","/_/health","posix","/data"],
       env:[({name:"ROOT_ACCESS_KEY"}+cred("access")),({name:"ROOT_SECRET_KEY"}+cred("secret"))],
       volumeMounts:[{name:"data",mountPath:"/data"}]};{name:"data",emptyDir:{}}),
    {apiVersion:"v1",kind:"Service",metadata:{name:"versity"},spec:{selector:{app:"versity"},ports:[{port:9000}]}},
    pod("guard-client";{image:$client,command:["sleep","1200"],volumeMounts:[{name:"auth",mountPath:"/auth",readOnly:true}]};
      {name:"auth",secret:{secretName:"guard-client",defaultMode:288}})
  ]} |
  if $scenario=="handoff-async" or $scenario=="rolling" or $scenario=="bluegreen" then
    # Same Floci image defaults, port and service-link policy as the managed
    # bootstrap fixture. Do not inherit the Versity POSIX volume or numeric UID.
    .items=[
      {apiVersion:"v1",kind:"Service",metadata:{name:"floci"},spec:{selector:{app:"floci"},ports:[{port:4566,targetPort:4566}]}},
      {apiVersion:"v1",kind:"Pod",metadata:{name:"floci",labels:{app:"floci"}},spec:{
        automountServiceAccountToken:false,enableServiceLinks:false,restartPolicy:"Never",activeDeadlineSeconds:1200,
        containers:[{name:"floci",image:$gw,ports:[{containerPort:4566}],readinessProbe:{tcpSocket:{port:4566},periodSeconds:1}}]}},
      .items[2]]
  else . end' | create
stage gateway
k --request-timeout=160s wait --for=condition=Ready "pod/$gateway_pod" pod/guard-client --timeout=150s
client_curl() { k exec guard-client -- curl -q -sS --noproxy '*' --connect-timeout 2 --max-time 12 "$@"; }
if [ "$gateway_pod" = floci ]; then
  # Kubelet readiness probes hit the Pod IP, not the Service. Prove the
  # client can reach the S3 API through its actual route before the sole PUT.
  stage s3-service-ready
  client_curl --retry 6 --retry-connrefused --retry-delay 1 --config /auth/s3 \
    -f "http://$endpoint/" | grep -q 'ListAllMyBucketsResult'
  stage create-bucket
else
  client_curl --retry 6 --retry-connrefused --retry-delay 1 -f -o /dev/null http://versity:9000/_/health
fi
[ "$(client_curl -f --config /auth/s3 -X PUT -o /dev/null -w '%{http_code}' "http://$endpoint/$bucket")" = 200 ]
jq -n --arg init "$image" --arg writer "$writer" --arg bucket "$bucket" --arg protocol "$protocol" \
 --arg scenario "$scenario" --arg endpoint "$endpoint" \
 --rawfile admin "$private/admin" --rawfile access "$private/access" --rawfile secret "$private/secret" '
 {InitImage:$init,WriterImage:$writer,Service:"rhiza-sql",
 Policy:{failureGraceSeconds:(if $scenario=="quorum" then 20 else 8 end),cooldownSeconds:60,maxRecoveriesPerDay:1},
 ProfileSecretName:"runtime",PeerPort:9090,ApplicationProtocol:$protocol,EvidenceFormat:$protocol,
 Storage:{enable_reconfiguration:true,admin_token:$admin,objstore_provider:"s3",objstore_endpoint:$endpoint,
 objstore_prefix:"guard-ci",objstore_bucket:$bucket,objstore_region:"us-east-1",objstore_insecure:true,objstore_access_key:$access,
 objstore_secret_key:$secret,objstore_durability:"before-ack"}}
 | if $scenario!="operator" then .Storage.local_graph_node_property_indexes=[{label:"Item",property:"key"}] else . end
 | if $scenario|startswith("restart-") then
     .Policy={failureGraceSeconds:12,cooldownSeconds:5,maxRecoveriesPerDay:2,allowDataLoss:($scenario=="restart-async")}
   else . end
 | if $scenario=="handoff-async" then
     .Policy.failureGraceSeconds=15 | .Policy.allowDataLoss=true
   else . end
 | if $scenario=="restart-async" or $scenario=="handoff-async" then
     .Storage.objstore_durability="async"
   else . end' > "$private/runtime.json"
stage profile
jq '{ApplicationProtocol,EvidenceFormat,InitImage,WriterImage,durability:.Storage.objstore_durability,
  indexes:.Storage.local_graph_node_property_indexes,guard:(if .Storage.objstore_durability=="async" then "async-v1" else "before-ack-v1" end),policy:.Policy}' "$private/runtime.json" > "$logs/profile.json"
secret runtime --from-file="$private/runtime.json"
stage operator
kctl kustomize deploy/operator-managed > "$private/install.yaml"
yq -N -o=json -I=0 '.' "$private/install.yaml" deploy/operator/guarded-recovery-rbac.yaml > "$private/install.jsonl"
managed_fixture_render_install "$private/install.jsonl" "$namespace" "$image" false > "$private/rendered"
jq -e --arg ns "$namespace" --arg scenario "$scenario" '
 .items |= map(select(.kind!="ClusterRole" and .kind!="ClusterRoleBinding" and
    ((.metadata.name=="rhiza-protect-writer-replicas" and
      (.kind|IN("ValidatingAdmissionPolicy","ValidatingAdmissionPolicyBinding")))|not))) |
 if all(.items[]; .metadata.namespace==$ns and (.kind|IN("ServiceAccount","Role","RoleBinding","Deployment"))) then .
 else error("unexpected install scope") end |
 (.items[]|select(.kind=="Deployment" and .metadata.name=="rhiza-operator")|.spec.template.spec.containers[]|select(.name=="operator")|.args)+=
   (if $scenario=="handoff-async" then ["--poll-interval=3s","--concurrency=2"] else ["--poll-interval=1s"] end)' "$private/rendered" | create
k --request-timeout=160s rollout status deployment/rhiza-operator --timeout=150s
stage source
# Exercise the shipped workload, including its command, arguments and readiness
# probe. Only the test container name and the verified image pin differ.
yq -o=json '.spec.workload.podTemplate.spec.containers' deploy/operator/automatic-example.yaml > "$private/reference.json"
# The CRD defaults failureGraceSeconds to 30, which overrides the profile.
jq -n --slurpfile ref "$private/reference.json" --slurpfile profile "$logs/profile.json" \
 --arg name "$source_name" --arg writer "$writer" --arg protocol "$protocol" --arg scenario "$scenario" '
 if ($ref|length)!=1 or ($ref[0]|length)!=1 or $ref[0][0].image!="registry.invalid/rhiza-managed-reference:replace-me"
 then error("expected the managed-reference workload template") else . end |
 {apiVersion:"rhiza.mrchypark.dev/v1alpha2",kind:"RhizaCluster",metadata:{name:$name},
 spec:{logicalID:$name,genesisIntent:"Create",replicas:3,automaticRecovery:"A",applicationProtocol:$protocol,
 runtimeProfileRef:{name:"runtime",key:"runtime.json"},workload:{podTemplate:{spec:{containers:[($ref[0][0]+{name:"sql",image:$writer})]}}}}}
 | if $scenario=="handoff-async" or ($scenario|startswith("restart-")) then
     .spec.failureGraceSeconds=$profile[0].policy.failureGraceSeconds
   elif $scenario=="bluegreen" then
     .spec.workload.podTemplate.spec.containers[0].readinessProbe={httpGet:{path:"/readyz",port:8080},periodSeconds:1}
   else . end
 | if $scenario!="operator" then .spec.workload.podTemplate.spec += {
   nodeSelector:{"rhiza-ci-worker":"true"},
   affinity:{podAntiAffinity:{requiredDuringSchedulingIgnoredDuringExecution:[
    {topologyKey:"kubernetes.io/hostname",labelSelector:{},matchLabelKeys:["rhiza.mrchypark.dev/cluster-uid"]}
   ]}}} else . end' | create
uid=$(k get rhizaclusters "$source_name" -o json | jq -er '.metadata.uid|select(length>0)')
# Guarded reconciliation looks up the stable Service during startup. It
# selects this generation immediately, but only Ready endpoints get traffic.
jq -n --arg uid "$uid" '{apiVersion:"v1",kind:"Service",metadata:{name:"rhiza-sql"},
 spec:{selector:{"rhiza.mrchypark.dev/cluster-uid":$uid,"rhiza.mrchypark.dev/generation":"0"},ports:[{port:8080}]}}' | create
svc_uid=$(k get svc rhiza-sql -o json | jq -er '.metadata.uid')

wait_for() {
  deadline=$(($(date +%s)+$1))
  shift
  until "$@"; do
    [ "$(date +%s)" -lt "$deadline" ] || return 1
    sleep 1
  done
}
snapshot() {
  k get pods -l "rhiza.mrchypark.dev/cluster-uid=$1" -o json > "$private/pods" || return 1
  if jq -e 'any(.items[].status.containerStatuses[]?;.name=="sql" and .restartCount>0)' "$private/pods" >/dev/null; then
    # A restarted Pod cannot satisfy the zero-restart identity check below.
    echo "writer restarted during $phase" >&2
    exit 1
  fi
  jq -e --arg writer "${4:-$writer}" --arg ready "$2" --argjson workers "$workers" --arg version "$durability-v1" '
    select($workers==[] or ([.items[].spec.nodeName]|sort)==$workers) |
    .items | select(length==3 and all(.[];
      .metadata.deletionTimestamp==null and .spec.hostNetwork!=true and .status.phase=="Running" and
      (.spec.containers|length)==1 and .spec.containers[0].image==$writer and
      any(.spec.containers[0].env[]?;.name=="RHIZA_GENERATION_GUARD" and .value==$version) and
      (.status.containerStatuses|length)==1 and (.status.containerStatuses[0] |
       .name=="sql" and .state.running!=null and .restartCount==0 and
       (.containerID|length)>0 and ($ready!="ready" or .ready)))) |
    map({name:.metadata.name,node:.spec.nodeName,uid:.metadata.uid,ip:.status.podIP,id:.status.containerStatuses[0].containerID}) |
    select(all(.[];.ip|test("^[0-9.]+$")) and (map(.ip)|unique|length)==3) | sort_by(.name)' "$private/pods" > "$3"
}
http() {
  client_curl --config /auth/http -H 'Content-Type: application/json' --data "$3" \
    -w '\n%{http_code}\n' "http://$1:8080/$2" > "$private/reply" || return 1
  [ "$(tail -n1 "$private/reply")" = "$4" ] || return 1
  sed '$d' "$private/reply" > "$private/body"
}
query='{"sql":"SELECT id FROM guard_ci ORDER BY id","consistency":"linearizable"}'
rows() {
  http "$1" query "$query" 200 && jq -e --argjson want "$2" '.rows==$want' "$private/body" >/dev/null
}
write_row() {
  http "$1" execute "{\"request_id\":\"guard-$2\",\"sql\":\"INSERT INTO guard_ci VALUES ($2)\"}" 200
  managed_initial_ack_oracle "$private/body" insert_ack
  cp "$private/body" "$logs/ack-$2.json"
}
graph_query='{"cypher":"MATCH (n:Item) RETURN n.key","consistency":"linearizable"}'
graph_write() {
  command=$(jq -cn --arg key "$2" '{request_id:("graph-"+$key),cypher:"CREATE (:Item {key:$key})",args:{key:$key}}')
  http "$1" graph/execute "$command" 200
  managed_initial_ack_oracle "$private/body" graph_ack
  jq -e '.applied==true' "$private/body" >/dev/null
  cp "$private/body" "$logs/graph-ack-$2.json"
}
graph_rows() {
  http "$1" graph/query "$graph_query" 200 &&
    jq -e --argjson want "$2" '(.rows|sort)==$want' "$private/body" >/dev/null || return 1
  # shellcheck disable=SC2016 # $key is a Cypher parameter.
  http "$1" graph/query '{"cypher":"MATCH (n:Item {key:$key}) RETURN n.key","args":{"key":"b"},"consistency":"linearizable"}' 200 &&
    jq -e '.rows==[["b"]]' "$private/body" >/dev/null
}
probe() {
  challenge=$(random)
  out="$private/probe-$1"
  client_curl --config /auth/http -w '\n%{http_code}\n' \
    "http://$1:8080/recovery/probe?nonce=$challenge" > "$out"
  [ "$(tail -n1 "$out")" = "$2" ]
  if [ "$2" = 503 ]; then
    [ "$(sed '$d' "$out")" = "quorum unverified" ]
  else
    sed '$d' "$out" | jq -e --arg nonce "$challenge" --arg durability "$durability" '
      .nonce==$nonce and .status.quorum and .status.ready and .status.durability==$durability' >/dev/null
  fi
  printf 'voter=%s guard_probe=%s\n' "$1" "$2" >> "$logs/direct.txt"
}
stage bootstrap
wait_for 240 snapshot "$uid" ready "$logs/old.json"
old_ips=$(jq -r '.[].ip' "$logs/old.json")
for ip in $old_ips; do
  http "$ip" query '{"sql":"SELECT 1","consistency":"linearizable"}' 200
  jq -e '.rows==[[1]]' "$private/body" >/dev/null
done
stage preflight
wait_for 45 http rhiza-sql query '{"sql":"SELECT 1","consistency":"linearizable"}' 200
http rhiza-sql execute '{"request_id":"guard-create","sql":"CREATE TABLE guard_ci(id INTEGER PRIMARY KEY)"}' 200
managed_initial_ack_oracle "$private/body" create_ack
cp "$private/body" "$logs/ack-create.json"
write_row rhiza-sql 1
for ip in $old_ips; do rows "$ip" '[[1]]'; done
if [ "$scenario" != operator ]; then
  for key in a b c; do graph_write rhiza-sql "$key"; done
  for ip in $old_ips; do
    graph_rows "$ip" '[["a"],["b"],["c"]]'
    probe "$ip" 200
  done
fi
source_status() {
  k get rhizacluster "$source_name" -o json | jq -e --arg uid "$uid" --slurpfile old "$logs/old.json" '
    select(.metadata.uid==$uid and ([.status.bootstrapPlan.members[].podUID]|sort)==($old[0]|map(.uid)|sort)) |
    {transition:.status.authority.transition}' > "$private/source"
}
same_old() {
  snapshot "$uid" running "$private/current" && cmp "$private/current" "$logs/old.json"
}
source_status
jq -e '.transition==null' "$private/source" >/dev/null
same_old
if [ "$scenario" = bluegreen ]; then
  stage live-bluegreen
  TEST_CONTEXT="kind-$namespace" TEST_NAMESPACE="$namespace" TEST_NAMESPACE_UID="$RHIZA_HOST_NAMESPACE_UID" \
    NEW_WRITER="$RHIZA_GUARD_NEXT_IMAGE" TMPDIR="$logs" sh scripts/test-guard-livebluegreen.sh
  target=$(k get svc rhiza-sql -o json | jq -er --arg old "$uid" --arg svc "$svc_uid" '
    select(.metadata.uid==$svc and (.metadata.annotations["rhiza.mrchypark.dev/recovery-source"]//$old)==$old and
      (.metadata.annotations["rhiza.mrchypark.dev/recovery-cutover"]|test("^[0-9a-f]{64}$"))) |
    .spec.selector["rhiza.mrchypark.dev/cluster-uid"] | select(.!=$old and length>0)')
  same_old
  snapshot "$target" ready "$logs/new.json" "$RHIZA_GUARD_NEXT_IMAGE"
  stage bluegreen-stale-writers
  # Blue's exact original containers must still be alive. Explicit HTTP
  # rejection is evidence; a timeout or DNS failure must not count.
  for ip in $old_ips; do
    http "$ip" query "$query" 503
    [ "$(cat "$private/body")" = "operation unavailable" ]
    http "$ip" execute "{\"request_id\":\"stale-$ip\",\"sql\":\"INSERT INTO guard_ci VALUES (99)\"}" 503
    [ "$(cat "$private/body")" = "operation unavailable" ]
    printf 'old=%s query=503 execute=503\n' "$ip" >> "$logs/direct.txt"
  done
  write_row rhiza-sql 2
  graph_write rhiza-sql d
  for ip in $(jq -r '.[].ip' "$logs/new.json") rhiza-sql; do
    rows "$ip" '[[1],[2]]'
    graph_rows "$ip" '[["a"],["b"],["c"],["d"]]'
    printf 'green=%s rows=1,2 graph=a,b,c,d\n' "$ip" >> "$logs/direct.txt"
  done
  same_old
  stage bluegreen-retired-gc
  # After verifying fenced Blue writers stayed alive during retention, lower
  # provisionalRetentionSeconds and verify the operator auto-cleans Blue's
  # retired Deployment once Green's recoveryHistory arms successor lineage.
  k patch rhizacluster "$source_name" --type=merge -p '{"spec":{"provisionalRetentionSeconds":1}}'
  gc_deadline=$(($(date +%s)+90))
  while :; do
    if k get rhizacluster "$source_name" -o json | jq -e --arg dst "$target" '
        .status.retired.successorUID==$dst and .status.retired.deploymentCleaned==true' >/dev/null &&
       k get deployments -l "rhiza.mrchypark.dev/cluster-uid=$uid" -o json | jq -e '.items|length==0' >/dev/null &&
       k get poddisruptionbudgets -l "rhiza.mrchypark.dev/cluster-uid=$uid" -o json | jq -e '.items|length==0' >/dev/null; then
      break
    fi
    if [ "$(date +%s)" -ge "$gc_deadline" ]; then
      echo "retired Blue Deployment or PDB was not auto-cleaned after LiveBlueGreen cutover" >&2
      k get rhizacluster "$source_name" -o jsonpath='{.status}' >&2; echo >&2
      k get deployments,poddisruptionbudgets -l "rhiza.mrchypark.dev/cluster-uid=$uid" -o wide >&2 || true
      exit 1
    fi
    sleep 1
  done
  stage verified
  exit 0
fi
if [ "$scenario" = rolling ]; then
  stage rolling
  TEST_CONTEXT="kind-$namespace" TEST_NAMESPACE="$namespace" TEST_NAMESPACE_UID="$RHIZA_HOST_NAMESPACE_UID" \
    NEW_WRITER="$RHIZA_GUARD_NEXT_IMAGE" TMPDIR="$logs" sh scripts/test-guard-rolling.sh
  rows rhiza-sql '[[1]]'
  graph_rows rhiza-sql '[["a"],["b"],["c"]]'
  stage verified
  exit 0
fi
stage injection
operator_identity() {
  k get pods -l app.kubernetes.io/name=rhiza-operator -o json | jq -e --arg image "$image" '
    .items | select(length==1) | .[0] | select(.metadata.deletionTimestamp==null and
      .spec.hostNetwork!=true and .spec.serviceAccountName=="rhiza-operator" and (.spec.containers|length)==1 and
      .spec.containers[0].image==$image and .status.containerStatuses[0].ready and
      .status.containerStatuses[0].restartCount==0) |
      {name:.metadata.name,uid:.metadata.uid,id:.status.containerStatuses[0].containerID}'
}
operator_identity > "$logs/operator.json"
operator_pod=$(jq -er '.name' "$logs/operator.json")
same_operator() {
  operator_identity > "$private/operator" && cmp "$private/operator" "$logs/operator.json"
}
if [ "$chaos_kind" = podchaos ]; then
  # shellcheck source=/dev/null
  . scripts/guard-restart-chain.sh
  guard_restart_chain
  stage verified
  exit 0
fi
# Default: only the operator loses contact. Quorum: cut all three peer
# edges once and both isolated voters from the operator, never S3 or client.
inject() {
  guard
  same_old
  same_operator
  index=0
  for fault in $faults; do
  jq -n --arg scenario "$scenario" --argjson i "$index" --arg ns "$namespace" --arg id "$nonce" --arg name "$fault" --arg op "$operator_pod" --slurpfile old "$logs/old.json" '
    def scope($pods): {namespaces:[$ns],pods:{($ns):$pods}};
    ($old[0]|map(.name)) as $p |
    {apiVersion:"chaos-mesh.org/v1alpha1",kind:"NetworkChaos",
     metadata:{name:$name,namespace:$ns,labels:{"rhiza-ci-run":$id}},
     spec:{action:"partition",direction:"both",duration:"50s",mode:"all",
       selector:scope([$op]),target:{mode:"all",selector:scope($p)}}}
    | if $scenario=="handoff-async" and ($name|startswith("short-")) then .spec.duration="11s"
      elif $scenario=="quorum" or $scenario=="handoff-async" then .spec.duration="90s" |
        .spec.selector=scope([$p[$i]]) | .spec.target.selector=scope([$op]+$p[$i+1:])
      else . end' > "$private/$fault.json"
  guard
  same_old
  same_operator
  if [ "$scenario" = handoff-async ] && [ "$index" = 0 ]; then
    if [ "$fault" = "$short_fault" ]; then
      date +%s.%N > "$logs/transient-start"
    else
      date +%s.%N > "$logs/injection-start"
    fi
  fi
  k create -f "$private/$fault.json" -o jsonpath='{.metadata.uid}' > "$private/$fault.owned"
  test -s "$private/$fault.owned"
  index=$((index+1))
  done
}
check_fault() {
  for fault in $faults; do
  k get networkchaos "$fault" -o json > "$private/state" || return 1
  jq -e --arg ns "$namespace" --arg stage "$1" --rawfile uid "$private/$fault.owned" --slurpfile expected "$private/$fault.json" '
    def condition($name): any(.status.conditions[]?;.type==$name and .status=="True");
    def ids($key): [.status.experiment.containerRecords[]?|select(.selectorKey==$key)|.id]|sort;
    def wanted: map($ns+"/"+.)|sort;
    $expected[0].spec as $s |
    select(.metadata.uid==$uid and .metadata.deletionTimestamp==null and .spec.duration==$s.duration and
      .spec.action=="partition" and .spec.direction=="both" and
      (.status.experiment.containerRecords|length)==(1+($s.target.selector.pods[$ns]|length)) and
      ids(".")==($s.selector.pods[$ns]|wanted) and ids(".Target")==($s.target.selector.pods[$ns]|wanted) and
      condition($stage) and ($stage=="AllRecovered" or (condition("AllRecovered")|not)) and
      all(.status.experiment.containerRecords[];
        (.selectorKey=="." or .selectorKey==".Target") and .injectedCount==1 and
        ([.events[]?|select(.operation=="Apply")]|last.type)=="Succeeded" and
        (if $stage=="AllRecovered" then .recoveredCount==1 else .phase=="Injected" and .recoveredCount==0 end))) |
    {uid:.metadata.uid,conditions:.status.conditions,records:.status.experiment.containerRecords}' \
    "$private/state" > "$private/proof" && cp "$private/proof" "$logs/$fault-$1.json" || return 1
  done
}

reserved() {
  source_status && jq -e '(.transition.operationID|length)>0 and (.transition.targetClusterUID|length)>0' "$private/source" >/dev/null
}
if [ "$scenario" = handoff-async ]; then
  # shellcheck source=/dev/null
  . scripts/guard-async-timing.sh
  handoff_baseline
  stage sustained-partition
  start_handoff_watches
fi
inject
wait_for 25 check_fault AllInjected
same_old
same_operator
source_status
jq -e '.transition==null' "$private/source" >/dev/null
if [ "$scenario" = operator ]; then
  for ip in $old_ips; do
    rows "$ip" '[[1]]'
    printf 'during_partition=%s query=200 rows=1\n' "$ip" >> "$logs/direct.txt"
  done
else
  # The client is outside both partitions. Demand a live, explicit failure
  # from every linearizable probe before reservation; timeouts never count.
  probe_pids=
  for ip in $old_ips; do
    ( probe "$ip" 503 ) &
    probe_pids="$probe_pids $!"
  done
  for pid in $probe_pids; do wait "$pid"; done
  source_status
  jq -e '.transition==null' "$private/source" >/dev/null
  check_fault AllInjected
fi
stage reservation
wait_for "$((40*fault_count))" reserved
cp "$private/source" "$logs/reserved.json"
check_fault AllInjected
same_operator
same_old
target=$(jq -er '.transition.targetClusterUID' "$logs/reserved.json")
[ "$target" != "$uid" ]
stage recovery
if [ "$scenario" = handoff-async ]; then
  measure_handoff
fi
wait_for 90 check_fault AllRecovered
same_operator
same_old
switched() {
  k get svc rhiza-sql -o json | jq -e --arg svc "$svc_uid" --arg old "$uid" --arg new "$target" '
    select(.metadata.uid==$svc and (.metadata.annotations["rhiza.mrchypark.dev/recovery-source"]//$old)==$old and
    .spec.selector=={"rhiza.mrchypark.dev/cluster-uid":$new,"rhiza.mrchypark.dev/generation":"0"}) |
    {uid:.metadata.uid,selector:.spec.selector}' > "$logs/service.json"
}
stage activation
wait_for 180 switched
wait_for 90 snapshot "$target" ready "$logs/new.json"
anchor=$(k get rhizaclusters -o json | jq -er --arg target "$target" --slurpfile new "$logs/new.json" '
  .items | select(length==2) | .[] | select(.metadata.uid==$target and
  ([.status.bootstrapPlan.members[].podUID]|sort)==($new[0]|map(.uid)|sort)) |
  .status.authority.evidence.Anchor | select(test("^[a-f0-9]{64}$"))')
k get configmaps -o json | jq -e --arg anchor "$anchor" '
  [.items[]|select(.immutable==true and .data.anchor==$anchor and (.metadata.name|startswith("rhiza-anchor-")))]|length==1' >/dev/null
stage readback
wait_for 30 rows rhiza-sql '[[1]]'
new_ips=$(jq -r '.[].ip' "$logs/new.json")
for ip in $new_ips; do rows "$ip" '[[1]]'; done
write_row "$(jq -r '.[0].ip' "$logs/new.json")" 2
rows rhiza-sql '[[1],[2]]'
write_row rhiza-sql 3
if [ "$scenario" = quorum ] || [ "$scenario" = handoff-async ]; then
  graph_rows rhiza-sql '[["a"],["b"],["c"]]'
  for ip in $new_ips; do
    graph_rows "$ip" '[["a"],["b"],["c"]]'
    probe "$ip" 200
  done
  graph_write rhiza-sql d
fi
n=0
stage stale-writers
for ip in $old_ips; do
  n=$((n+1))
  http "$ip" query "$query" 503
  [ "$(cat "$private/body")" = "operation unavailable" ]
  http "$ip" execute "{\"request_id\":\"stale-$n\",\"sql\":\"INSERT INTO guard_ci VALUES (10$n)\"}" 503
  [ "$(cat "$private/body")" = "operation unavailable" ]
  printf 'old=%s query=503 execute=503\n' "$ip" >> "$logs/direct.txt"
  if [ "$scenario" = quorum ] || [ "$scenario" = handoff-async ]; then
    http "$ip" graph/query "$graph_query" 503
    [ "$(cat "$private/body")" = "operation unavailable" ]
    http "$ip" graph/execute "{\"request_id\":\"stale-graph-$n\",\"cypher\":\"CREATE (:Item {key:'stale'})\"}" 503
    [ "$(cat "$private/body")" = "operation unavailable" ]
    printf 'old=%s graph_query=503 graph_execute=503\n' "$ip" >> "$logs/direct.txt"
  fi
done
for ip in $new_ips; do
  rows "$ip" '[[1],[2],[3]]'
  printf 'new=%s query=200 rows=1,2,3\n' "$ip" >> "$logs/direct.txt"
done
rows rhiza-sql '[[1],[2],[3]]'
if [ "$scenario" = quorum ] || [ "$scenario" = handoff-async ]; then
  for ip in $new_ips rhiza-sql; do
    graph_rows "$ip" '[["a"],["b"],["c"],["d"]]'
    printf 'new=%s graph_query=200 exact=a,b,c,d\n' "$ip" >> "$logs/direct.txt"
  done
fi
same_old
snapshot "$target" ready "$private/current"
if [ "$scenario" = handoff-async ]; then
  for ip in $new_ips rhiza-sql; do
    check_kv "$ip" "${final_value:?}"
  done
  handoff_summary
fi
cmp "$private/current" "$logs/new.json"
reserved
cmp "$private/source" "$logs/reserved.json"
switched
stage verified
