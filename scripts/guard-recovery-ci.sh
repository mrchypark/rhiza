#!/bin/sh
# CI or explicitly approved local run. The caller owns the disposable namespace and MUST remove and verify
# it in an unconditional finalizer. This script never creates/deletes namespaces
# or changes contexts. CRDs, Chaos Mesh and namespace permissions are prerequisites.
# Invoke with sh scripts/guard-recovery-ci.sh. Provide RHIZA_HOST_KUBECONFIG,
# RHIZA_GUARD_CONTEXT (mandatory locally; no current-context required),
# RHIZA_HOST_NAMESPACE, RHIZA_HOST_NAMESPACE_UID, RHIZA_RELEASE_IMAGE (operator
# including rhiza-ha-init), and optionally RHIZA_GUARD_WRITER_IMAGE, all pinned.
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
writer=${RHIZA_GUARD_WRITER_IMAGE:-$image}
gateway=ghcr.io/versity/versitygw@sha256:30292fc2eeacc67a36993b01f7a7a5e3361a19cced0e80c1d71cfa2a4b0a2499
client=curlimages/curl:8.12.1@sha256:94e9e444bcba979c2ea12e27ae39bee4cd10bc7041a472c4727a558e213744e6
for ref in "$image" "$writer"; do
  printf '%s\n' "$ref" | grep -Eq '^[a-zA-Z0-9./:_-]+@sha256:[0-9a-f]{64}$' || exit 2
done
printf '%s\n' "$namespace" | grep -Eq '^rhiza-(guard|ha-chaos)-[a-z0-9-]+$' || exit 2
[ "${#namespace}" -le 63 ] || exit 2
printf '%s\n' "$RHIZA_HOST_NAMESPACE_UID" | grep -Eq '^[0-9a-fA-F-]{16,64}$' || exit 2
protocol=$(managed_fixture_profile_protocol "${RHIZA_MANAGED_FIXTURE_CASE:-internal}")
embedded=${RHIZA_GUARD_EMBEDDED_SQL:-false}
case "$embedded" in
  false) unavailable='operation unavailable' ;;
  true)
    # Only the managed-embedded-app test image; never point at a live app.
    [ "$writer" != "$image" ] && [ "$protocol" = rhiza-managed-request-append-only/v1 ] || exit 2
    unavailable='archive sealed'
    ;;
  *) exit 2 ;;
esac
kctl() {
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
guard
k get pods,deployments,daemonsets,services,statefulsets,rhizaclusters,networkchaos -o json | jq -e '
  all(.items[]; (.kind|IN("Pod","DaemonSet","Deployment","Service")) and
    (.metadata.labels["app.kubernetes.io/name"]=="chaos-mesh" or
     (.metadata.name|test("^chaos-(daemon|controller-manager|dashboard|dns-server|mesh)(-|$)"))))' >/dev/null
private=$(mktemp -d "$scratch/guard-private.XXXXXX")
logs=$(mktemp -d "$scratch/guard-receipts.XXXXXX")
nonce=$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')
source_name="source-$nonce"
bucket="rhiza-managed-$run_id-$nonce"
phase=setup
# Never save log lines, termination messages, free-form reasons, or Pod specs.
# The only strings derived from log input are exact allowlisted stage tokens.
guard_log_categories() {
  LC_ALL=C awk '
    {
      sub(/^[0-9\/]+ [0-9:.]+ /,"")
      if ($1=="MANAGED_HOST_OPEN_FAILURE" && $2 ~ /^stage=(host_(config|binding|plan|bootstrap|authority|prepared_identity|source|node_open|initialization)|runtime_(config|policy|wal_lock|wal_open|source_open|registration|checkpoint_load|archive_load|materializer|core_open|archive_recover|peer_open|post_checkpoint))$/) seen["open." $2]++
      if ($1=="MANAGED_SQL_QUERY_FAILURE" && $2 ~ /^stage=(host_closed|host_initial_admission|node_borrow|node_local_read|node_admission|node_server|admission_(runtime_pre|pre_control|owned_wait|read_index|wait_tip|replay|runtime_post|fixed_replay|unresolved_history)|server_(read_acquire|read_index|catchup|apply|materialize))$/) seen["query." $2]++
      if (/^managed SQL not submitted: / && $5 ~ /^stage=(validation|authority|pending|repair|admission|reservation)$/) seen["not_submitted." $5]++
      if ($1=="MANAGED_INITIAL_ADMISSION_HISTORY_REFUSED" && $2 ~ /^phase=(owned_cut|changed_cut|untrusted_recorder|changed_control|final_state)$/) seen["initial_admission." $2]++
      if (/^migration [0-9]+ failed:/) seen["migration_failed"]++
      if (/^commit outcome unknown:/) seen["commit_unknown"]++
      if (/^initializer scan failed:/) seen["initializer_scan"]++
      if (/^initializer cluster [^ ]+ failed:/) seen["initializer_cluster"]++
      if (/^initializer list item [0-9]+ failed:/) seen["initializer_item"]++
      if (/^operator leader election retry:/) seen["leader_election"]++
      if (/^panic:/) seen["panic"]++
      if (/QuePaxa quorum unavailable/) seen["quorum_unavailable"]++
      if (/context deadline exceeded/) seen["deadline"]++
      if (/object-store durability unavailable/) seen["durability_unavailable"]++
      if (/archive is sealed for recovery/) seen["archive_sealed"]++
      if (/history changed during application inspection/) seen["history_changed"]++
      if (/managed runtime has unapplied or unresolved history/) seen["history_pending"]++
    }
    END {for (key in seen) print key, seen[key]}'
}
guard_failure_diagnostics() (
  # One bounded best-effort pass before cleanup. Skip logs for an active fault.
  end=$(($(date +%s)+12))
  diag_k() { kctl --request-timeout=2s -n "$namespace" "$@"; }
  observed=$(diag_k get namespace "$namespace" -o json |
    jq -er 'select(.metadata.deletionTimestamp==null)|.metadata.uid') || exit 1
  [ "$observed" = "$RHIZA_HOST_NAMESPACE_UID" ] || exit 1
  diag_k get pods -o json | jq -e --arg source "${uid:-}" --arg target "${target:-}" --arg writer "$writer" --arg operator "$image" '
    def reason: if IN("Completed","Error","OOMKilled","CrashLoopBackOff","ImagePullBackOff","ErrImagePull","ContainerCreating","PodInitializing","CreateContainerConfigError","CreateContainerError","RunContainerError","StartError","Evicted","Unschedulable","ContainersNotReady","PodFailed","NodeLost") then . else "unknown" end;
    def number_or_null: if type=="number" then . else null end;
    def status:
      {container:.name,ready:(.ready==true),restarts:(.restartCount|number_or_null),
       state:(if .state.running then "running" elif .state.terminated then "terminated" elif .state.waiting then "waiting" else "unknown" end),
       reason:((.state.waiting.reason // .state.terminated.reason)|reason),
       exitCode:(.state.terminated.exitCode|number_or_null),
       previousReason:(.lastState.terminated.reason|reason),previousExitCode:(.lastState.terminated.exitCode|number_or_null)};
    [.items[] | .metadata.labels as $labels | $labels["rhiza.mrchypark.dev/cluster-uid"] as $id |
     (if $labels["app.kubernetes.io/name"]=="rhiza-operator" then "operator"
      elif $source!="" and $id==$source then "source"
      elif $target!="" and $id==$target then "target" else empty end) as $role |
     {role:$role,pod:.metadata.name,phase:(.status.phase|if IN("Pending","Running","Succeeded","Failed") then . else "unknown" end),
      deleting:(.metadata.deletionTimestamp!=null),hostNetwork:(.spec.hostNetwork==true),
      expectedImage:(.spec.containers[0].image==(if $role=="operator" then $operator else $writer end)),
      singleContainer:((.spec.containers|length)==1),hasIP:((.status.podIP // "")!=""),
      guardEnv:any(.spec.containers[0].env[]?;.name=="RHIZA_GENERATION_GUARD" and .value=="before-ack-guard-v1"),
      ready:any(.status.conditions[]?;.type=="Ready" and .status=="True"),
      initialized:any(.status.conditions[]?;.type=="Initialized" and .status=="True"),
      reason:((.status.reason // (.status.conditions // []|map(select(.status=="False"))|.[0].reason))|reason),
      init:[.status.initContainerStatuses[]?|select(.name|IN("rhiza-prepare-identity","rhiza-await-bootstrap-plan"))|status],
      main:[.status.containerStatuses[]?|select(.name|IN("operator","sql"))|status]}] |
    sort_by(.role,.pod)[:7] | to_entries | map(.value+{index:.key})' > "$private/diag" || exit 1
  jq -e 'map(del(.pod))' "$private/diag" > "$logs/pod-status.json" || exit 1
  case "$phase" in injection|reservation|recovery) exit 0 ;; esac
  jq -r '.[] | . as $p | (.main[], .init[]) | select(.reason!="Completed") |
    [$p.index,$p.pod,.container,(.restarts // 0)] | @tsv' "$private/diag" |
  while read -r index pod container restarts; do
    for stream in current previous; do
      [ "$stream" = current ] || [ "$restarts" -gt 0 ] || continue
      [ "$(date +%s)" -lt "$end" ] || exit 0
      printf "index=%s container=%s stream=%s\n" "$index" "$container" "$stream"
      previous=false
      if [ "$stream" = previous ]; then previous=true; fi
      diag_k logs "$pod" -c "$container" --previous="$previous" --tail=80 --limit-bytes=16384 |
        guard_log_categories
    done
  done > "$logs/log-categories.txt"
)
cleanup() {
  rc=$?
  trap - EXIT INT TERM HUP
  set +e
  fault="partition-$nonce"
  if [ "$rc" -ne 0 ]; then
    printf 'phase=%s step=%s\n' "$phase" "${bootstrap_step:-none}" > "$logs/failure.txt"
    guard_failure_diagnostics 2>/dev/null || echo 'diagnostics=unavailable' >> "$logs/failure.txt"
  fi
  if [ -f "$private/$fault.owned" ]; then
    if guard && k get networkchaos "$fault" -o json | jq -e --arg id "$nonce" --rawfile owned "$private/$fault.owned" '.metadata.uid==$owned and .metadata.labels["rhiza-ci-run"]==$id' >/dev/null; then
      k --request-timeout=85s delete networkchaos "$fault" --wait=true --timeout=75s || rc=1
      k get networkchaos "$fault" --ignore-not-found -o json > "$private/absent" || rc=1
      [ ! -s "$private/absent" ] || rc=1
    else
      rc=1
    fi
  fi
  case "$private" in "$scratch"/guard-private.??????) rm -rf "$private" || rc=1 ;; *) rc=1;; esac
  [ ! -e "$private" ] || rc=1
  printf 'phase=%s\nexit=%s\nnamespace_cleanup=caller_required\n' "$phase" "$rc" > "$logs/result.txt" || rc=1
  printf 'guard receipts: %s; caller must finalize namespace UID %s\n' "$logs" "$RHIZA_HOST_NAMESPACE_UID"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 1' INT TERM HUP
create() { guard && k create --validate=strict -f - -o name; }
random() { od -An -N32 -tx1 /dev/urandom | tr -d ' \n'; }
random > "$private/access"
random > "$private/secret"
random > "$private/admin"
printf 'header = "Authorization: Bearer %s"\n' "$(cat "$private/admin")" > "$private/http"
printf 'aws-sigv4 = "aws:amz:us-east-1:s3"\nuser = "%s:%s"\n' "$(cat "$private/access")" "$(cat "$private/secret")" > "$private/s3"
secret() {
  k create secret generic "$@" --dry-run=client -o json | jq '.immutable=true' | create
}
secret gateway-auth --from-file="$private/access" --from-file="$private/secret"
secret guard-client --from-file="$private/http" --from-file="$private/s3"
# Same isolated POSIX gateway and S3 SigV4 setup as test-operator-multins.sh.
jq -n --arg gw "$gateway" --arg client "$client" '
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
  ]}' | create
k --request-timeout=160s wait --for=condition=Ready pod/versity pod/guard-client --timeout=150s
client_curl() { k exec guard-client -- curl -q -sS --noproxy '*' --connect-timeout 2 --max-time 7 "$@"; }
client_curl --retry 6 --retry-connrefused --retry-delay 1 -f -o /dev/null http://versity:9000/_/health
[ "$(client_curl -f --config /auth/s3 -X PUT -o /dev/null -w '%{http_code}' "http://versity:9000/$bucket")" = 200 ]
jq -n --argjson embedded "$embedded" --arg init "$image" --arg writer "$writer" --arg bucket "$bucket" --arg protocol "$protocol" \
 --rawfile admin "$private/admin" --rawfile access "$private/access" --rawfile secret "$private/secret" '
 {InitImage:$init,ProfileSecretName:"runtime",PeerPort:9090,ApplicationProtocol:$protocol,EvidenceFormat:$protocol,
 GuardOnly:{Version:"before-ack-guard-v1",WriterImage:$writer,Service:"rhiza-sql",Policy:{failureGraceSeconds:8,cooldownSeconds:60,maxRecoveriesPerDay:1}},
 Storage:{enable_reconfiguration:true,admin_token:$admin,objstore_provider:"s3",objstore_endpoint:"versity:9000",
 objstore_prefix:"guard-ci",objstore_bucket:$bucket,objstore_region:"us-east-1",objstore_insecure:true,objstore_access_key:$access,
 objstore_secret_key:$secret,objstore_durability:"before-ack"}} |
 if $embedded then .EmbeddedRuntime=true | .GuardOnly.TrustedEmbeddedSQL=true else . end' > "$private/runtime.json"
secret runtime --from-file="$private/runtime.json"
kctl kustomize deploy/operator-managed > "$private/install.yaml"
yq -N -o=json -I=0 '.' "$private/install.yaml" deploy/operator/guard-only-rbac.yaml > "$private/install.jsonl"
managed_fixture_render_install "$private/install.jsonl" "$namespace" "$image" false > "$private/rendered"
jq -e --arg ns "$namespace" '
 .items |= map(select(.kind!="ClusterRole" and .kind!="ClusterRoleBinding")) |
 if all(.items[]; .metadata.namespace==$ns and (.kind|IN("ServiceAccount","Role","RoleBinding","Deployment"))) then .
 else error("unexpected install scope") end |
 (.items[]|select(.kind=="Deployment" and .metadata.name=="rhiza-operator")|.spec.template.spec.containers[]|select(.name=="operator")|.args)+=["--poll-interval=1s"]' "$private/rendered" | create
k --request-timeout=160s rollout status deployment/rhiza-operator --timeout=150s
jq -n --argjson embedded "$embedded" --arg name "$source_name" --arg writer "$writer" --arg protocol "$protocol" '
 {apiVersion:"rhiza.mrchypark.dev/v1alpha2",kind:"RhizaCluster",metadata:{name:$name},
 spec:{logicalID:$name,genesisIntent:"Create",replicas:3,automaticRecovery:"A",applicationProtocol:$protocol,
 runtimeProfileRef:{name:"runtime",key:"runtime.json"},workload:{podTemplate:{spec:{containers:[{name:"sql",image:$writer}]}}}}} |
 if $embedded then .spec.workload.podTemplate.spec.containers[0] += {
   ports:[{name:"http",containerPort:8080,protocol:"TCP"}],
   readinessProbe:{httpGet:{path:"/readyz",port:8080},timeoutSeconds:3}
 } else . end' | create
uid=$(k get rhizaclusters "$source_name" -o json | jq -er '.metadata.uid|select(length>0)')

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
  jq -e --arg writer "$writer" --arg ready "$2" '
    .items | select(length==3 and all(.[];
      .metadata.deletionTimestamp==null and .spec.hostNetwork!=true and .status.phase=="Running" and
      (.spec.containers|length)==1 and .spec.containers[0].image==$writer and
      any(.spec.containers[0].env[]?;.name=="RHIZA_GENERATION_GUARD" and .value=="before-ack-guard-v1") and
      (.status.containerStatuses|length)==1 and (.status.containerStatuses[0] |
       .name=="sql" and .state.running!=null and .restartCount==0 and
       (.containerID|length)>0 and ($ready!="ready" or .ready)))) |
    map({name:.metadata.name,uid:.metadata.uid,ip:.status.podIP,id:.status.containerStatuses[0].containerID}) |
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
old_local() {
  http "$1" query '{"sql":"SELECT id FROM guard_ci ORDER BY id","consistency":"local"}' 200 &&
    jq -es 'length==1 and .[0].rows==[[1]]' "$private/body" >/dev/null
}
# The reference host redacts errors in HTTP. Require one fresh typed
# durability diagnostic for this operation, not a prior probe's 503.
denial_count() {
  k logs "$1" -c sql > "$private/writer-log" || return 1
  awk -v op="$2" 'index($0,"managed SQL unavailable operation=" op " code=durability_unavailable stage="){n++} END{print n+0}' "$private/writer-log"
}
require_denial() {
  if [ "$embedded" = false ]; then
    pod_name=$(jq -er --arg ip "$1" '.[] | select(.ip==$ip) | .name' "$logs/old.json") || return 1
    prior=$(denial_count "$pod_name" "$2") || return 1
  fi
  http "$1" "$2" "$3" 503 || return 1
  # http.Error appends a newline; curl's status separator contributes another.
  printf '%s\n\n' "$unavailable" | cmp -s - "$private/body" || return 1
  if [ "$embedded" = false ]; then
    [ "$(denial_count "$pod_name" "$2")" -eq "$((prior+1))" ]
  fi
}
write_row() {
  http "$1" execute "{\"request_id\":\"guard-$2\",\"sql\":\"INSERT INTO guard_ci VALUES ($2)\"}" 200
  managed_initial_ack_oracle "$private/body" insert_ack
  cp "$private/body" "$logs/ack-$2.json"
}
phase=bootstrap
bootstrap_step=source_snapshot
wait_for 240 snapshot "$uid" ready "$logs/old.json"
bootstrap_step=direct_linearizable
old_ips=$(jq -r '.[].ip' "$logs/old.json")
for ip in $old_ips; do
  http "$ip" query '{"sql":"SELECT 1","consistency":"linearizable"}' 200
  jq -e '.rows==[[1]]' "$private/body" >/dev/null
done
bootstrap_step=service_create
jq -n --arg uid "$uid" '{apiVersion:"v1",kind:"Service",metadata:{name:"rhiza-sql"},
 spec:{selector:{"rhiza.mrchypark.dev/cluster-uid":$uid,"rhiza.mrchypark.dev/generation":"0"},ports:[{port:8080}]}}' | create

svc_uid=$(k get svc rhiza-sql -o json | jq -er '.metadata.uid')
bootstrap_step=service_query
wait_for 45 http rhiza-sql query '{"sql":"SELECT 1","consistency":"linearizable"}' 200
bootstrap_step=create_table
http rhiza-sql execute '{"request_id":"guard-create","sql":"CREATE TABLE guard_ci(id INTEGER PRIMARY KEY)"}' 200
managed_initial_ack_oracle "$private/body" create_ack
bootstrap_step=insert
write_row rhiza-sql 1
bootstrap_step=direct_readback
for ip in $old_ips; do rows "$ip" '[[1]]'; done
source_status() {
  k get rhizacluster "$source_name" -o json | jq -e --arg uid "$uid" --slurpfile old "$logs/old.json" '
    select(.metadata.uid==$uid and ([.status.bootstrapPlan.members[].podUID]|sort)==($old[0]|map(.uid)|sort)) |
    {transition:.status.authority.transition}' > "$private/source"
}
same_old() {
  snapshot "$uid" running "$private/current" && cmp "$private/current" "$logs/old.json"
}
bootstrap_step=source_authority
source_status
jq -e '.transition==null' "$private/source" >/dev/null
bootstrap_step=source_identity
same_old
bootstrap_step=none
phase=injection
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
# Only the operator loses contact; the original quorum remains connected.
inject() {
  guard
  same_old
  same_operator
  fault="partition-$nonce"
  jq -n --arg ns "$namespace" --arg id "$nonce" --arg name "$fault" --arg op "$operator_pod" --slurpfile old "$logs/old.json" '
    def scope($pods): {namespaces:[$ns],pods:{($ns):$pods}};
    ($old[0]|map(.name)) as $p |
    {apiVersion:"chaos-mesh.org/v1alpha1",kind:"NetworkChaos",
     metadata:{name:$name,namespace:$ns,labels:{"rhiza-ci-run":$id}},
     spec:{action:"partition",direction:"both",duration:"50s",mode:"all",
       selector:scope([$op]),target:{mode:"all",selector:scope($p)}}}' > "$private/$fault.json"
  k create -f "$private/$fault.json" -o jsonpath='{.metadata.uid}' > "$private/$fault.owned"
  test -s "$private/$fault.owned"
}
check_fault() {
  fault="partition-$nonce"
  k get networkchaos "$fault" -o json > "$private/state" || return 1
  jq -e --arg ns "$namespace" --arg stage "$1" --rawfile uid "$private/$fault.owned" --slurpfile expected "$private/$fault.json" '
    def condition($name): any(.status.conditions[]?;.type==$name and .status=="True");
    def ids($key): [.status.experiment.containerRecords[]?|select(.selectorKey==$key)|.id]|sort;
    def wanted: map($ns+"/"+.)|sort;
    $expected[0].spec as $s |
    select(.metadata.uid==$uid and .metadata.deletionTimestamp==null and .spec.duration==$s.duration and
      .spec.action=="partition" and .spec.direction=="both" and
      (.status.experiment.containerRecords|length)==4 and
      ids(".")==($s.selector.pods[$ns]|wanted) and ids(".Target")==($s.target.selector.pods[$ns]|wanted) and
      condition($stage) and ($stage=="AllRecovered" or (condition("AllRecovered")|not)) and
      all(.status.experiment.containerRecords[];
        (.selectorKey=="." or .selectorKey==".Target") and .injectedCount==1 and
        ([.events[]?|select(.operation=="Apply")]|last.type)=="Succeeded" and
        (if $stage=="AllRecovered" then .recoveredCount==1 else .phase=="Injected" and .recoveredCount==0 end))) |
    {uid:.metadata.uid,conditions:.status.conditions,records:.status.experiment.containerRecords}' \
    "$private/state" > "$private/proof" && cp "$private/proof" "$logs/$fault-$1.json"
}

reserved() {
  source_status && jq -e '(.transition.operationID|length)>0 and (.transition.targetClusterUID|length)>0' "$private/source" >/dev/null
}
inject
wait_for 25 check_fault AllInjected
same_old
same_operator
source_status
jq -e '.transition==null' "$private/source" >/dev/null
for ip in $old_ips; do
  rows "$ip" '[[1]]'
  printf 'during_partition=%s query=200 rows=1\n' "$ip" >> "$logs/direct.txt"
done
phase=reservation
wait_for 40 reserved
cp "$private/source" "$logs/reserved.json"
check_fault AllInjected
same_operator
same_old
target=$(jq -er '.transition.targetClusterUID' "$logs/reserved.json")
[ "$target" != "$uid" ]
phase=recovery
wait_for 90 check_fault AllRecovered
same_operator
same_old
switched() {
  k get svc rhiza-sql -o json | jq -e --arg svc "$svc_uid" --arg old "$uid" --arg new "$target" '
    select(.metadata.uid==$svc and .metadata.annotations["rhiza.mrchypark.dev/recovery-source"]==$old and
    .spec.selector=={"rhiza.mrchypark.dev/cluster-uid":$new,"rhiza.mrchypark.dev/generation":"0"}) |
    {uid:.metadata.uid,selector:.spec.selector}' > "$logs/service.json"
}
phase=activation
wait_for 180 switched
wait_for 90 snapshot "$target" ready "$logs/new.json"
anchor=$(k get rhizaclusters -o json | jq -er --arg target "$target" --slurpfile new "$logs/new.json" '
  .items | select(length==2) | .[] | select(.metadata.uid==$target and
  ([.status.bootstrapPlan.members[].podUID]|sort)==($new[0]|map(.uid)|sort)) |
  .status.authority.evidence.Anchor | select(test("^[a-f0-9]{64}$"))')
k get configmaps -o json | jq -e --arg anchor "$anchor" '
  [.items[]|select(.immutable==true and .data.anchor==$anchor and (.metadata.name|startswith("rhiza-anchor-")))]|length==1' >/dev/null
phase=readback
wait_for 30 rows rhiza-sql '[[1]]'
new_ips=$(jq -r '.[].ip' "$logs/new.json")
for ip in $new_ips; do rows "$ip" '[[1]]'; done
write_row "$(jq -r '.[0].ip' "$logs/new.json")" 2
rows rhiza-sql '[[1],[2]]'
write_row rhiza-sql 3
same_old
n=0
for ip in $old_ips; do
  n=$((n+1))
  old_local "$ip"
  require_denial "$ip" query "$query"
  require_denial "$ip" execute "{\"request_id\":\"stale-$n\",\"sql\":\"INSERT INTO guard_ci VALUES (10$n)\"}"
  old_local "$ip"
  printf 'old=%s local_before=200 query=503 execute=503 local_after=200 rows=1 embedded=%s denial="%s"\n' "$ip" "$embedded" "$unavailable" >> "$logs/direct.txt"
done
for ip in $new_ips; do
  rows "$ip" '[[1],[2],[3]]'
  printf 'new=%s query=200 rows=1,2,3\n' "$ip" >> "$logs/direct.txt"
done
rows rhiza-sql '[[1],[2],[3]]'
same_old
snapshot "$target" ready "$private/current"
cmp "$private/current" "$logs/new.json"
reserved
cmp "$private/source" "$logs/reserved.json"
switched
phase=verified
