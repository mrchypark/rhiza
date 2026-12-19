#!/bin/sh
# shellcheck disable=SC1091
# Actual controllers, owned disposable Kind only; no load/performance claim.
set -eu
cd "$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"

autoscale_hpa_oracle() {
  jq -e --argjson n "$2" --arg owner "$3" '
    .spec.scaleTargetRef=={apiVersion:"rhiza.mrchypark.dev/v1alpha2",kind:"RhizaCluster",name:"sql"} and
    .spec.minReplicas==3 and .spec.maxReplicas==5 and
    .status.currentReplicas==$n and .status.desiredReplicas==$n and
    any(.status.conditions[]?; .type=="ScalingActive" and .status=="True") and
    any(.status.currentMetrics[]?; .type=="Resource" and .resource.name=="memory" and .resource.current.averageValue!=null) and
    (if $owner=="" then (.metadata.ownerReferences//[]|length)==0
     else any(.metadata.ownerReferences[]?; .uid==$owner and .kind=="ScaledObject" and .controller==true) end)
  ' "$1" >/dev/null
}
autoscale_policy_window_remaining() {
  # A recent scale-up can offset scale-down rate accounting. Expire its real
  # policy window before reversing direction; do not infer it from phase start.
  jq -er --argjson now "$2" '
    (.status.lastScaleTime | fromdateiso8601) as $last |
    [.spec.behavior.scaleUp.policies[], .spec.behavior.scaleDown.policies[]] as $policies |
    if $last>$now or ($policies|length)==0 or
      any($policies[]; .type!="Pods" or .value!=1 or
        (.periodSeconds|type)!="number" or .periodSeconds<1 or .periodSeconds>1800)
    then error("invalid autoscale policy window")
    else ([0, ($last+($policies|map(.periodSeconds)|max)+1-$now)]|max) end' "$1"
}
autoscale_intermediate_oracle() {
  ai_prefix=$1 ai_goal=$2 ai_sequence=$3 ai_out=$4
  ai_ids=$(jq -er '.items[].metadata.uid' "$ai_prefix-pods.json" | while IFS= read -r ai_uid; do managed_functional_node_id "$ai_uid"; done | jq -Rsc 'split("\n")|map(select(length>0))|sort') || return 1
  jq -n -e --argjson goal "$ai_goal" --arg sequence "$ai_sequence" --arg uid "$5" --arg deployment "$6" --arg hpa "$7" --arg owner "$8" --argjson ids "$ai_ids" \
    --slurpfile cr "$ai_prefix-cr.json" --slurpfile dep "$ai_prefix-deployment.json" --slurpfile pods "$ai_prefix-pods.json" --slurpfile eps "$ai_prefix-endpoints.json" --slurpfile hpas "$ai_prefix-hpa.json" '
    $cr[0] as $c | $c.status.repair as $repair | $pods[0].items as $p | $dep[0].items as $d |
    [$p[].metadata.uid]|sort as $podUIDs |
    [$eps[0].subsets[]?.addresses[]?.targetRef.uid]|sort as $endpointUIDs |
    $hpas[0].items as $h |
    if $c.metadata.uid==$uid and $c.status.replicas==4 and $c.status.appliedVoterCount==4 and
      (($sequence=="add" and $goal==5 and $c.spec.replicas>=4 and $c.spec.replicas<=5) or
       ($sequence=="leave" and $goal==3 and $c.spec.replicas>=3 and $c.spec.replicas<=4)) and
      $repair.state=="Completed" and $repair.plan.sequence==$sequence and
      $repair.completion.kind=="Terminal" and $repair.completion.configID==($repair.plan.expectedConfigID+1) and
      $repair.completion.operationID==$repair.plan.operationID and
      ($repair.plan.operationID|type)=="string" and ($repair.plan.operationID|length)>0 and
      $repair.plan.finalVoterIDs==$repair.completion.finalVoterIDs and
      ($repair.completion.finalVoterIDs|sort)==$ids and ($ids|length)==4 and ($ids|unique|length)==4 and
      ($d|length)==1 and $d[0].metadata.uid==$deployment and $d[0].spec.replicas==4 and
      $d[0].status.observedGeneration==$d[0].metadata.generation and
      $d[0].status.replicas==4 and $d[0].status.readyReplicas==4 and $d[0].status.availableReplicas==4 and $d[0].status.updatedReplicas==4 and
      ($p|length)==4 and ($podUIDs|unique|length)==4 and
      all($p[];(.metadata.uid|type)=="string" and (.metadata.uid|length)>0 and .metadata.deletionTimestamp==null and any(.status.conditions[]?;.type=="Ready" and .status=="True")) and
      $endpointUIDs==$podUIDs and ([$eps[0].subsets[]?.notReadyAddresses[]?]|length)==0 and
      ($h|length)==1 and $h[0].metadata.uid==$hpa and
      $h[0].spec.minReplicas==3 and $h[0].spec.maxReplicas==5 and
      $h[0].spec.scaleTargetRef=={apiVersion:"rhiza.mrchypark.dev/v1alpha2",kind:"RhizaCluster",name:"sql"} and
      $h[0].status.desiredReplicas==$c.spec.replicas and
      any($h[0].status.conditions[]?;.type=="ScalingActive" and .status=="True") and
      any($h[0].status.currentMetrics[]?;.type=="Resource" and .resource.name=="memory" and .resource.current.averageValue!=null) and
      (if $owner=="" then ($h[0].metadata.ownerReferences//[]|length)==0 else any($h[0].metadata.ownerReferences[]?;.uid==$owner and .controller==true) end)
    then {finalGoal:$goal,desiredReplicas:$c.spec.replicas,target:4,appliedVoterCount:4,sequence:$sequence,
      certifiedRoster:$ids,readyIDs:$ids,endpointPodUIDs:$endpointUIDs,hpaUID:$hpa,
      operationID:$repair.plan.operationID,planExpectedConfigID:$repair.plan.expectedConfigID,completionConfigID:$repair.completion.configID}
    else error("autoscale intermediate actual roster/goal/controller mismatch") end' > "$ai_out"
}
cleanup_result() { if [ "$1" -eq 0 ] && [ "$2" -ne 0 ]; then echo 1; else echo "$1"; fi; }
autoscale_prepare_audit_log() {
  mkdir "$logs/audit"
  # Preserve runner ownership when the container's root audit writer opens the bind-mounted file.
  (umask 077; : > "$logs/audit/audit.log")
}
autoscale_diagnostic_get() {
  diag_key=$1 diag_output=$2 diag_limit=$3
  diag_remaining=$((diag_deadline-$(date +%s)))
  [ "$diag_remaining" -gt 0 ] || return 124
  [ "$diag_remaining" -le 5 ] || diag_remaining=5
  date -u +%FT%TZ > "$diag_output.time"
  if curl -q --silent --show-error --noproxy '*' --max-time "$diag_remaining" --max-filesize "$diag_limit" --config "$private/s3.curl" --dump-header "$diag_output.headers" --output "$diag_output.body" --write-out '%{http_code}' "http://127.0.0.1:$storage_port/$bucket/$diag_key" > "$diag_output.http-code" 2> "$diag_output.stderr"; then diag_curl_exit=0; else diag_curl_exit=$?; fi
  printf '%s\n' "$diag_curl_exit" > "$diag_output.exit"
  if [ "$diag_curl_exit" != 0 ]; then rm -f "$diag_output.body"; return "$diag_curl_exit"; fi
  if [ "$(cat "$diag_output.http-code")" != 200 ]; then rm -f "$diag_output.body"; return 1; fi
  [ -f "$diag_output.body" ] || return 1
  if [ "$(wc -c < "$diag_output.body")" -gt "$diag_limit" ]; then rm -f "$diag_output.body"; return 1; fi
}
autoscale_failure_capture() {
  diag_dir="$logs/failure-capture"
  (umask 077; mkdir "$diag_dir") || return 1
  if timeout --signal=KILL "${3-45}" env logs="$logs" private="$private" nonce="$nonce" bucket="${bucket-}" storage_forward_pid="${storage_forward_pid-}" storage_port="${storage_port-}" uid="$uid" namespace="$namespace" context="$context" sh "$0" "${2---failure-capture}"; then diag_exit=0; else diag_exit=$?; fi
  # The watchdog can kill a collector before its EXIT trap. Remove only its
  # two unpublished private buffers; never publish an unchecked partial log.
  rm -f "$private/autoscale-log-current.pending" "$private/autoscale-log-previous.pending" || return 1
  # GNU timeout reports SIGKILL as 137; keep the diagnostic timeout distinct from the test failure.
  [ "$diag_exit" != 137 ] || diag_exit=124
  printf 'original_exit=%s\ndiagnostic_exit=%s\nbudget_seconds=%s\n' "$1" "$diag_exit" "${3-45}" > "$diag_dir/result.txt"
  return "$diag_exit"
}
autoscale_failure_capture_archive() (
  diag_stage=storage_auth diag_rc=0
  trap 'diag_rc=$?; printf "stage=%s\nexit=%s\n" "$diag_stage" "$diag_rc" > "$diag_dir/archive-result.txt"; exit "$diag_rc"' EXIT
  diag_prefix=$(jq -er '.status.repair.preparedHandoff.sourcePrefix // empty' "$diag_source") || {
    printf '%s\n' 'SKIP: no preparedHandoff sourcePrefix; archive scope unproven; no list or object requests performed' > "$diag_dir/archive-status.txt"
    diag_stage=scope_unavailable
    exit 0
  }
  diag_stage=scope_validation
  diag_uid_hex=$(printf '%s' "$uid" | od -An -tx1 | tr -d ' \n')
  if ! printf '%s\n' "$diag_prefix" | grep -Eq "^cluster/clusters/$diag_uid_hex/generations/0/assignments/[a-f0-9]+/rhiza-c-[a-f0-9]{64}$"; then
    printf '%s\n' 'SKIP: archive sourcePrefix does not prove the owned scope; no list or object requests performed' > "$diag_dir/archive-status.txt"
    diag_stage=scope_rejected
    exit 0
  fi
  diag_stage=storage_auth
  [ -s "$private/s3.curl" ] && [ "${bucket-}" = "autoscale-$nonce" ] || exit 2
  [ -n "${storage_forward_pid-}" ] && kill -0 "$storage_forward_pid" 2>/dev/null || exit 2
  ps -p "$storage_forward_pid" -o pid=,ppid=,lstart=,comm= > "$diag_dir/forward.identity" || exit 2
  cmp "$logs/process-$storage_forward_pid.identity" "$diag_dir/forward.identity" >/dev/null || exit 2
  case "${storage_port-}" in ''|*[!0-9]*) exit 2 ;; esac
  [ "$storage_port" -ge 1 ] && [ "$storage_port" -le 65535 ] || exit 2
  printf '%s\n' "$diag_prefix" > "$diag_dir/source-prefix.txt"
  diag_query=$(printf '%s/' "$diag_prefix" | jq -sRr @uri)
  diag_stage=archive_list
  autoscale_diagnostic_get "?list-type=2&max-keys=128&prefix=$diag_query" "$diag_dir/list" 262144 || exit $?
  diag_stage=archive_list_parse
  yq -p=xml -o=json '.' "$diag_dir/list.body" > "$diag_dir/list.json" || exit 1
  jq -e --arg prefix "$diag_prefix/" '
    .ListBucketResult as $b | ($b.Contents//[]|if type=="array" then . else [.] end) as $objects |
    if ($b.IsTruncated|tostring)!="false" or (all($objects[];.Key|startswith($prefix))|not) then error("incomplete or out-of-scope diagnostic list") else
      $objects|map({Key,Size:(.Size|tonumber),ETag,LastModified})|
      map(select(.Key|ltrimstr($prefix)|test("^(checkpoint/(CURRENT|roots/[0-9]{20}_[a-f0-9]{64}[.]json)|archive/(head[.]bin|blocks/[a-f0-9]{64}_[0-9]{20}[.]bin))$")))|
      if length>64 or (map(.Key)|unique|length)!=length or any(.[];.Size<0 or .Size>2097152) or (map(.Size)|add//0)>16777216 or
         ([.[]|select(.Key|endswith("/checkpoint/CURRENT"))]|length)!=1 or ([.[]|select(.Key|contains("/checkpoint/roots/"))]|length)==0 or ([.[]|select(.Key|endswith("/archive/head.bin"))]|length)!=1
      then error("missing or oversized diagnostic object set") else sort_by([(if .Key|contains("/checkpoint/") then 0 else 1 end),.Key]) end
    end' "$diag_dir/list.json" > "$diag_dir/objects.json" || exit 1
  jq -r '.[].Key' "$diag_dir/objects.json" > "$diag_dir/keys.txt" || exit 1
  diag_bytes=0
  diag_stage=archive_objects
  while IFS= read -r diag_object; do
    diag_digest=$(printf '%s' "$diag_object" | shasum -a 256 | awk '{print $1}')
    diag_limit=$((16777216-diag_bytes))
    [ "$diag_limit" -gt 0 ] || exit 1
    [ "$diag_limit" -le 2097152 ] || diag_limit=2097152
    autoscale_diagnostic_get "$diag_object" "$diag_dir/$diag_digest" "$diag_limit" || exit $?
    diag_bytes=$((diag_bytes+$(wc -c < "$diag_dir/$diag_digest.body")))
    [ "$diag_bytes" -le 16777216 ] || exit 1
    printf '%s\t%s\n' "$diag_digest" "$diag_object" >> "$diag_dir/index.tsv"
  done < "$diag_dir/keys.txt"
  printf '%s\n' 'PASS: bounded archive observation completed' > "$diag_dir/archive-status.txt"
)
autoscale_diagnostic_pod_identity() {
  diag_remaining=$((diag_deadline-$(date +%s)))
  [ "$diag_remaining" -gt 0 ] || return 124
  [ "$diag_remaining" -le 3 ] || diag_remaining=3
  kubectl --kubeconfig "$private/kubeconfig" --context "$context" --request-timeout="${diag_remaining}s" -n "$namespace" get pod "$diag_pod" -o json 2>/dev/null |
    jq -es --arg uid "$diag_pod_uid" --arg cluster "$uid" --arg ns "$namespace" 'length==1 and (.[0]|.metadata.uid==$uid and .metadata.namespace==$ns and .metadata.labels["rhiza.mrchypark.dev/cluster-uid"]==$cluster and any(.spec.containers[]?;.name=="sql"))' >/dev/null 2>&1
}
autoscale_failure_capture_logs() (
  diag_stage=pod_scope diag_rc=0
  trap 'diag_rc=$?; rm -f "$private/autoscale-log-current.pending" "$private/autoscale-log-previous.pending" || diag_rc=1; printf "stage=%s\nexit=%s\n" "$diag_stage" "$diag_rc" > "$diag_dir/pod-logs-result.txt"; exit "$diag_rc"' EXIT
  diag_pods=${diag_source%-cr.json}-pods.json
  [ -f "$diag_pods" ] || exit 2
  jq -er --arg uid "$uid" --arg ns "$namespace" '
    [.items[]|select(.metadata.namespace==$ns and .metadata.labels["rhiza.mrchypark.dev/cluster-uid"]==$uid and any(.spec.containers[]?;.name=="sql"))] |
    if length<1 or length>5 then error("missing or oversized owned Pod set") else
      .[] | [.metadata.name,.metadata.uid,([.status.containerStatuses[]?|select(.name=="sql")|.restartCount]|first // 0)] | @tsv end' "$diag_pods" > "$diag_dir/pod-targets.tsv" || exit 2
  diag_log_failure=0
  while IFS="$(printf '\t')" read -r diag_pod diag_pod_uid diag_restarts; do
      printf '%s\n' "$diag_pod" | grep -Eq '^[a-z0-9][a-z0-9.-]*$' || exit 2
      diag_stage=pod_identity
      if ! autoscale_diagnostic_pod_identity; then
        printf '%s\tidentity\tFAIL\n' "$diag_pod" >> "$diag_dir/pod-logs-status.tsv"
        diag_log_failure=1
        continue
      fi
      for diag_version in current previous; do
        diag_stage="pod_logs_$diag_version"
        diag_remaining=$((diag_deadline-$(date +%s)))
        [ "$diag_remaining" -gt 0 ] || exit 124
        [ "$diag_remaining" -le 3 ] || diag_remaining=3
        set --
        [ "$diag_version" != previous ] || set -- --previous
        # Controlled CI fixture logs only. The byte limit is not a guarantee
        # that arbitrary application output is secret-free. Drop raw CLI errors.
        diag_pending="$private/autoscale-log-$diag_version.pending"
        if kubectl --kubeconfig "$private/kubeconfig" --context "$context" --request-timeout="${diag_remaining}s" -n "$namespace" logs "$diag_pod" -c sql --tail=200 --limit-bytes=65536 "$@" > "$diag_pending" 2>/dev/null; then diag_log_exit=0; diag_log_status=PASS; else
          diag_log_exit=$?; diag_log_status=FAIL
          if [ "$diag_version" = previous ] && [ "$diag_restarts" = 0 ]; then diag_log_status=SKIP_previous_unavailable_restart_zero; else diag_log_failure=1; fi
        fi
        printf '%s\n' "$diag_log_exit" > "$diag_dir/$diag_pod-sql-$diag_version.exit"
        if ! autoscale_diagnostic_pod_identity; then
          rm -f "$private/autoscale-log-current.pending" "$private/autoscale-log-previous.pending"
          rm -f "$diag_dir/$diag_pod-sql-current.log" "$diag_dir/$diag_pod-sql-previous.log"
          printf '%s\n' 'INVALID: exact Pod identity could not be revalidated after name-based logs; collected output discarded' > "$diag_dir/$diag_pod-logs-invalid.txt"
          printf '%s\t%s\tINVALID_identity_after_logs\n' "$diag_pod" "$diag_version" >> "$diag_dir/pod-logs-status.tsv"
          diag_log_failure=1
          break
        fi
        mv "$diag_pending" "$diag_dir/$diag_pod-sql-$diag_version.log" || exit 1
        printf '%s\t%s\t%s\n' "$diag_pod" "$diag_version" "$diag_log_status" >> "$diag_dir/pod-logs-status.tsv"
      done
  done < "$diag_dir/pod-targets.tsv"
  [ "$diag_log_failure" = 0 ] || exit 1
)
autoscale_failure_capture_body() (
  umask 077
  diag_dir="$logs/failure-capture"
  diag_deadline=$(( $(date +%s) + 45 ))
  diag_source=''
  for diag_cr in "$logs"/snapshot-*-cr.json; do [ ! -f "$diag_cr" ] || diag_source=$diag_cr; done
  if [ -z "$diag_source" ] || ! jq -e --arg uid "$uid" '.metadata.uid==$uid' "$diag_source" >/dev/null; then
    printf '%s\n' 'FAIL: cluster identity snapshot unavailable; neither logs nor archive collected' > "$diag_dir/scope-status.txt"
    exit 2
  fi
  if autoscale_failure_capture_logs; then diag_logs_exit=0; else diag_logs_exit=$?; fi
  if autoscale_failure_capture_archive; then diag_archive_exit=0; else diag_archive_exit=$?; fi
  printf 'pod_logs_exit=%s\narchive_exit=%s\n' "$diag_logs_exit" "$diag_archive_exit" > "$diag_dir/stages.txt"
  [ "$diag_logs_exit" = 0 ] || exit "$diag_logs_exit"
  exit "$diag_archive_exit"
)
autoscale_expected_rows() {
  jq -se --argjson count "${2:-11}" 'if length==$count and map(.[0])==[range(1;$count+1)] and (map(.[1])|unique|length)==$count then . else error("expected \($count) distinct committed phase rows in ID order") end' "$1"
}
autoscale_final_rows_oracle() {
  jq -e --slurpfile expected "$2" --argjson count "${3:-11}" '($expected|length)==1 and ($expected[0]|length)==$count and .rows==$expected[0]' "$1" >/dev/null
}
memory_thresholds() {
  jq --slurpfile pods "$2" '
    def bytes:
      capture("^(?<n>[0-9.]+)(?<u>Ki|Mi|Gi|Ti|k|M|G|T)?$") |
      (.n|tonumber) * ({"":1,Ki:1024,Mi:1048576,Gi:1073741824,Ti:1099511627776,k:1000,M:1000000,G:1000000000,T:1000000000000}[.u//""]);
    ($pods[0].items|map(.metadata.name)|sort) as $names |
    [.items[]|select(.metadata.name as $n|$names|index($n))] as $metrics |
    if ($names|length)<3 or ($metrics|map(.metadata.name)|sort)!=$names then error("missing actual voter metrics") else
      [$metrics[]|[.containers[].usage.memory|bytes]|add] | (add/length|ceil) as $m |
      if $m<=10 then error("invalid memory mean") else {meanBytes:$m,lowBytes:($m/10|floor),highBytes:($m*10|ceil),podNames:$names} end
    end' "$1"
}
memory_metrics_ready() {
  jq -e --slurpfile pods "$2" '
    if (.items|type)!="array" then error("invalid PodMetrics response") else
      ($pods[0].items|map(.metadata.name)|sort) as $names |
      [.items[]|select(.metadata.name as $name|$names|index($name))|.metadata.name]|sort|.==$names
    end' "$1" >/dev/null
}
capture_metrics() {
  # APIService readiness precedes new Pods' first scrape; allow four default 15s scrape intervals.
  metrics_deadline=$(( $(date +%s) + 60 )) metrics_attempt=0
  while :; do
    metrics_attempt=$((metrics_attempt+1))
    metrics_raw="$logs/$phase-metrics-$metrics_attempt.json"
    if k get --raw "/apis/metrics.k8s.io/v1beta1/namespaces/$namespace/pods" > "$metrics_raw" 2> "$metrics_raw.stderr"; then metrics_rc=0; else metrics_rc=$?; fi
    printf '%s\n' "$metrics_rc" > "$metrics_raw.exit"
    [ "$metrics_rc" = 0 ] || return "$metrics_rc"
    if memory_metrics_ready "$metrics_raw" "$prefix-pods.json"; then
      memory_thresholds "$metrics_raw" "$prefix-pods.json" > "$logs/$phase-thresholds.json" || return $?
      cp "$metrics_raw" "$logs/$phase-metrics.json" || return $?
      low=$(jq -r '.lowBytes|tostring' "$logs/$phase-thresholds.json")
      high=$(jq -r '.highBytes|tostring' "$logs/$phase-thresholds.json")
      return 0
    else
      readiness_rc=$?
      [ "$readiness_rc" = 1 ] || return "$readiness_rc"
    fi
    [ "$(date +%s)" -lt "$metrics_deadline" ] || { echo 'actual voter PodMetrics did not become available' >&2; return 1; }
    sleep 2
  done
}
scale_audit_oracle() {
  jq -s --arg uid "$2" --arg deployment "$3" --arg actor "$4" --arg deploymentName "$5" --slurpfile windows "$6" -f scripts/ha-operator-autoscale-audit.jq "$1"
}
kcm_hpa_actor() {
  jq -er '
    if (.items|length)!=1 then error("expected one KCM") else
      [.items[0].spec.containers[]|select(.name=="kube-controller-manager")|(.command[]?,.args[]?)] as $args |
      [$args[]|select(startswith("--use-service-account-credentials"))] as $flags |
      if $flags==["--use-service-account-credentials=true"] then
        "system:serviceaccount:kube-system:horizontal-pod-autoscaler"
      else error("KCM must explicitly specify exactly one --use-service-account-credentials=true") end
    end' "$1"
}
register_owned_pid() {
  registered_pid=$1
  pids="$pids $registered_pid"
  ps -p "$registered_pid" -o pid=,ppid=,lstart=,comm= > "$logs/process-$registered_pid.identity" || return 1
  [ "$(ps -p "$registered_pid" -o ppid= | tr -d ' ')" = "$$" ] || return 1
  [ "$(ps -p "$registered_pid" -o comm= | awk '{sub(/^.*\//,"");print $1}')" = "${2-kubectl}" ] || return 1
}
stop_owned_pid() {
  stopped_pid=$1
  if ! kill -0 "$stopped_pid" 2>/dev/null; then wait "$stopped_pid" 2>/dev/null || :; return 0; fi
  ps -p "$stopped_pid" -o pid=,ppid=,lstart=,comm= > "$logs/process-$stopped_pid.before-stop" || return 1
  cmp "$logs/process-$stopped_pid.identity" "$logs/process-$stopped_pid.before-stop" >/dev/null || return 1
  [ "$(ps -p "$stopped_pid" -o ppid= | tr -d ' ')" = "$$" ] || return 1
  # These exec'd kubectl clients use Kind client certificates, never auth-plugin subprocesses.
  ps -axo pid=,ppid= | awk -v parent="$stopped_pid" '$2==parent{print $1}' > "$logs/process-$stopped_pid.children" || return 1
  [ ! -s "$logs/process-$stopped_pid.children" ] || { echo "unexpected client children; retained process $stopped_pid" >&2; return 1; }
  kill "$stopped_pid" 2>/dev/null || :
  stop_deadline=$(( $(date +%s) + 5 ))
  while kill -0 "$stopped_pid" 2>/dev/null; do
    [ "$(date +%s)" -lt "$stop_deadline" ] || { echo "client did not terminate: $stopped_pid" >&2; return 1; }
    sleep 1
  done
  wait "$stopped_pid" 2>/dev/null || :
  ! kill -0 "$stopped_pid" 2>/dev/null
}
autoscale_start_watch() {
  functional_replica_watch_log="$logs/functional-external-replicas-watch.jsonl"
  kubectl --kubeconfig "$private/kubeconfig" --context "$context" --request-timeout=0 -n "$namespace" get rhizacluster sql --watch -o json > "$functional_replica_watch_log" 2> "$logs/functional-external-replicas-watch.stderr" &
  functional_replica_watch_pid=$!
  register_owned_pid "$functional_replica_watch_pid"
  watch_deadline=$(( $(date +%s) + 30 ))
  until jq -s -e 'any(.[];(.status.appliedVoterCount // (.status.bootstrapPlan.members | length))==3)' "$functional_replica_watch_log" >/dev/null 2>&1; do
    kill -0 "$functional_replica_watch_pid"; [ "$(date +%s)" -lt "$watch_deadline" ]; sleep 1
  done
}
autoscale_stop_watch() {
  [ -n "$functional_replica_watch_pid" ] || return 0
  stop_owned_pid "$functional_replica_watch_pid" || return 1
  functional_replica_watch_pid=''
}
forward() {
  forward_target=${3-service/$1}
  printf '%s\n' "$forward_target" > "$logs/$1-forward-target.txt" || return 1
  kubectl --kubeconfig "$private/kubeconfig" --context "$context" --request-timeout=0 -n "$namespace" port-forward --address 127.0.0.1 "$forward_target" "0:$2" > "$logs/$1-forward.log" 2>&1 &
  forward_pid=$!
  register_owned_pid "$forward_pid" || return 1
  forward_deadline=$(( $(date +%s) + 60 ))
  until grep -q '^Forwarding from 127.0.0.1:' "$logs/$1-forward.log"; do
    kill -0 "$forward_pid" || return 1
    [ "$(date +%s)" -lt "$forward_deadline" ] || return 1
    sleep 1
  done
  forward_port=$(sed -n 's/^Forwarding from 127.0.0.1:\([0-9]*\) ->.*/\1/p' "$logs/$1-forward.log" | head -n 1)
  [ -n "$forward_port" ] && kill -0 "$forward_pid"
}
case "${1-}" in
  --failure-capture) autoscale_failure_capture_body; exit $? ;;
  --failure-capture-self-test) . scripts/ha-operator-autoscale-selftest.sh; autoscale_failure_capture_body; exit $? ;;
esac
if [ "${1-}" = --self-test ]; then
  scratch=$(mktemp -d)
  logs=$scratch pids=''
  trap 'for pid in $pids; do stop_owned_pid "$pid" || :; done; if [ -d "$scratch/failure-capture" ]; then rm -f "$scratch/failure-capture"/*; rmdir "$scratch/failure-capture"; fi; rm -f "$scratch"/*; rmdir "$scratch"' EXIT HUP INT TERM
  jq -n '{spec:{scaleTargetRef:{apiVersion:"rhiza.mrchypark.dev/v1alpha2",kind:"RhizaCluster",name:"sql"},minReplicas:3,maxReplicas:5},status:{currentReplicas:3,desiredReplicas:3,conditions:[{type:"ScalingActive",status:"True"}],currentMetrics:[{type:"Resource",resource:{name:"memory",current:{averageValue:"30Mi"}}}]}}' > "$scratch/hpa"
  autoscale_hpa_oracle "$scratch/hpa" 3 ''
  for filter in '.spec.scaleTargetRef.kind="Deployment"' '.status.currentMetrics=[]' '.status.desiredReplicas=5' '.status.conditions[0].status="False"'; do
    jq "$filter" "$scratch/hpa" > "$scratch/bad"
    if autoscale_hpa_oracle "$scratch/bad" 3 ''; then exit 1; fi
  done
  jq '.metadata.ownerReferences=[{uid:"scaled",kind:"ScaledObject",controller:true}]' "$scratch/hpa" > "$scratch/bad"
  autoscale_hpa_oracle "$scratch/bad" 3 scaled
  if autoscale_hpa_oracle "$scratch/bad" 3 other; then exit 1; fi
  jq -n '{items:[{metadata:{name:"a"}},{metadata:{name:"b"}},{metadata:{name:"c"}}]}' > "$scratch/pods"
  jq -n '{items:[{metadata:{name:"a"},containers:[{usage:{memory:"1024Ki"}}]},{metadata:{name:"b"},containers:[{usage:{memory:"1Mi"}}]},{metadata:{name:"c"},containers:[{usage:{memory:"1048576"}}]}]}' > "$scratch/metrics"
  memory_thresholds "$scratch/metrics" "$scratch/pods" > "$scratch/thresholds"
  jq -e '.meanBytes==1048576 and .lowBytes==104857 and .highBytes==10485760' "$scratch/thresholds" >/dev/null
  jq 'del(.items[1])' "$scratch/metrics" > "$scratch/bad"
  if memory_thresholds "$scratch/bad" "$scratch/pods" >/dev/null 2>&1; then exit 1; fi
  . scripts/ha-operator-autoscale-selftest.sh
  [ "$(cleanup_result 42 1)" = 42 ] && [ "$(cleanup_result 0 1)" = 1 ]
  exit 0
fi
. scripts/ha-managed-bootstrap-fixture.sh
. scripts/ha-managed-scale-qualification.sh
case "${1-}" in --local) ;; *) echo 'usage: test-operator-autoscale.sh --local NEW_ABSOLUTE_EVIDENCE_DIR' >&2; exit 1 ;; esac
logs=${2:?new evidence directory required}
case "$logs" in /*) ;; *) exit 1 ;; esac
[ ! -e "$logs" ]
# Reviewed, pinned official manifests are supplied by the executor; never fetch latest.
: "${RHIZA_AUTOSCALE_APPROVED:?explicit execution approval required}"
[ "$RHIZA_AUTOSCALE_APPROVED" = yes ]
: "${RHIZA_METRICS_MANIFEST:?}" "${RHIZA_METRICS_SHA256:?}" "${RHIZA_KEDA_MANIFEST:?}" "${RHIZA_KEDA_SHA256:?}"
node_image=kindest/node:v1.35.8@sha256:07b2536e30b803ed61d1677a79df6115f798ce64c80f9e22f6ed45afd09323c0
for tool in kind kubectl docker jq yq curl shasum timeout; do command -v "$tool" >/dev/null; done
for controller in METRICS KEDA; do
  if [ "$controller" = METRICS ]; then manifest=$RHIZA_METRICS_MANIFEST digest=$RHIZA_METRICS_SHA256; else manifest=$RHIZA_KEDA_MANIFEST digest=$RHIZA_KEDA_SHA256; fi
  [ "$(shasum -a 256 "$manifest" | awk '{print $1}')" = "$digest" ]
  yq -o=json -I=0 '.' "$manifest" | jq -s -e 'all(.[];.kind!="Secret")' >/dev/null
done
yq -o=json -I=0 '.' "$RHIZA_METRICS_MANIFEST" | jq -s -e '[.[]|select(.kind=="Deployment" and .metadata.name=="metrics-server")|.spec.template.spec.containers[].image] == ["registry.k8s.io/metrics-server/metrics-server:v0.9.1"]' >/dev/null
yq -o=json -I=0 '.' "$RHIZA_KEDA_MANIFEST" | jq -s -e '[.[]|select(.kind=="Deployment")|.spec.template.spec.containers[].image] as $images | ($images|length)==3 and all($images[];test("^ghcr.io/kedacore/(keda|keda-metrics-apiserver|keda-admission-webhooks):2\\.21\\.1$"))' >/dev/null
[ -z "$(git status --porcelain)" ] || { echo 'committed clean checkout required' >&2; exit 1; }
head=$(git rev-parse HEAD)
mkdir "$logs"
private=$(mktemp -d "${TMPDIR:-/tmp}/rhiza-autoscale-private.XXXXXX")
chmod 700 "$private"
nonce=$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')
cluster="rhiza-autoscale-$nonce" context="kind-rhiza-autoscale-$nonce"
image="rhiza-autoscale:$head-$nonce"
namespace=rhiza
gateway=ghcr.io/versity/versitygw@sha256:30292fc2eeacc67a36993b01f7a7a5e3361a19cced0e80c1d71cfa2a4b0a2499
owned=0 built=0 pids='' phase=initializing
k() {
  request_timeout=30s
  case " $* " in *' --watch '*) request_timeout=0 ;; esac
  kubectl --kubeconfig "$private/kubeconfig" --context "$context" --request-timeout="$request_timeout" "$@"
}
mark_phase() { phase=$1; printf '%s\t%s\n' "$(date -u +%FT%TZ)" "$phase" >> "$logs/phases.tsv"; }
cleanup() {
  original_exit=$? cleanup_failed=0
  trap - EXIT HUP INT TERM
  set +e
  diagnostic_exit=not-run
  # Preserve the test prefix while its owned forward and private authentication still exist.
  if [ "$original_exit" -ne 0 ] && [ "$owned" = 1 ]; then
    if autoscale_failure_capture "$original_exit" > "$logs/failure-capture.stdout" 2> "$logs/failure-capture.stderr"; then diagnostic_exit=0; else diagnostic_exit=$?; fi
  fi
  autoscale_stop_watch || cleanup_failed=1
  for pid in $pids; do
    stop_owned_pid "$pid" || cleanup_failed=1
  done
  if [ "$owned" = 1 ]; then
    k -n "$namespace" get pods,deployments,rhizaclusters,hpa,scaledobjects -o json > "$logs/final-state.json" 2> "$logs/final-state.stderr"
    k -n "$namespace" logs deployment/rhiza-operator --tail=400 > "$logs/operator.log" 2>&1
    k -n keda logs deployment/keda-operator --tail=200 > "$logs/keda.log" 2>&1
    kind delete cluster --name "$cluster" > "$logs/delete.log" 2>&1 || cleanup_failed=1
    kind get clusters > "$logs/clusters-after.txt" 2>&1 || cleanup_failed=1
    if grep -Fx "$cluster" "$logs/clusters-after.txt" >/dev/null; then cleanup_failed=1; fi
    docker ps -a --filter "label=io.x-k8s.kind.cluster=$cluster" --format '{{.ID}}' > "$logs/containers-after.txt" 2>&1 || cleanup_failed=1
    [ ! -s "$logs/containers-after.txt" ] || cleanup_failed=1
  fi
  if [ "$built" = 1 ]; then
    docker image rm "$image" > "$logs/image-cleanup.log" 2>&1 || cleanup_failed=1
    if docker image inspect "$image" >/dev/null 2>&1; then cleanup_failed=1; fi
  fi
  if [ -n "${reg_name-}" ]; then managed_local_registry_cleanup "$reg_name" || cleanup_failed=1; fi
  case "$private" in "${TMPDIR:-/tmp}"/rhiza-autoscale-private.*) rm -rf "$private" || cleanup_failed=1 ;; *) cleanup_failed=1 ;; esac
  [ ! -e "$private" ] || cleanup_failed=1
  result=$(cleanup_result "$original_exit" "$cleanup_failed")
  printf 'head=%s\nphase=%s\noriginal_exit=%s\ndiagnostic_exit=%s\ncleanup_failed=%s\nexit=%s\n' "$head" "$phase" "$original_exit" "$diagnostic_exit" "$cleanup_failed" "$result" > "$logs/result.txt" || { [ "$result" -ne 0 ] || result=1; }
  find "$logs" -type f ! -name SHA256SUMS -exec shasum -a 256 {} \; > "$logs/SHA256SUMS" || { [ "$result" -ne 0 ] || result=1; }
  exit "$result"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
printf 'head=%s\ncluster=%s\nnode=%s\ngateway=%s\nmetrics_sha256=%s\nkeda_sha256=%s\nscope=actual autoscaler scale-path functional test, not performance, chaos or cloud parity. Retained-bootstrap-client canary only; no arbitrary client-loss or continuous Service availability qualification.\n' "$head" "$cluster" "$node_image" "$gateway" "$RHIZA_METRICS_SHA256" "$RHIZA_KEDA_SHA256" > "$logs/source.txt"
cp "$RHIZA_METRICS_MANIFEST" "$logs/metrics-install.yaml"
cp "$RHIZA_KEDA_MANIFEST" "$logs/keda-install.yaml"
kind get clusters > "$logs/clusters-before.txt"
if grep -Fx "$cluster" "$logs/clusters-before.txt" >/dev/null; then exit 1; fi
mark_phase image-build
built=1
if [ -n "${RHIZA_MANAGED_PREBUILT_IMAGE_TAR-}" ]; then
  loaded_ref=$(docker load -i "$RHIZA_MANAGED_PREBUILT_IMAGE_TAR" | awk '/Loaded image:/ {print $3; exit}')
  [ -n "$loaded_ref" ]
  docker tag "$loaded_ref" "$image" > "$logs/build.log" 2>&1
else
  docker build -f Dockerfile.operator -t "$image" . > "$logs/build.log" 2>&1
fi
mark_phase kind-create
owned=1
autoscale_prepare_audit_log
jq -n '{apiVersion:"audit.k8s.io/v1",kind:"Policy",omitStages:["RequestReceived"],rules:[{level:"RequestResponse",namespaces:["rhiza"],verbs:["create","update","patch","delete"],resources:[{group:"rhiza.mrchypark.dev",resources:["rhizaclusters","rhizaclusters/scale","rhizaclusters/status"]},{group:"apps",resources:["deployments","deployments/scale","deployments/status"]},{group:"autoscaling",resources:["horizontalpodautoscalers","horizontalpodautoscalers/status"]}]},{level:"None"}]}' > "$private/audit-policy.json"
jq -n --arg policy "$private/audit-policy.json" --arg audit "$logs/audit" '{kind:"Cluster",apiVersion:"kind.x-k8s.io/v1alpha4",nodes:[{role:"control-plane",extraMounts:[{hostPath:$policy,containerPath:"/etc/kubernetes/audit-policy.json",readOnly:true},{hostPath:$audit,containerPath:"/var/log/kubernetes"}],kubeadmConfigPatches:["kind: ClusterConfiguration\napiServer:\n  extraArgs:\n    audit-policy-file: /etc/kubernetes/audit-policy.json\n    audit-log-path: /var/log/kubernetes/audit.log\n    audit-log-maxage: \"1\"\n    audit-log-maxbackup: \"1\"\n    audit-log-maxsize: \"100\"\n  extraVolumes:\n    - name: audit-policy\n      hostPath: /etc/kubernetes/audit-policy.json\n      mountPath: /etc/kubernetes/audit-policy.json\n      readOnly: true\n      pathType: File\n    - name: audit-logs\n      hostPath: /var/log/kubernetes\n      mountPath: /var/log/kubernetes\n      readOnly: false\n      pathType: DirectoryOrCreate"]}]}' > "$logs/kind-config.json"
kind create cluster --name "$cluster" --image "$node_image" --config "$logs/kind-config.json" --kubeconfig "$private/kubeconfig" --wait 120s > "$logs/create.log" 2>&1
. scripts/ha-managed-local-registry.sh
reg_name="rhiza-autoscale-reg-${nonce}"
reg_port=$(managed_local_registry_start "$reg_name")
managed_local_registry_connect "$reg_name" "$reg_port" "$cluster"
image=$(managed_local_registry_push "$image" "$reg_port" "rhiza-managed")
mark_phase controllers
k apply -f "$logs/metrics-install.yaml" > "$logs/metrics-apply.log"
k create namespace keda > "$logs/keda-namespace.txt"
k apply --server-side --field-manager=rhiza-autoscale-qualification -f "$logs/keda-install.yaml" > "$logs/keda-apply.log"
k -n kube-system rollout status deployment/metrics-server --timeout=180s
k -n keda rollout status deployment/keda-operator --timeout=180s
k -n keda rollout status deployment/keda-operator-metrics-apiserver --timeout=180s
k -n keda rollout status deployment/keda-admission-webhooks --timeout=180s
k wait --for=condition=Available apiservice/v1beta1.metrics.k8s.io --timeout=120s
k wait --for=condition=Available apiservice/v1beta1.external.metrics.k8s.io --timeout=120s
k wait --for=condition=Established --timeout=90s crd/scaledobjects.keda.sh > "$logs/keda-crd-established.txt"
k apply --validate=strict -f deploy/operator/cluster-crd.yaml -f deploy/operator/crd.yaml > "$logs/crds.log"
k wait --for=condition=Established --timeout=90s crd/rhizaclusters.rhiza.mrchypark.dev crd/rhizarecoveries.rhiza.mrchypark.dev >> "$logs/crds.log"
k create namespace "$namespace" > "$logs/namespace.txt"
kubectl kustomize deploy/operator-managed > "$logs/operator-install.yaml"
yq -N -o=json -I=0 '.' "$logs/operator-install.yaml" deploy/operator/guard-only-rbac.yaml > "$private/install.jsonl"
managed_fixture_render_install "$private/install.jsonl" "$namespace" "$image" false |
  jq '(.items[]|select(.kind=="Deployment")|.spec.template.spec.containers[]|select(.name=="operator")|.args)=["--namespace=rhiza","--poll-interval=1s"]' > "$logs/operator-install.json"
k apply --validate=strict -f "$logs/operator-install.json"
k -n "$namespace" rollout status deployment/rhiza-operator --timeout=120s

mark_phase storage
access="rhiza-$nonce" secret=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n') admin=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n') bucket="autoscale-$nonce"
printf 'aws-sigv4 = "aws:amz:us-east-1:s3"\nuser = "%s:%s"\n' "$access" "$secret" > "$private/s3.curl"
printf 'header = "Authorization: Bearer %s"\n' "$admin" > "$private/http.curl"
k -n "$namespace" create secret generic gateway-auth --from-literal="access=$access" --from-literal="secret=$secret"
jq -n --arg image "$gateway" '{apiVersion:"v1",kind:"List",items:[{apiVersion:"apps/v1",kind:"Deployment",metadata:{name:"versity"},spec:{replicas:1,selector:{matchLabels:{app:"versity"}},template:{metadata:{labels:{app:"versity"}},spec:{automountServiceAccountToken:false,securityContext:{runAsUser:65532,runAsGroup:65532,fsGroup:65532},containers:[{name:"gateway",image:$image,args:["--port",":9000","posix","/data"],env:[{name:"ROOT_ACCESS_KEY",valueFrom:{secretKeyRef:{name:"gateway-auth",key:"access"}}},{name:"ROOT_SECRET_KEY",valueFrom:{secretKeyRef:{name:"gateway-auth",key:"secret"}}}],volumeMounts:[{name:"data",mountPath:"/data"}]}],volumes:[{name:"data",emptyDir:{}}]}}}},{apiVersion:"v1",kind:"Service",metadata:{name:"versity"},spec:{selector:{app:"versity"},ports:[{port:9000,targetPort:9000}]}}]}' | k -n "$namespace" apply -f -
k -n "$namespace" rollout status deployment/versity --timeout=120s
forward versity 9000
# The self-test's subshell-only forward stub cannot reach this branch.
# shellcheck disable=SC2031
storage_port=$forward_port storage_forward_pid=$forward_pid
# shellcheck disable=SC2031
if curl -q --silent --show-error --noproxy '*' --max-time 15 --config "$private/s3.curl" --request PUT --dump-header "$logs/bucket.headers" --output "$logs/bucket.body" --write-out '%{http_code}' "http://127.0.0.1:$forward_port/$bucket" > "$logs/bucket.http-code" 2> "$logs/bucket.stderr"; then rc=0; else rc=$?; fi
printf '%s\n' "$rc" > "$logs/bucket.exit"
[ "$rc" = 0 ] && [ "$(cat "$logs/bucket.http-code")" = 200 ]
jq -n --arg image "$image" --arg token "$admin" --arg bucket "$bucket" --arg access "$access" --arg secret "$secret" '{ApplicationProtocol:"rhiza-managed-request-append-only/v1",InitImage:$image,WriterImage:$image,Service:"rhiza-sql",Policy:{failureGraceSeconds:30,cooldownSeconds:60,maxRecoveriesPerDay:1},PeerPort:9090,EvidenceFormat:"rhiza-managed-request-append-only/v1",ProfileSecretName:"runtime",Storage:{enable_reconfiguration:true,admin_token:$token,objstore_provider:"s3",objstore_endpoint:"versity.rhiza.svc.cluster.local:9000",objstore_bucket:$bucket,objstore_prefix:"cluster",objstore_region:"us-east-1",objstore_insecure:true,objstore_access_key:$access,objstore_secret_key:$secret,objstore_durability:"before-ack"}}' > "$private/runtime.json"
k -n "$namespace" create secret generic runtime --from-file="runtime.json=$private/runtime.json" --dry-run=client -o json | jq '.immutable=true' | k -n "$namespace" apply -f -
jq -n --arg image "$image" --arg ref_bin "${RHIZA_REF_SERVER_BIN:-/usr/local/bin/rhiza-ha-init}" '{apiVersion:"rhiza.mrchypark.dev/v1alpha2",kind:"RhizaCluster",metadata:{name:"sql"},spec:{logicalID:"autoscale",genesisIntent:"Create",applicationProtocol:"rhiza-managed-request-append-only/v1",runtimeProfileRef:{name:"runtime"},replicas:3,workload:{podTemplate:{spec:{containers:[{name:"sql",image:$image,command:[$ref_bin],args:["serve-managed-sql","--runtime-profile","/etc/rhiza/managed/runtime.json","--identity-file","/var/lib/rhiza/identity.json","--handoff-file","/var/lib/rhiza/bootstrap.json","--listen","0.0.0.0:8080"],ports:[{name:"http",containerPort:8080,protocol:"TCP"}],readinessProbe:{httpGet:{path:"/readyz",port:8080}}}]}}}}}' > "$logs/requested-cluster.json"
k apply --validate=strict -n "$namespace" -f "$logs/requested-cluster.json"
uid=$(k -n "$namespace" get rhizacluster sql -o jsonpath='{.metadata.uid}')
nsuid=$(k get namespace "$namespace" -o jsonpath='{.metadata.uid}')
selector="rhiza.mrchypark.dev/cluster-uid=$uid"
jq -n --arg uid "$uid" '{apiVersion:"v1",kind:"Service",metadata:{name:"rhiza-sql"},spec:{selector:{"rhiza.mrchypark.dev/cluster-uid":$uid,"rhiza.mrchypark.dev/generation":"0"},ports:[{name:"http",port:8080,targetPort:"http",protocol:"TCP"}]}}' | k -n "$namespace" apply -f -
jq -n --arg uid "$uid" '{apiVersion:"v1",kind:"Service",metadata:{name:"bootstrap-client"},spec:{selector:{"rhiza.mrchypark.dev/cluster-uid":$uid},ports:[{port:8080,targetPort:8080}]}}' | k -n "$namespace" apply -f -
. scripts/ha-operator-autoscale-phases.sh
