#!/bin/sh
# shellcheck disable=SC2154
# The CI driver supplies the diag_* scope; pure oracles use positional inputs.
# Pure evidence checks; drivers own Kubernetes, HTTP, fault scope and cleanup.
prefix_test_dockerfile() {
  awk '{
    gsub(/go build -o/, "go build -tags=rhiza_local_testhooks -o")
    print
    if ($1=="FROM" && $2 ~ /^mirror.gcr.io\/library\/alpine:/) print "ENV RHIZA_TEST_HA_ROLE=1"
  }' "$1"
}
prefix_load_summary() {
  jq -e --arg endpoint "$2" --arg phase "$3" --arg policy "$4" '
    .config.urls==$endpoint and .config.phase==$phase and .config.duration_ns==180000000000 and
    .config.concurrency==4 and .config.seed==42 and .config.write_percent==50 and
    .config.rate_per_second==64 and .read.success>0 and .write.success>0 and
    .read.attempts==(.read.success+.read.errors) and .write.attempts==(.write.success+.write.errors) and
    (if $policy=="zero-errors" then
       .read.errors==0 and .write.errors==0 and .read.http_errors==0 and .write.http_errors==0 and
       .read.unknown==0 and .write.unknown==0
     elif $policy=="observe-errors" then true else false end)
  ' "$1" >/dev/null
}
prefix_hex() { printf '%s' "$1" | od -An -v -tx1 | tr -d ' \n'; }
prefix_durability_mode() {
  case "${1-before-ack}" in before-ack|async) printf '%s\n' "${1-before-ack}" ;; *) return 2 ;; esac
}
prefix_async_test_selection() {
  awk '$0=="TestManagedSQLDurabilityACKBeforePublication" {selected++} END {exit(selected!=1)}' "$1"
}
prefix_profile_mode() {
  # jq can quote the decoded Secret in parse errors. Publish only a complete
  # sanitized result, never partial stdout or detailed parser stderr.
  if profile_mode_result=$(jq -ces '
    if length==1 then .[0] else error("invalid profile schema") end |
    if type=="object" and (.metadata|type)=="object" and
      (.metadata.name|type)=="string" and (.metadata.name=="runtime-a" or .metadata.name=="runtime-b") and
      (.data|type)=="object" and (.data["runtime.json"]|type)=="string"
    then . else error("invalid profile schema") end |
    .metadata.name as $name | .data["runtime.json"] | @base64d | fromjson |
    if type=="object" and (.ApplicationProtocol|type)=="string" and
      .ApplicationProtocol=="rhiza-managed-request-append-only/v1" and
      (.Storage|type)=="object" and (.Storage.objstore_durability|type)=="string" and
      (.Storage.objstore_durability=="before-ack" or .Storage.objstore_durability=="async")
    then {profileSecret:$name,applicationProtocol:.ApplicationProtocol,durability:.Storage.objstore_durability}
    else error("invalid profile schema") end' "$1" 2>/dev/null); then
    printf '%s\n' "$profile_mode_result"
  else
    profile_mode_exit=$?
    printf '%s\n' 'MANAGED_PROFILE_MODE_PARSE_FAILURE' >&2
    return "$profile_mode_exit"
  fi
}
prefix_mode_oracle() {
  prefix_durability_mode "$4" >/dev/null || return 2
  jq -en --arg mode "$4" --slurpfile cr "$1" --slurpfile profile "$2" --slurpfile source "$3" '
    ($cr|length)==1 and ($profile|length)==1 and ($source|length)==1 and
    $cr[0].status.bootstrapPlan.durability==$mode and
    $profile[0].durability==$mode and $source[0].durability_mode==$mode and
    $profile[0].profileSecret==$cr[0].spec.runtimeProfileRef.name and
    $profile[0].applicationProtocol=="rhiza-managed-request-append-only/v1" and
    $profile[0].applicationProtocol==$cr[0].spec.applicationProtocol and
    $source[0].application_protocol==$profile[0].applicationProtocol and
    ($source[0].source_sha|test("^[0-9a-f]{40}$"))' >/dev/null
}
prefix_binding() {
  prefix_durability_mode "${2-before-ack}" >/dev/null || return 2
  jq -Sce --arg durability "${2-before-ack}" '
    . as $cr | .status.applicationInit.plan as $p | .status.authority as $a |
    if $p.clusterUID==$cr.metadata.uid and $a.owner.uid==$cr.metadata.uid and
      $a.generation==0 and $p.generation==0 and
      $p.deploymentUID==$a.binding.deploymentUID and $p.storageID==$a.binding.storageID and
      $p.physicalBinding==$cr.status.bootstrapPlan.physicalBinding and
      ($p.physicalBinding|type)=="string" and ($p.physicalBinding|test("^[0-9a-f]{64}$")) and
      ($p.bootstrapPlanDigest|type)=="string" and ($p.bootstrapPlanDigest|test("^[0-9a-f]{64}$")) and
      $cr.status.bootstrapPlan.durability==$durability and
      ($p.assignmentID|type)=="string" and ($p.assignmentID|length)>0 and
      ($cr.status.bootstrapPlan.clusterID|type)=="string" and
      ($a.binding.deploymentUID|length)>0 and ($a.binding.storageID|length)>0
    then {uid:$cr.metadata.uid,owner:$a.owner,generation:$a.generation,binding:$a.binding,plan:$p,cluster:$cr.status.bootstrapPlan.clusterID,durability:$durability}
    else error("unqualified live UID/generation/storage binding") end' "$1"
}
prefix_final_path() {
  prefix_binding "$1" "${4-before-ack}" > "$2" || return 1
  p_uid=$(jq -er .uid "$2") p_assignment=$(jq -er .plan.assignmentID "$2")
  p_cluster=$(jq -er .cluster "$2")
  printf '%s/clusters/%s/generations/0/assignments/%s/%s/\n' \
    "$3" "$(prefix_hex "$p_uid")" "$(prefix_hex "$p_assignment")" "$p_cluster"
}
prefix_keys_oracle() {
  jq -e --arg a "$2" --arg b "$3" '
    type=="array" and length>0 and all(.[];type=="string") and
    ($a!=$b) and ($a|startswith($b)|not) and ($b|startswith($a)|not) and
    any(.[];startswith($a)) and any(.[];startswith($b)) and
    all(.[];startswith($a) or startswith($b)) and (unique|length)==length
  ' "$1" >/dev/null
}
# PRE-APPLY only: verify the selected preference through two healthy survivors.
prefix_role_oracle() {
  jq -s -e --arg target "$2" --arg role "$3" --argjson roster "$4" '
    length==2 and .[0].node_id!=.[1].node_id and
    all(.[]; .node_id!=$target and (.config_id|type)=="number" and .config_id>0 and
      (.tip|type)=="number" and .next_slot==(.tip+1) and
      (.proposer_order|sort)==($roster|sort) and (.proposer_order|unique|length)==3) and
    .[0].config_id==.[1].config_id and
    .[0].proposer_order==.[1].proposer_order and
    (if $role=="fast" then .[0].proposer_order[0]==$target
     elif $role=="non-fast" then .[0].proposer_order[0]!=$target
     else false end)
  ' "$1" >/dev/null
}
# Post-injection schedules may rotate every 16 slots: rank/order equality is NOT
# a recovery requirement. Keep config, voter identity and monotonic observations.
prefix_role_after_oracle() {
  jq -s -e --arg target "$2" --argjson roster "$3" --slurpfile before "$4" '
    length==2 and (map(.node_id)|sort)==($before|map(.node_id)|sort) and
    (map(.node_id)|unique|length)==2 and
    all(.[]; . as $sample | .node_id!=$target and .config_id==$before[0].config_id and
      (.tip|type)=="number" and .next_slot==(.tip+1) and
      (.proposer_order|sort)==($roster|sort) and (.proposer_order|unique|length)==3 and
      any($before[]; .node_id==$sample.node_id and .tip<=$sample.tip))
  ' "$1" >/dev/null
}
prefix_fault_oracle() {
  jq -e --arg ns "$2" --arg pod "$3" '
    .spec.action=="container-kill" and .spec.mode=="one" and .spec.duration=="10s" and
    .spec.containerNames==["sql"] and .spec.selector.namespaces==[$ns] and
    .spec.selector.pods=={($ns):[$pod]} and
    any(.status.conditions[]?; .type=="AllInjected" and .status=="True") and
    (.status.experiment.containerRecords|length)==1 and
    all(.status.experiment.containerRecords[];
      .id==($ns+"/"+$pod+"/sql") and .phase=="Injected" and
      .injectedCount>.recoveredCount)
  ' "$1" >/dev/null
}
prefix_exit() {
  if [ "$1" -eq 0 ] && [ "$2" -ne 0 ]; then printf '1\n'; else printf '%s\n' "$1"; fi
}
prefix_oneshot_termination_oracle() {
  jq -en --slurpfile before "$1" --slurpfile after "$2" --slurpfile cri_before "$3" --slurpfile cri_after "$4" '
    ([$before[0].status.containerStatuses[]|select(.name=="sql")]) as $old |
    ([$after[0].status.containerStatuses[]|select(.name=="sql")]) as $new |
    ($before|length)==1 and ($after|length)==1 and ($cri_before|length)==1 and ($cri_after|length)==1 and
    ($before[0].metadata.uid|type)=="string" and ($before[0].metadata.uid|length)>0 and
    $after[0].metadata.uid==$before[0].metadata.uid and $after[0].metadata.name==$before[0].metadata.name and
    $before[0].metadata.deletionTimestamp==null and $after[0].metadata.deletionTimestamp==null and
    ($old|length)==1 and ($new|length)==1 and $old[0].ready==true and $new[0].ready==true and
    ($old[0].containerID|startswith("containerd://")) and ($old[0].containerID|length)>13 and
    ($new[0].containerID|startswith("containerd://")) and ($new[0].containerID|length)>13 and
    $new[0].containerID!=$old[0].containerID and ($new[0].state.running|type)=="object" and
    any($after[0].status.conditions[]; .type=="Ready" and .status=="True") and
    $new[0].lastState.terminated.containerID==$old[0].containerID and
    ($new[0].lastState.terminated.exitCode|type)=="number" and
    ($new[0].lastState.terminated.finishedAt|type)=="string" and ($new[0].lastState.terminated.finishedAt|length)>0 and
    any($cri_before[0].containers[]; .id==($old[0].containerID|sub("^containerd://";"")) and .state=="CONTAINER_RUNNING" and .labels["io.kubernetes.pod.uid"]==$before[0].metadata.uid and .labels["io.kubernetes.container.name"]=="sql") and
    all($cri_after[0].containers[]; .id!=($old[0].containerID|sub("^containerd://";"")) or .state=="CONTAINER_EXITED") and
    any($cri_after[0].containers[]; .id==($new[0].containerID|sub("^containerd://";"")) and .state=="CONTAINER_RUNNING" and .labels["io.kubernetes.pod.uid"]==$before[0].metadata.uid and .labels["io.kubernetes.container.name"]=="sql")' >/dev/null
}

# Post-failure evidence only; no init/run/scale/fault calls are allowed here.
prefix_diag_k() {
  diag_request_timeout=3s
  [ "$1" != exec ] || diag_request_timeout=0
  kubectl --kubeconfig "$diag_private/kubeconfig" --context "$diag_context" --request-timeout="$diag_request_timeout" -n "$diag_namespace" "$@"
}
prefix_diag_redact() {
  # Literal replacement, not a token-as-regex/argv. Private raw files are removed with private/.
  awk 'NR==FNR { secret=$0; next } {
    line=$0; out=""
    while (length(secret)>0 && (at=index(line,secret))>0) {
      out=out substr(line,1,at-1) "[REDACTED]"; line=substr(line,at+length(secret))
    }
    print out line
  }' "$diag_private/admin.token" "$1"
}
prefix_diag_identity() {
  jq '{name:.metadata.name,uid:.metadata.uid,clusterUID:.metadata.labels["rhiza.mrchypark.dev/cluster-uid"],node:.spec.nodeName,
    containers:[(.status.containerStatuses[]?,.status.initContainerStatuses[]?)|
      {name,containerID,restartCount,previousContainerID:.lastState.terminated.containerID}],
    initNames:[.spec.initContainers[]?.name]}' "$1"
}
prefix_diag_quiescent() {
  # Pod-local process NAMES only: never args, environment, token or Secret contents.
  # The single-quoted program expands inside the client Pod, not on the host.
  # shellcheck disable=SC2016
  prefix_diag_k exec client -- sh -c '
    i=0
    while :; do
      found=0
      for file in /proc/[0-9]*/comm; do
        name=""
        IFS= read -r name < "$file" || continue
        if [ "$name" = ha-managed-load ]; then printf "%s %s\n" "$file" "$name"; found=1; fi
      done
      [ "$found" -ne 0 ] || exit 0
      i=$((i+1)); [ "$i" -lt 10 ] || exit 1
      sleep 1
    done'
}
prefix_diag_pod() {
  dp_pod=$1 dp_uid=$2
  dp_prefix="$diag_logs/sql/$dp_uid"
  if prefix_diag_k get pod "$dp_pod" -o json > "$diag_private/$dp_uid-before.json" 2> "$diag_private/$dp_uid-before.stderr"; then dp_rc=0; else dp_rc=$?; fi
  printf '%s\n' "$dp_rc" > "$dp_prefix-before.exit"
  prefix_diag_redact "$diag_private/$dp_uid-before.stderr" | head -c 16384 > "$dp_prefix-before.stderr"
  [ "$dp_rc" -eq 0 ] || return 1
  prefix_diag_identity "$diag_private/$dp_uid-before.json" > "$dp_prefix-before.json" || return 1
  jq -e --arg uid "$dp_uid" '.uid==$uid' "$dp_prefix-before.json" >/dev/null || return 1
  jq -r '[.spec.containers[]|select(.name=="sql")|.name]+[.spec.initContainers[]?.name] | .[0:5][]' "$diag_private/$dp_uid-before.json" > "$diag_private/$dp_uid-containers.txt"
  dp_failed=0
  if [ "$(jq '.spec.initContainers|length' "$diag_private/$dp_uid-before.json")" -gt 4 ]; then
    printf 'init container cap4 exceeded; logs incomplete\n' > "$dp_prefix-truncated.txt"
    dp_failed=1
  fi
  while IFS= read -r dp_container; do
    dp_restart=$(jq -r --arg c "$dp_container" '[.containers[]|select(.name==$c)|.restartCount][0] // 0' "$dp_prefix-before.json")
    for dp_stream in current previous; do
      [ "$dp_stream" != previous ] || [ "$dp_restart" -gt 0 ] || continue
      dp_tag="$dp_prefix-$dp_container-$dp_stream"
      set -- logs "$dp_pod" -c "$dp_container" --timestamps --tail=2000 --limit-bytes=65536
      [ "$dp_stream" != previous ] || set -- "$@" --previous
      if prefix_diag_k "$@" > "$diag_private/$dp_uid-$dp_container-$dp_stream.raw" 2> "$diag_private/$dp_uid-$dp_container-$dp_stream.stderr"; then dp_rc=0; else dp_rc=$?; fi
      printf '%s\n' "$dp_rc" > "$dp_tag.exit"
      prefix_diag_redact "$diag_private/$dp_uid-$dp_container-$dp_stream.raw" > "$dp_tag.log" || dp_failed=1
      prefix_diag_redact "$diag_private/$dp_uid-$dp_container-$dp_stream.stderr" | head -c 16384 > "$dp_tag.stderr"
      [ "$dp_rc" -eq 0 ] || dp_failed=1
    done
  done < "$diag_private/$dp_uid-containers.txt"
  if prefix_diag_k get pod "$dp_pod" -o json > "$diag_private/$dp_uid-after.json" 2> "$diag_private/$dp_uid-after.stderr"; then dp_rc=0; else dp_rc=$?; fi
  printf '%s\n' "$dp_rc" > "$dp_prefix-after.exit"
  prefix_diag_redact "$diag_private/$dp_uid-after.stderr" | head -c 16384 > "$dp_prefix-after.stderr"
  if [ "$dp_rc" -eq 0 ]; then
    prefix_diag_identity "$diag_private/$dp_uid-after.json" > "$dp_prefix-after.json"
    jq --slurpfile before "$dp_prefix-before.json" '{before:$before[0],after:.,identityStable:(.==$before[0])}' "$dp_prefix-after.json" > "$dp_prefix-identity.json"
    jq -e '.identityStable' "$dp_prefix-identity.json" >/dev/null || dp_failed=1
  else dp_failed=1; fi
  return "$dp_failed"
}
prefix_diag_sql() {
  mkdir -p "$diag_logs/sql" || return 1
  [ -s "$diag_private/admin.token" ] || return 1
  ds_pids='' ds_failed=0 ds_total=0
  for ds_tenant in a b; do
    if [ ! -s "$diag_source/$ds_tenant.uid" ]; then printf 'unavailable cluster UID\n' > "$diag_logs/sql/$ds_tenant-unavailable.txt"; continue; fi
    ds_uid=$(cat "$diag_source/$ds_tenant.uid")
    if prefix_diag_k get pods -l "rhiza.mrchypark.dev/cluster-uid=$ds_uid" -o json > "$diag_private/$ds_tenant-pods.json" 2> "$diag_logs/sql/$ds_tenant-pods.stderr"; then ds_rc=0; else ds_rc=$?; fi
    printf '%s\n' "$ds_rc" > "$diag_logs/sql/$ds_tenant-pods.exit"
    if [ "$ds_rc" -ne 0 ]; then ds_failed=1; continue; fi
    jq -r '.items|sort_by(.metadata.uid)|.[]|[.metadata.name,.metadata.uid]|@tsv' "$diag_private/$ds_tenant-pods.json" > "$diag_logs/sql/$ds_tenant-pods.tsv"
    while IFS="$(printf '\t')" read -r ds_pod ds_pod_uid; do
      ds_total=$((ds_total+1))
      if [ "$ds_total" -gt 12 ]; then printf 'pod cap12 exceeded; logs incomplete\n' > "$diag_logs/sql/truncated.txt"; ds_failed=1; continue; fi
      prefix_diag_pod "$ds_pod" "$ds_pod_uid" > "$diag_logs/sql/$ds_pod_uid-worker.log" 2>&1 &
      ds_pid=$!; ds_pids="$ds_pids $ds_pid"
      printf '%s\t%s\t%s\t%s\n' "$ds_pid" "$ds_tenant" "$ds_pod" "$ds_pod_uid" >> "$diag_logs/sql/workers.tsv"
    done < "$diag_logs/sql/$ds_tenant-pods.tsv"
  done
  for ds_pid in $ds_pids; do if wait "$ds_pid"; then ds_rc=0; else ds_rc=$?; fi; printf '%s\t%s\n' "$ds_pid" "$ds_rc" >> "$diag_logs/sql/workers.exit"; [ "$ds_rc" -eq 0 ] || ds_failed=1; done
  # Keep raw redacted logs; this extract is only the existing server allowlist classification.
  grep -hE 'managed SQL unavailable operation=(execute|query|recover-pending|leave-voter|unknown) code=(internal|commit_unknown|sql_not_submitted|sql_recovery_required|timeout|canceled|invalid_request|not_ready|quorum_unavailable|request_conflict|durability_unavailable|overloaded) stage=(unknown|validation|authority|pending|repair|admission|reservation) recovery_required=(true|false)' "$diag_logs"/sql/*-sql-*.log > "$diag_logs/sql/allowlist-classifications.log" 2> "$diag_logs/sql/classification.stderr"
  ds_class_rc=$?
  printf '%s\n' "$ds_class_rc" > "$diag_logs/sql/classification.exit"
  [ "$ds_class_rc" -le 1 ] || ds_failed=1
  return "$ds_failed"
}
prefix_diag_verify() {
  mkdir -p "$diag_logs/readback" || return 1
  dv_failed=0
  for dv_tenant in a b; do
    # Probe existing CLOSED ledgers only. Never create a schema, row, phase or retry.
    # shellcheck disable=SC2016
    if prefix_diag_k exec client -- sh -c '
      for phase in init baseline non-fast fast scale; do
        dir=/results/$1/$phase
        a=no; o=no; f=no
        [ ! -f "$dir/acks.jsonl" ] || a=yes
        [ ! -f "$dir/operations.jsonl" ] || o=yes
        [ ! -f "$dir/finished.json" ] || f=yes
        printf "%s\t%s\t%s\t%s\n" "$phase" "$a" "$o" "$f"
      done' sh "$dv_tenant" > "$diag_logs/readback/$dv_tenant-ledgers.tsv" 2> "$diag_logs/readback/$dv_tenant-probe.stderr"; then dv_rc=0; else dv_rc=$?; fi
    printf '%s\n' "$dv_rc" > "$diag_logs/readback/$dv_tenant-probe.exit"
    if [ "$dv_rc" -ne 0 ]; then dv_failed=1; continue; fi
    dv_acks='' dv_ops='' dv_sep=''
    while IFS="$(printf '\t')" read -r dv_phase dv_a dv_o dv_f; do
      if [ "$dv_a:$dv_o:$dv_f" = yes:yes:yes ]; then
        dv_acks="$dv_acks$dv_sep/results/$dv_tenant/$dv_phase/acks.jsonl"
        dv_ops="$dv_ops$dv_sep/results/$dv_tenant/$dv_phase/operations.jsonl"
        dv_sep=,
      fi
    done < "$diag_logs/readback/$dv_tenant-ledgers.tsv"
    if [ -z "$dv_ops" ]; then printf 'no closed ledger pair; no query executed\n' > "$diag_logs/readback/$dv_tenant-skipped.txt"; continue; fi
    # A/B independent verifies run concurrently under the caller's fixed 90s budget.
    prefix_diag_k exec client -- /usr/local/bin/ha-managed-load verify --urls "http://client-$dv_tenant:8080" --token-file /auth/admin.token --acks "$dv_acks" --operations "$dv_ops" --timeout 5s --output "/results/$dv_tenant/failure-diagnostic-verify" > "$diag_logs/readback/$dv_tenant-process.log" 2>&1 &
    dv_pid=$!
    printf '%s\t%s\n' "$dv_pid" "$dv_tenant" >> "$diag_logs/readback/workers.tsv"
  done
  if [ -f "$diag_logs/readback/workers.tsv" ]; then
    while IFS="$(printf '\t')" read -r dv_pid dv_tenant; do
      if wait "$dv_pid"; then dv_rc=0; else dv_rc=$?; fi
      printf '%s\n' "$dv_rc" > "$diag_logs/readback/$dv_tenant.exit"
      [ "$dv_rc" -eq 0 ] || dv_failed=1
      if prefix_diag_k exec client -- cat "/results/$dv_tenant/failure-diagnostic-verify/summary.json" > "$diag_logs/readback/$dv_tenant-summary.json" 2> "$diag_logs/readback/$dv_tenant-summary.stderr"; then
        jq '{ack_ids,verified_ack_ids,submitted_ids,verified_submitted_ids,unverified_submitted_ids,unknown_present_not_ack,unknown_absent_unresolved,mismatches,batch_size_limit,scope:"post-failure diagnostic of closed ledger pairs only; NOT original qualification PASS"}' "$diag_logs/readback/$dv_tenant-summary.json" > "$diag_logs/readback/$dv_tenant-observation.json" || dv_failed=1
      else printf 'summary unavailable; unverified count unknown\n' > "$diag_logs/readback/$dv_tenant-unverified.txt"; dv_failed=1; fi
    done < "$diag_logs/readback/workers.tsv"
  fi
  return "$dv_failed"
}
