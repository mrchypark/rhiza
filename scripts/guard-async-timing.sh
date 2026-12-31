# shellcheck shell=sh
# Sourced only by the isolated Kind driver. Measure both event streams on
# the runner clock; neither kubelet timestamps nor kubectl exec latency belong
# in the Service handoff or in-Pod curl latency samples.
: "${scenario:?}" "${durability:?}" "${private:?}" "${logs:?}" "${uid:?}" "${svc_uid:?}"
: "${nonce:?}" "${old_ips:?}" "${namespace:?}"
[ "$scenario" = handoff-async ] && [ "$durability" = async ] || exit 2
kv_query='{"key":"pointer","consistency":"linearizable"}'

check_kv() {
  http "$1" kv/get "$kv_query" 200 &&
    jq -e --arg value "$2" '.found==true and .value==$value' "$private/body" >/dev/null
}

kv_sample() {
  client_curl --config /auth/http -H 'Content-Type: application/json' --data "$3" \
    -w '\n%{http_code} %{time_total}\n' "http://rhiza-sql:8080/kv/$2" > "$private/reply"
  tail -n1 "$private/reply" | awk -v phase="$1" -v op="$2" '
    NF!=2 || $1!=200 || $2!~/^[0-9]+[.][0-9]+$/ {exit 1}
    {print phase,op,$2}' >> "$logs/kv-seconds.txt"
  sed '$d' "$private/reply" > "$private/body"
}

kv_series() {
  i=1
  while [ "$i" -le 30 ]; do
    final_value=$(printf '%s-%s' "$1" "$i" | base64)
    kv_sample "$1" put "{\"request_id\":\"kv-$1-$i\",\"key\":\"pointer\",\"value\":\"$final_value\"}"
    managed_initial_ack_oracle "$private/body" kv_ack
    kv_sample "$1" get "$kv_query"
    jq -e --arg value "$final_value" '.found==true and .value==$value' "$private/body" >/dev/null
    i=$((i+1))
    sleep 0.7
  done
}

unchanged_source() {
  source_status && jq -e '.transition==null' "$private/source" >/dev/null &&
    k get svc rhiza-sql -o json | jq -e --arg uid "$uid" --arg svc "$svc_uid" '
      .metadata.uid==$svc and .spec.selector["rhiza.mrchypark.dev/cluster-uid"]==$uid and
      .metadata.annotations["rhiza.mrchypark.dev/quorum-lost-since"]==null' >/dev/null
}

handoff_baseline() {
  stage kv-baseline
  kv_series before
  # Only the operator is isolated here. The next incident partitions the
  # peers themselves. Do not count an unobserved fault as a transient pass.
  stage transient-operator-partition
  short_fault="short-$nonce"
  long_faults=$faults
  faults=$short_fault
  inject
  wait_for 15 check_fault AllInjected
  check_kv rhiza-sql "$final_value"
  wait_for 45 check_fault AllRecovered
  faults=$long_faults
  # Require an unchanged selector and no reservation after the grace window.
  sleep 16
  unchanged_source
  same_old
  same_operator
  guard_phases > "$logs/transient-phases.json"
  jq -e 'map(select(.phase=="quorum_suspect_started" or .phase=="quorum_suspect_reset")) |
    {started:map(select(.phase=="quorum_suspect_started"))|length,
     reset:map(select(.phase=="quorum_suspect_reset"))|length} |
    select(.started==.reset)' "$logs/transient-phases.json" | tee "$logs/transient-summary.json"
  test -s "$logs/transient-summary.json"
  for ip in $old_ips; do check_kv "$ip" "$final_value"; done
}

start_handoff_watches() {
  watch_pids=
  for resource in pods services rhizaclusters; do
    mkfifo "$private/$resource.pipe"
    jq -c --unbuffered '
      select(.object.metadata.uid!=null) | .object as $x |
      {ts:now,uid:$x.metadata.uid,kind:.type,cluster:$x.metadata.labels["rhiza.mrchypark.dev/cluster-uid"],
       ready:(.type!="DELETED" and $x.metadata.deletionTimestamp==null and
         any($x.status.conditions[]?;.type=="Ready" and .status=="True")),
       selected:$x.spec.selector["rhiza.mrchypark.dev/cluster-uid"]}' \
      < "$private/$resource.pipe" > "$logs/$resource.jsonl" &
    watch_pids="$watch_pids $!"
    kubectl --kubeconfig "$RHIZA_HOST_KUBECONFIG" --context "kind-$namespace" -n "$namespace" \
      get "$resource" -w --output-watch-events -o json --request-timeout=300s > "$private/$resource.pipe" &
    watch_pids="$watch_pids $!"
  done
  wait_for 15 watches_ready
}

watches_ready() {
  jq -se --arg uid "$uid" 'any(.[];.uid==$uid)' "$logs/rhizaclusters.jsonl" >/dev/null &&
    jq -se --arg uid "$uid" 'any(.[];.selected==$uid)' "$logs/services.jsonl" >/dev/null &&
    jq -se --arg uid "$uid" 'any(.[];.cluster==$uid and .ready)' "$logs/pods.jsonl" >/dev/null
}

stop_handoff_watches() {
  for pid in $watch_pids; do kill "$pid" 2>/dev/null || :; done
  for pid in $watch_pids; do wait "$pid" 2>/dev/null || :; done
  watch_pids=
}

observed_switch() {
  : "${target:?}"
  jq -se --arg target "$target" --arg svc "$svc_uid" 'any(.[];.uid==$svc and .selected==$target)' \
    "$logs/services.jsonl" >/dev/null
}

measure_handoff() {
  jq -e --arg svc "$svc_uid" '.transition.serviceUID==$svc and .transition.guardVersion=="async-v1" and
    .transition.durability=="async" and .transition.acceptedUnpublishedTailLoss==true' "$logs/reserved.json" >/dev/null
  stage observed-cutover
  wait_for 170 observed_switch
  # EndpointSlice propagation is distinct from selector CAS. Keep this
  # interval in the first-success metric, including unavailable reads.
  wait_for 30 check_kv rhiza-sql "$final_value"
  date +%s.%N > "$logs/first-kv-success"
  stop_handoff_watches
  stage kv-after
  kv_series after
}

guard_phases() {
  k logs deployment/rhiza-operator -c operator |
    jq -Rn --arg uid "$uid" '[inputs|select(contains("GUARD_RECOVERY_PHASE ") and contains("uid="+$uid+" ")) |
      [scan(" (ts|phase|operation_id|elapsed_ms|grace_seconds|grace_source|outcome|reason|since|previous_since|deadline)=([a-zA-Z0-9.:_/-]+)") |
       {key:.[0],value:.[1]}] | from_entries]'
}

handoff_summary() {
  guard_phases > "$logs/guard-phases.json"
  # The reservation has no manual flag. Prove automatic admission from
  # source logs, then bind both the seal and the cutover to this reservation.
  jq -e --slurpfile reserved "$logs/reserved.json" '
    $reserved[0].transition.operationID as $id |
    all(.[];.phase!="manual_recovery_requested") and
    any(.[];.phase=="grace_expired" and .grace_seconds=="15") and
    any(.[];.phase=="fenced" and .operation_id==$id and .outcome=="ok") and
    any(.[];.phase=="cutover" and .operation_id==$id and .outcome=="ok")' "$logs/guard-phases.json" >/dev/null
  jq -Rn '[inputs|split(" ")|{phase:.[0],op:.[1],ms:(.[2]|tonumber*1000)}] |
    group_by([.phase,.op])|map(sort_by(.ms)|{phase:.[0].phase,op:.[0].op,n:length,
      p50_ms:.[14].ms,p95_ms:.[28].ms,max_ms:.[29].ms})' "$logs/kv-seconds.txt" > "$logs/kv-summary.json"
  jq -en --slurpfile kv "$logs/kv-summary.json" --slurpfile pods "$logs/pods.jsonl" \
    --slurpfile svc "$logs/services.jsonl" --slurpfile cr "$logs/rhizaclusters.jsonl" \
    --slurpfile start "$logs/injection-start" --slurpfile get "$logs/first-kv-success" \
    --arg target "$target" --arg id "$svc_uid" '
    ($cr|map(select(.uid==$target))|first.ts) as $created |
    ($svc|map(select(.uid==$id and .selected==$target))|first.ts) as $switch |
    ([foreach ($pods[]|select(.cluster==$target)) as $event ({};
      .[$event.uid]=$event.ready;
      select([.[]|select(.)]|length==3)|$event.ts)]|first) as $ready |
    select(($kv[0]|length)==4 and all($kv[0][];.n==30) and
      $created!=null and $ready!=null and $switch!=null) |
    {request_to_target_cr_ms:(($created-$start[0])*1000),
     all_ready_to_selector_ms:(($switch-$ready)*1000),
     selector_to_observed_kv_success_ms:(($get[0]-$switch)*1000),kv:$kv[0]}' > "$logs/handoff.json"
  cat "$logs/handoff.json"
}
