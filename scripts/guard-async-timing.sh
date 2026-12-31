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
    if [ "$1" = before ]; then
      jq -ec --argjson i "$i" '{i:$i,slot}' "$private/body" >> "$logs/kv-acks.jsonl"
    fi
    kv_sample "$1" get "$kv_query"
    jq -e --arg value "$final_value" '.found==true and .value==$value' "$private/body" >/dev/null
    i=$((i+1))
    sleep 0.7
  done
}

unchanged_source() {
  source_status && jq -e '.transition==null' "$private/source" >/dev/null &&
    k get svc rhiza-sql -o json | jq -e --arg uid "$uid" --arg svc "$svc_uid" '
      .metadata.uid==$svc and
      .spec.selector=={"rhiza.mrchypark.dev/cluster-uid":$uid,"rhiza.mrchypark.dev/generation":"0"} and
      .metadata.annotations["rhiza.mrchypark.dev/quorum-lost-since"]==null' >/dev/null
}

sample_injected() {
  # check_fault binds the UID and exact targets, requires AllInjected,
  # excludes AllRecovered, and checks every container is still injected.
  sample_before=$(date +%s.%N) || return 1
  check_fault AllInjected || return 1
  sample_after=$(date +%s.%N) || return 1
  jq -ec --argjson before "$sample_before" --argjson after "$sample_after" \
    '{uid,before:$before,after:$after,conditions,records}' \
    "$logs/$short_fault-AllInjected.json" >> "$logs/transient-injected.jsonl" || exit 1
}

transient_summary() {
  # Kind and the runner share the host clock. Bound the start of suspicion
  # to this injection, not any earlier pair in this operator's lifetime.
  jq -e --slurpfile start "$logs/transient-start" --slurpfile healed "$logs/transient-recovered" \
    --slurpfile injected "$logs/transient-injected.jsonl" --rawfile owned "$private/$short_fault.owned" \
    --slurpfile recovery "$logs/$short_fault-AllRecovered.json" \
    --slurpfile endtime "$logs/transient-end" '
    def epoch:
      (capture("^(?<utc>[^.Z]+)(?<fraction>[.][0-9]{1,9})?Z$") // error("invalid phase time")) |
      (.utc+"Z"|fromdateiso8601) + ("0"+(.fraction//"")|tonumber);
    def timestamp: type=="number" and .>0 and isfinite;
    def condition($name): any(.conditions[]; .type==$name and .status=="True");
    select($owned!="" and ($recovery|length)==1 and $recovery[0].uid==$owned) |
    select(all([$start,$healed,$endtime][]; length==1 and (.[0]|timestamp)) and $healed[0]<=$endtime[0]) |
    select(all($injected[]; .uid==$owned and (.before|timestamp) and (.after|timestamp) and
      $start[0]<=.before and .before<=.after and .after<$healed[0] and
      condition("AllInjected") and (condition("AllRecovered")|not) and
      (.records|length)==4 and all(.records[];.phase=="Injected" and .injectedCount==1 and .recoveredCount==0))) |
    map(select(.phase=="quorum_suspect_started" or .phase=="quorum_suspect_reset" or
      .phase=="grace_expired" or .phase=="manual_recovery_requested")) |
    map(select((.ts|epoch)>=$start[0])) |
    select(map(.phase)==["quorum_suspect_started","quorum_suspect_reset"] and (.[0].since|type=="string")) |
    (.[0].since|epoch) as $since | (.[0].ts|epoch) as $began | (.[1].ts|epoch) as $reset |
    # A late AllRecovered observation does not establish when injection ended.
    # Require an entire successful AllInjected call inside this suspect pair.
    select(.[0].since==.[1].previous_since and .[0].grace_seconds=="15" and
      $start[0]<=$since and $since<=$began and
      $began<$reset and $reset<=$endtime[0]) |
    ($injected|map(select($began<=.before and .after<$reset))|first) as $proof |
    select($proof!=null) |
    {started:1,reset:1,since:.[0].since,started_at:.[0].ts,reset_at:.[1].ts,
      injected:($proof|{uid,before,after})}' "$logs/transient-phases.json"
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
  unchanged_source
  inject
  wait_for 15 sample_injected
  check_kv rhiza-sql "$final_value"
  # Keep sampling through the short fault so a later 3s operator poll can
  # be witnessed even when the first sample precedes suspicion.
  sample_deadline=$(($(date +%s)+10))
  while [ "$(date +%s)" -lt "$sample_deadline" ] && sample_injected; do sleep 0.2; done
  wait_for 45 check_fault AllRecovered
  date +%s.%N > "$logs/transient-recovered"
  faults=$long_faults
  # Require an unchanged selector and no reservation after the grace window.
  sleep 16
  unchanged_source
  same_old
  same_operator
  date +%s.%N > "$logs/transient-end"
  guard_phases > "$logs/transient-phases.json"
  transient_summary > "$logs/transient-summary.json"
  cat "$logs/transient-summary.json"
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
       selected:$x.spec.selector["rhiza.mrchypark.dev/cluster-uid"],
       generation:(if $x.kind=="Pod" then $x.metadata.labels["rhiza.mrchypark.dev/generation"]
         elif ($x.spec.selector|length)==2 then $x.spec.selector["rhiza.mrchypark.dev/generation"]
         else null end)}' \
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
    jq -se --arg uid "$uid" --arg svc "$svc_uid" 'any(.[];.uid==$svc and .selected==$uid and .generation=="0")' "$logs/services.jsonl" >/dev/null &&
    jq -se --arg uid "$uid" 'any(.[];.cluster==$uid and .ready)' "$logs/pods.jsonl" >/dev/null
}

stop_handoff_watches() {
  for pid in $watch_pids; do kill "$pid" 2>/dev/null || :; done
  for pid in $watch_pids; do wait "$pid" 2>/dev/null || :; done
  watch_pids=
}

observed_switch() {
  : "${target:?}"
  jq -se --arg target "$target" --arg svc "$svc_uid" 'any(.[];.uid==$svc and .selected==$target and .generation=="0")' \
    "$logs/services.jsonl" >/dev/null
}

first_kv_response() {
  # Stop at the first HTTP 200, even for malformed JSON or an empty value
  # (found:true with value omitted). Only verify_first_kv judges the body.
  wait_for 30 http rhiza-sql kv/get "$kv_query" 200
}

published_kv() {
  # Only the operation-bound sealed archive tip defines the required prefix.
  # The SQL/Graph fixture is needed for the later independent readback checks.
  jq -en --slurpfile phases "$logs/guard-phases.json" --slurpfile reservation "$logs/reserved.json" \
    --slurpfile baseline "$private/baseline-acks.jsonl" --slurpfile writes "$logs/kv-acks.jsonl" '
    def slot: type=="number" and .>0 and .==floor and .<=9007199254740991;
    $reservation[0].transition.operationID as $id |
    select($id|type=="string" and length>0) |
    ($phases[0]|map(select(.phase=="fenced" and .operation_id==$id and .outcome=="ok")|.tip|tonumber)
      | unique | select(length==1) | .[0] | select(slot)) as $tip |
    select(($baseline|length)==5 and ($writes|map(.i))==[range(1;31)]) |
    (($baseline+$writes)|map(.slot)) as $slots |
    select(all($slots[];slot) and $slots==($slots|unique)) |
    if $baseline[-1].slot>$tip then error("sealed cut does not cover SQL/Graph test prerequisites")
    else ($writes|map(select(.slot<=$tip))|length) as $n |
      {operation_id:$id,tip:$tip,published_puts:$n,unpublished_puts:(30-$n),last_ack_slot:$writes[-1].slot}
    end'
}

verify_first_kv() {
  jq -se --slurpfile cut "$logs/published-kv.json" '
    select(length==1) | .[0] |
    $cut[0].published_puts as $n |
    if $n==0 then .found==false and .value==null
    else .found==true and .value==(("before-"+($n|tostring))|@base64) end' "$private/body" >/dev/null
}

measure_handoff() {
  jq -e --arg svc "$svc_uid" '.transition.serviceUID==$svc and .transition.guardVersion=="async-v1" and
    .transition.durability=="async" and .transition.acceptedUnpublishedTailLoss==true' "$logs/reserved.json" >/dev/null
  stage observed-cutover
  wait_for 170 observed_switch
  # EndpointSlice propagation is distinct from selector CAS. Keep this
  # interval in the first-success metric, including unavailable reads.
  first_kv_response
  date +%s.%N > "$logs/first-kv-success"
  for pid in $watch_pids; do kill -0 "$pid"; done
  stop_handoff_watches
  # Validate the first successful read itself; never retry until a preferred
  # value appears or overwrite the recovered key before checking its value.
  stage published-readback
  guard_phases > "$logs/guard-phases.json"
  jq -c '{slot}' "$logs/ack-create.json" "$logs/ack-1.json" "$logs/graph-ack-a.json" \
    "$logs/graph-ack-b.json" "$logs/graph-ack-c.json" > "$private/baseline-acks.jsonl"
  published_kv > "$logs/published-kv.json"
  verify_first_kv
  stage kv-after
  kv_series after
}

guard_phases() {
  k logs deployment/rhiza-operator -c operator --tail=-1 |
    jq -Rn --arg uid "$uid" '[inputs|select(contains("GUARD_RECOVERY_PHASE ") and contains("uid="+$uid+" ")) |
      [scan(" (ts|phase|operation_id|tip|elapsed_ms|grace_seconds|grace_source|outcome|reason|since|previous_since|deadline)=([a-zA-Z0-9.:_/-]+)") |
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
  timing_summary > "$logs/handoff.json"
  cat "$logs/handoff.json"
}

timing_summary() {
  jq -en --slurpfile kv "$logs/kv-summary.json" --slurpfile pods "$logs/pods.jsonl" \
    --slurpfile svc "$logs/services.jsonl" --slurpfile cr "$logs/rhizaclusters.jsonl" \
    --slurpfile start "$logs/injection-start" --slurpfile get "$logs/first-kv-success" \
    --slurpfile roster "$logs/new.json" --arg source "$uid" --arg target "$target" --arg id "$svc_uid" '
    def timestamp: type=="number" and .>0 and isfinite;
    def ordered: all(.[];(.ts|timestamp) and (.kind|IN("ADDED","MODIFIED","DELETED")) and
      (.uid|type=="string" and length>0)) and (map(.ts)==(map(.ts)|sort));
    select(all([$start,$get][]; length==1 and (.[0]|timestamp)) and
      all([$cr,$svc,$pods][];ordered) and ($kv[0]|length)==4 and all($kv[0][];.n==30)) |
    ($roster[0]|select(length==3)|map(.uid)|unique|select(length==3)) as $voters |
    ($cr|map(select(.uid==$target))|first|select(.kind=="ADDED")|.ts) as $created |
    ($svc|map(select(.uid==$id))) as $events |
    select($events[0].selected==$source and all($events[];.generation=="0" and .kind!="DELETED")) |
    ($events|map(select(.selected==$target))|first|select(.kind=="MODIFIED")|.ts) as $switch |
    select(($created|timestamp) and ($switch|timestamp) and
      $start[0]<=$created and $created<=$switch and $switch<=$get[0] and
      all($events[];.selected==(if .ts<$switch then $source else $target end))) |
    # Replay only through the selector observation. A loss of readiness
    # invalidates the interval; unrelated updates do not restart its clock.
    ($pods|map(select(.ts<=$switch and (.cluster==$target or (.uid as $u|$voters|index($u)!=null))))) as $seen |
    select(all($seen[];.ts>=$created and .cluster==$target and .generation=="0" and (.ready|type=="boolean"))) |
    reduce $seen[] as $event ({pods:{},since:null};
      .pods[$event.uid]=($event.kind!="DELETED" and $event.ready) |
      if ([.pods|to_entries[]|select(.value)|.key]|sort)==$voters
      then .since=(.since//$event.ts) else .since=null end) |
    .since as $ready | select(($ready|timestamp) and $created<=$ready and $ready<=$switch) |
    {request_to_target_cr_ms:(($created-$start[0])*1000),
     all_ready_to_selector_ms:(($switch-$ready)*1000),
     selector_to_observed_kv_success_ms:(($get[0]-$switch)*1000),kv:$kv[0]}'
}
