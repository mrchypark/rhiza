#!/bin/sh
# Sourced by guard-recovery-ci.sh after its CI-only Kind, namespace, image,
# membership, data and operator checks. Never accept a caller's Pod list.
: "${writer:?}" "${private:?}" "${namespace:?}" "${logs:?}" "${nonce:?}"
: "${svc_uid:?}" "${durability:?}" "${chaos_kind:?}" "${query:?}" "${operator_pod:?}"

# Resolve all three Pods back to the original verified roster every time,
# including the uninjured witness. A restart is NOT a new Pod.
restart_roster() {
  k get pods -l "rhiza.mrchypark.dev/cluster-uid=$uid" -o json |
    jq -e --arg writer "$writer" --slurpfile old "$baseline" '
      [.items[] | select(.metadata.deletionTimestamp==null and .spec.hostNetwork!=true and
        (.spec.containers|length)==1 and .spec.containers[0].image==$writer and
        (.status.containerStatuses|length)==1 and .status.containerStatuses[0].name=="sql") |
        .status.containerStatuses[0] as $c |
        {name:.metadata.name,uid:.metadata.uid,node:.spec.nodeName,ip:.status.podIP,
         id:$c.containerID,restarts:$c.restartCount,running:($c.state.running!=null),
         terminated:($c.state.terminated.containerID//$c.lastState.terminated.containerID)}] |
      sort_by(.name) | select(map({name,uid,node,ip})==($old[0]|map({name,uid,node,ip})) and
        .[2].id==$old[0][2].id and .[2].running and .[2].restarts==0)' > "$private/roster"
}

kill_record() {
  k get podchaos "$fault" -o json |
    jq -e --arg ns "$namespace" --rawfile uid "$private/$fault.owned" --slurpfile pods "$before" '
      ($pods[0][:2]|map(.name)) as $victims |
      select(.metadata.uid==$uid and .metadata.deletionTimestamp==null and
        .spec.action=="container-kill" and .spec.mode=="all" and .spec.duration=="30s" and
        .spec.containerNames==["sql"] and .spec.selector.pods=={($ns):$victims} and
        any(.status.conditions[]?;.type=="AllInjected" and .status=="True") and
        ([.status.experiment.containerRecords[].id]|sort)==($victims|map($ns+"/"+.+"/sql")|sort) and
        all(.status.experiment.containerRecords[];.phase=="Injected" and .injectedCount==1 and .recoveredCount==0)) |
      {uid:.metadata.uid,spec,records:[.status.experiment.containerRecords[]|{id,phase,injectedCount,recoveredCount}]}' > "$logs/$fault-injected.json"
}

kill_effect() {
  restart_roster && jq -e --slurpfile old "$before" '
    . as $now | all(range(2); . as $i | $now[$i].terminated==$old[0][$i].id and
      ($now[$i].running==false or ($now[$i].id!=$old[0][$i].id and $now[$i].restarts>$old[0][$i].restarts)))' \
      "$private/roster" >/dev/null
}

kill_pair() {
  fault="kill-$nonce-$hop-$round"
  before="$logs/$fault-before.json"
  guard
  same_operator
  restart_roster
  jq -e 'select(all(.[:2][]; .running and (.id|test("^containerd://[a-f0-9]{64}$"))))' "$private/roster" > "$before"
  jq -n --arg name "$fault" --arg ns "$namespace" --arg id "$nonce" --slurpfile old "$before" '
    {apiVersion:"chaos-mesh.org/v1alpha1",kind:"PodChaos",
     metadata:{name:$name,namespace:$ns,labels:{"rhiza-ci-run":$id}},
     spec:{action:"container-kill",mode:"all",duration:"30s",containerNames:["sql"],
       selector:{namespaces:[$ns],pods:{($ns):($old[0][:2]|map(.name))}}}}' |
    k create -f - -o jsonpath='{.metadata.uid}' > "$private/$fault.owned"
  faults="$faults $fault"
  test -s "$private/$fault.owned"
  wait_for 18 kill_record
  wait_for 15 kill_effect
  cp "$private/roster" "$logs/$fault-effect.json"
  # container-kill is one-shot. Delete this exact object before another
  # injection, even if its duration has not expired.
  guard
  jq -n --rawfile uid "$private/$fault.owned" '{apiVersion:"v1",kind:"DeleteOptions",preconditions:{uid:$uid}}' |
    k delete --raw "/apis/chaos-mesh.org/v1alpha1/namespaces/$namespace/podchaos/$fault" -f - >/dev/null
  k --request-timeout=50s wait --for=delete "podchaos/$fault" --timeout=45s
  k get podchaos "$fault" --ignore-not-found -o name > "$private/absent"
  [ ! -s "$private/absent" ]
  mv "$private/$fault.owned" "$logs/$fault-deleted.uid"
}

# beforeAckSealRequest.transition has no manual flag. Both admission paths
# produce this reservation; prove automatic admission separately after cutover.
chain_reservation() {
  jq -e --arg svc "$svc_uid" --arg mode "$durability" --arg uid "$uid" '
    .transition as $t |
    select(.replicas==4 and $t.serviceUID==$svc and $t.expectedGeneration==0 and
      ($t|has("manual")|not) and ($t.targetClusterUID|type=="string" and length>0 and .!=$uid) and
      ($t.targetAssignment|test("^guard-v1-[a-f0-9]{64}$")) and
      ($t.operationID|test("^managed-"+$mode+"/v1/[a-f0-9]{64}$")) and
      (if $mode=="async" then $t.guardVersion=="async-v1" and
         $t.durability=="async" and $t.acceptedUnpublishedTailLoss==true
       else $mode=="before-ack" and $t.guardVersion==null and
         $t.durability==null and $t.acceptedUnpublishedTailLoss==null end))' "$private/source"
}

chain_suspect() {
  k get svc rhiza-sql -o json | jq -e --arg uid "$uid" --arg svc "$svc_uid" '
    select(.metadata.uid==$svc and .metadata.deletionTimestamp==null and
      .spec.selector=={"rhiza.mrchypark.dev/cluster-uid":$uid,"rhiza.mrchypark.dev/generation":"0"} and
      .metadata.annotations["rhiza.mrchypark.dev/recovery-source"]==$uid and
      .metadata.annotations["rhiza.mrchypark.dev/recover-source-uid"]==null) |
    .metadata.annotations["rhiza.mrchypark.dev/quorum-lost-since"]|select(type=="string" and length>0)'
}

# Keep killing only the same pair as they restart. At least two independent
# injections must be proven; a timeout or an earlier reservation is a failure.
lose_pair() {
  round=0
  scaled=false
  stop_at=$(($(date +%s)+180))
  while [ "$(date +%s)" -lt "$stop_at" ]; do
    k get rhizacluster "$source_name" -o json | jq -e --arg uid "$uid" --arg mode "$durability" --slurpfile old "$baseline" '
      select(.metadata.uid==$uid and .status.replicaStep==null and .spec.automaticRecovery=="A" and
        .spec.failureGraceSeconds==12 and .status.bootstrapPlan.durability==$mode and
        ([.status.bootstrapPlan.members[].podUID]|sort)==($old[0]|map(.uid)|sort)) |
      {replicas:.spec.replicas,transition:.status.authority.transition}' > "$private/source"
    if jq -e '.transition!=null' "$private/source" >/dev/null; then
      stage "$hop-reservation"
      jq --arg svc "$svc_uid" --argjson rounds "$round" --argjson scaled "$scaled" '
        {rounds:$rounds,scaled:$scaled,replicas,service_matches:(.transition.serviceUID==$svc),
         transition_fields:(.transition|keys)}' "$private/source" > "$logs/$hop-admission.json"
      [ "$round" -ge 2 ]
      [ "$scaled" = true ]
      chain_reservation > "$logs/$hop-reserved.json"
      return 0
    fi
    restart_roster
    if jq -e 'all(.[:2][];.running)' "$private/roster" >/dev/null; then
      round=$((round+1))
      [ "$round" -le 7 ]
      kill_pair
    fi
    if [ "$round" -ge 2 ] && [ "$scaled" = false ] &&
       chain_suspect > "$logs/$hop-suspect.json"; then
      # Bracket the successful scale proposal with the same live clock. It
      # can later reset as the victims restart, before sustained quorum loss.
      guard || return 1
      # A reservation may have landed during kill_pair. Re-read after it
      # and fence the scale against any intervening status or spec change.
      rv=$(k get rhizacluster "$source_name" -o json | jq -er --arg uid "$uid" '
        select(.metadata.uid==$uid and .metadata.deletionTimestamp==null and .spec.replicas==3 and
          .status.authority!=null and .status.authority.transition==null and .status.replicaStep==null) |
        .metadata.resourceVersion | select(type=="string" and length>0)') || return 1
      k scale "rhizacluster/$source_name" --current-replicas=3 --resource-version="$rv" --replicas=4 || return 1
      chain_suspect > "$logs/$hop-after-scale.json" || return 1
      cmp "$logs/$hop-suspect.json" "$logs/$hop-after-scale.json" || return 1
      scaled=true
    fi
    sleep 1
  done
  return 1
}

chain_switched() {
  k get svc rhiza-sql -o json | jq -e --arg svc "$svc_uid" --arg target "$target" '
    select(.metadata.uid==$svc and .metadata.annotations["rhiza.mrchypark.dev/recover-source-uid"]==null and
      .metadata.annotations["rhiza.mrchypark.dev/quorum-lost-since"]==null and
      (.metadata.annotations["rhiza.mrchypark.dev/recovery-cutover"]//""|test("^[a-f0-9]{64}$")) and
      .spec.selector=={"rhiza.mrchypark.dev/cluster-uid":$target,"rhiza.mrchypark.dev/generation":"0"}) |
    {uid:.metadata.uid,selector:.spec.selector}' > "$logs/$hop-service.json"
}

chain_target() {
  # The successor records recoveryHistory on its first selected scan, not
  # atomically with the Service PUT. Wait for the exact reserved handoff.
  prior_history='[]'
  if [ "$hop" = bc ]; then
    prior_history=$(jq -cer '.history|select(length==1)' "$logs/ab-target.json") || return 1
  fi
  k get rhizaclusters -o json | jq -e --arg target "$target" --arg source "$uid" --arg hop "$hop" \
    --argjson prior "$prior_history" \
    --arg mode "$durability" --slurpfile new "$logs/$hop-new.json" --slurpfile reserved "$logs/$hop-reserved.json" '
    $reserved[0].transition as $t | (if $hop=="ab" then 1 else 2 end) as $n |
    .items | select(length==($n+1)) | .[] |
    select(.metadata.uid==$target and .spec.replicas==3 and .spec.automaticRecovery=="A" and
      .spec.failureGraceSeconds==12 and
      .status.replicaStep==null and .status.authority.transition==null and
      .status.applicationInit.plan.assignmentID==$t.targetAssignment and .status.bootstrapPlan.durability==$mode and
      ([.status.bootstrapPlan.members[].podUID]|sort)==($new[0]|map(.uid)|sort) and
      (.status.recoveryHistory|length)==$n and .status.recoveryHistory[:-1]==$prior) |
    .status.recoveryHistory[-1] as $last |
    {name:.metadata.name,uid:.metadata.uid,anchor:.status.authority.evidence.Anchor,history:.status.recoveryHistory} |
    select((.anchor//""|test("^[a-f0-9]{64}$")) and .anchor==$last.anchor and
      $last.sourceUID==$source and $last.targetUID==$target and $last.operationID==$t.operationID and
      $last.planned!=true)' > "$logs/$hop-target.json"
}

# Scope to the unchanged operator and this exact source. Repeated kills can
# cause several complete suspect/reset cycles. Only the final uninterrupted
# clock may qualify the seal. Never publish raw log lines.
chain_phases() {
  k logs "pod/$operator_pod" -c operator --tail=2000 --limit-bytes=1048576 > "$private/chain-log" || return 1
  jq -Rn --arg uid "$uid" --arg ns "$namespace" --arg source "$source_name" \
    --slurpfile clock "$logs/$hop-suspect.json" --slurpfile reserved "$logs/$hop-reserved.json" \
    --slurpfile new "$logs/$hop-target.json" '
    $reserved[0].transition.operationID as $id |
    def number: if (.//""|test("^[0-9]{1,16}$")) then tonumber else null end;
    # RFC3339Nano omits trailing zeros. Keep nanoseconds separate for ordering.
    def stamp: (try (capture("^(?<utc>[^.Z]+)([.](?<ns>[0-9]{1,9}))?Z$") |
      [(.utc+"Z"|fromdateiso8601), (.ns+"000000000")[:9]]) catch null) // null;
    def policy: .grace_seconds=="12" and .grace_source=="cr";
    def success: .outcome=="ok" and .target==$new[0].name and .operation_id==$id and .anchor==$new[0].anchor;
    [inputs|select(contains("GUARD_RECOVERY_PHASE ")) |
      [scan(" (ts|phase|namespace|cluster|uid|target|since|previous_since|grace_seconds|grace_source|elapsed_ms|operation_id|outcome|anchor|tip)=([^ ]+)") |
       {key:.[0],value:.[1]}] | from_entries |
      select(.uid==$uid and .namespace==$ns and .cluster==$source) |
      select(.phase|IN("quorum_suspect_started","quorum_suspect_reset","grace_expired",
        "manual_recovery_requested","fenced","cutover"))] as $events |
    reduce $events[] as $e ({state:"idle",observed:false,resets:0};
      ($e.ts|stamp) as $at | ($e.since|stamp) as $start |
      if .error then .
      elif $at==null or $at<.last then .error="event_time"
      elif $e.phase=="manual_recovery_requested" then .error="manual"
      elif $e.phase=="quorum_suspect_started" then
        if .state!="idle" or $start==null or $start>$at or $start<=.last or ($e|policy|not)
        then .error="invalid_start"
        else .state="active" | .since=$e.since | .observed=(.observed or $e.since==$clock[0]) end
      elif $e.phase=="quorum_suspect_reset" then
        if (.state!="active" and .state!="expired") or $e.previous_since!=.since then .error="invalid_reset"
        else .state="idle" | .since=null | .resets+=1 end
      elif $e.phase=="grace_expired" then
        if (.state!="active" and .state!="expired") or $e.since!=.since or ($e|policy|not) or
           ($e.elapsed_ms|number)<12000 or $at<[$start[0]+12,$start[1]] then .error="invalid_grace"
        else .state="expired" end
      elif $e.phase=="fenced" then
        if (.state!="expired" and .state!="sealed") or (.observed|not) or ($e|success|not) or
           ($e.tip|number)<=0 or (.tip!=null and .tip!=($e.tip|number)) then .error="invalid_seal"
        else .state="sealed" | .tip=($e.tip|number) end
      elif $e.phase=="cutover" and $e.outcome=="ok" then
        if .state!="sealed" or ($e|success|not) then .error="invalid_switch" else .state="switched" end
      else . end | .last=$at) |
    {state,error,observed,resets,tip,original_clock:(.since==$clock[0]),
     events:($events[-16:]|map({phase,grace:(.grace_seconds|number),cr:(.grace_source=="cr"),
       elapsed_ms:(.elapsed_ms|number),scale_clock:((.since//.previous_since)==$clock[0]),
       tip:(.tip|number),bound_success:success}))}' \
    "$private/chain-log" > "$logs/$hop-phases.json" &&
    jq -e '.state=="switched" and .error==null and .tip>0 and .tip<=9007199254740991' "$logs/$hop-phases.json" >/dev/null
}

# The indexed lookup requires b, and the second incident must exercise data
# written on B. A shorter cut cannot qualify this test. For Async the last
# Graph write in either generation may be outside its sealed prefix. Never
# compare an unpublished A slot against B's tip (the slot may be reused).
chain_published() {
  if [ "$hop" = ab ]; then
    set -- 0 c "$logs/ack-create.json" "$logs/ack-1.json" "$logs/graph-ack-a.json" \
      "$logs/graph-ack-b.json" "$logs/graph-ack-c.json"
  else
    previous=$(jq -er '.tip' "$logs/ab-phases.json") || return 1
    set -- "$previous" d "$logs/ack-2.json" "$logs/graph-ack-d.json"
  fi
  base_tip=$1
  last_key=$2
  shift 2
  jq -se --argjson base "$base_tip" --arg key "$last_key" --arg mode "$durability" \
    --argjson graph "$graph" --slurpfile phases "$logs/$hop-phases.json" '
    $phases[0].tip as $tip | map(.slot) as $slots |
    select(length==(if $key=="c" then 5 else 2 end) and all(.[];
      .status=="committed" and (.slot|type=="number" and .>$base and .==floor and .<=9007199254740991)) and
      $slots==($slots|unique)) |
    if $slots[-2]>$tip then error("sealed cut does not cover restart test prerequisites")
    elif $slots[-1]>$tip and $mode!="async" then error("BeforeAck write beyond sealed tip")
    else {tip:$tip,slots:$slots,unpublished_tail:($slots[-1]>$tip),
      graph:(if $slots[-1]>$tip then $graph else $graph+[[$key]] end)} end' "$@"
}

chain_endpoints() {
  k get endpointslices -l kubernetes.io/service-name=rhiza-sql -o json |
    jq -e --slurpfile new "$logs/$hop-new.json" --arg svc "$svc_uid" '
      select(all(.items[];any(.metadata.ownerReferences[]?;.kind=="Service" and .uid==$svc))) |
      [.items[].endpoints[] | select(.conditions.ready==true) | .targetRef.uid] | sort |
      select(.==($new[0]|map(.uid)|sort))' > "$logs/$hop-endpoints.json"
}

check_generation() {
  for member in rhiza-sql $(jq -r '.[].ip' "$logs/$hop-new.json"); do
    rows "$member" "$1"
    graph_rows "$member" "$2"
    probe "$member" 200
  done
  printf 'hop=%s rows=%s graph=%s service_and_all_voters=verified\n' "$hop" "$1" "$2" >> "$logs/direct.txt"
}

guard_restart_chain() {
  [ "$chaos_kind" = podchaos ]
  baseline=$logs/old.json
  expected='[[1]]'
  graph='[["a"],["b"]]'
  for hop in ab bc; do
    stage "$hop-lose-pair"
    same_operator
    lose_pair
    target=$(jq -er '.transition.targetClusterUID' "$logs/$hop-reserved.json")
    [ "$uid" != "$target" ]
    stage "$hop-switch"
    wait_for 180 chain_switched
    wait_for 90 snapshot "$target" ready "$logs/$hop-new.json"
    wait_for 45 chain_endpoints
    stage "$hop-target"
    wait_for 45 chain_target
    k get configmaps -o json | jq -e --slurpfile new "$logs/$hop-target.json" '
      [.items[]|select(.immutable==true and .data.anchor==$new[0].anchor and
        .metadata.deletionTimestamp==null and (.metadata.name|startswith("rhiza-anchor-")))]|length==1' >/dev/null
    stage "$hop-published"
    same_operator
    chain_phases
    chain_published > "$logs/$hop-published.json"
    graph=$(jq -cer '.graph' "$logs/$hop-published.json")
    stage "$hop-stale"
    restart_roster
    cp "$private/roster" "$logs/$hop-old.json"
    witness=$(jq -er '.[2].ip' "$private/roster")
    http "$witness" query "$query" 503
    [ "$(cat "$private/body")" = "operation unavailable" ]
    http "$witness" execute "{\"request_id\":\"stale-$hop\",\"sql\":\"INSERT INTO guard_ci VALUES (999)\"}" 503
    [ "$(cat "$private/body")" = "operation unavailable" ]
    printf 'hop=%s surviving_old=%s query=503 execute=503\n' "$hop" "$witness" >> "$logs/direct.txt"
    restart_roster
    wait_for 110 verify_restarts
    cp "$private/roster" "$logs/$hop-restarts.json"
    stage "$hop-verify"
    # Retry unavailability only, never a successful but incorrect read.
    wait_for 30 http rhiza-sql query "$query" 200
    jq -e --argjson want "$expected" '.rows==$want' "$private/body" >/dev/null
    check_generation "$expected" "$graph"
    if [ "$hop" = ab ]; then
      write_row rhiza-sql 2
      graph_write rhiza-sql d
      expected='[[1],[2]]'
      # Wait out the configured 5s cooldown before the next independent incident.
      sleep 6
      check_generation "$expected" "$(jq -cn --argjson graph "$graph" '$graph+[["d"]]')"
    else
      write_row rhiza-sql 3
      graph_write rhiza-sql e
      expected='[[1],[2],[3]]'
      check_generation "$expected" "$(jq -cn --argjson graph "$graph" '$graph+[["e"]]')"
    fi
    chain_switched
    chain_endpoints
    snapshot "$target" ready "$private/current"
    cmp "$private/current" "$logs/$hop-new.json"
    same_operator
    baseline=$logs/$hop-new.json
    source_name=$(jq -er '.name' "$logs/$hop-target.json")
    uid=$target
  done
  jq -se 'map(.transition.operationID)|unique|length==2' "$logs/ab-reserved.json" "$logs/bc-reserved.json" >/dev/null
}

verify_restarts() {
  restart_roster && jq -e --slurpfile old "$baseline" '
    . as $now | all(range(2); . as $i | $now[$i].restarts>=2 and
      $now[$i].id!=$old[0][$i].id)' "$private/roster" >/dev/null
}
