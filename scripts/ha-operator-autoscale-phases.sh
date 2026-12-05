#!/bin/sh
# shellcheck disable=SC2154
# Sourced only by test-operator-autoscale.sh; shared existing oracles stay read-only.
snapshot=0
owner='' hpa_uid='' hpa_name=''
snapshot_state() {
  snapshot=$((snapshot+1))
  prefix="$logs/snapshot-$(printf '%05d' "$snapshot")"
  date -u +%FT%TZ > "$prefix.time"
  k -n "$namespace" get rhizacluster sql --show-managed-fields -o json > "$prefix-cr.json"
  k -n "$namespace" get deployments -l "$selector" -o json > "$prefix-deployment.json"
  k -n "$namespace" get pods -l "$selector" -o json > "$prefix-pods.json"
  k -n "$namespace" get endpoints bootstrap-client -o json > "$prefix-endpoints.json"
  k -n "$namespace" get hpa -o json > "$prefix-hpa.json"
  k -n "$namespace" get scaledobjects -o json > "$prefix-scaledobjects.json"
  k -n "$namespace" get events -o json > "$prefix-events.json"
  k -n "$namespace" get deployment rhiza-operator -o json > "$logs/functional-operator-current-deployment.json"
  k -n "$namespace" get pods -l app.kubernetes.io/name=rhiza-operator -o json > "$logs/functional-operator-current-pods.json"
  [ "$(k get namespace "$namespace" -o jsonpath='{.metadata.uid}')" = "$nsuid" ]
  jq -e --arg uid "$uid" '.metadata.uid==$uid and (.metadata.resourceVersion|length)>0 and .spec.replicas>=3 and .spec.replicas<=5' "$prefix-cr.json" >/dev/null
  if [ -n "$operator_pod_uid" ]; then
    jq -e --arg uid "$deployment_uid" '(.items|length)==1 and .items[0].metadata.uid==$uid and (.items[0].metadata.resourceVersion|length)>0 and .items[0].spec.replicas>=3 and .items[0].spec.replicas<=5' "$prefix-deployment.json" >/dev/null
    managed_functional_operator_running current "$operator_pod_uid" "$operator_deployment_uid" "$operator_containers"
    jq -e '[.items[]|select(.metadata.deletionTimestamp==null and any(.status.conditions[]?;.type=="Ready" and .status=="True"))]|length>=3' "$prefix-pods.json" >/dev/null
    jq -e '[.subsets[]?.addresses[]?]|length>=3' "$prefix-endpoints.json" >/dev/null
  fi
}
scaledobject_ready() {
  [ -z "$owner" ] || jq -e --arg uid "$owner" --arg hpa "$hpa_name" '(.items|length)==1 and .items[0].metadata.uid==$uid and .items[0].status.hpaName==$hpa and any(.items[0].status.conditions[]?;.type=="Ready" and .status=="True")' "$prefix-scaledobjects.json" >/dev/null
}
client_transport_identity() {
  jq -n -ec --arg uid "$uid" --argjson previous "$3" --slurpfile cached "$1" --slurpfile live "$2" '
    def identity: {uid:.metadata.uid,owner:.status.authority.owner,generation:.status.authority.generation,binding:.status.authority.binding};
    def bound:
      identity as $i | (.status.repair.plan // .status.applicationInit.plan) as $p |
      $i.uid==$uid and $i.owner.uid==$uid and ($i.generation|type)=="number" and $i.generation>=0 and
      ($i.binding.deploymentUID|type)=="string" and ($i.binding.deploymentUID|length)>0 and
      ($i.binding.storageID|type)=="string" and ($i.binding.storageID|length)>0 and
      .status.authority.transition==null and
      $p.clusterUID==$uid and $p.generation==$i.generation and
      $p.deploymentUID==$i.binding.deploymentUID and $p.storageID==$i.binding.storageID and
      (if .status.repair==null then true else
        .status.repair as $r | ($r.plan.operationID|type)=="string" and ($r.plan.operationID|length)>0 and
        ($r.plan.expectedConfigID|type)=="number" and $r.plan.expectedConfigID>=1 and
        (if $r.state=="Completed" then $r.completion.kind=="Terminal" and
          $r.completion.operationID==$r.plan.operationID and $r.completion.expectedConfigID==$r.plan.expectedConfigID and
          $r.completion.expectedAbortSlot==$r.plan.expectedAbortSlot and $r.completion.configID==($r.plan.expectedConfigID+1) and
          $r.completion.finalVoterIDs==$r.plan.finalVoterIDs
         else $r.state=="Closed" end) end) and
      (if .status.replicaStep==null then true else .status.replicaStep as $s | .status.repair as $r |
        $s.generation==$i.generation and $s.deploymentUID==$i.binding.deploymentUID and
        ($s.to-$s.from|fabs)==1 and
        (if $r.state=="Completed" then
          ($s.configID==$r.completion.configID and $s.from==($r.completion.finalVoterIDs|length)) or
          ($s.configID==$r.plan.expectedConfigID and $r.completion.configID==($s.configID+1) and
           $s.to==($r.completion.finalVoterIDs|length) and
           (($r.plan.sequence=="add" and $s.to==($s.from+1)) or
            ($r.plan.sequence=="leave" and $s.to==($s.from-1))))
         else $s.configID==$r.plan.expectedConfigID and $s.to==($r.plan.finalVoterIDs|length) end) end);
    def continuous($a;$b):
      $a.status.repair as $old | $b.status.repair as $new |
      if $old==null then $new==null and $a.status.applicationInit.plan==$b.status.applicationInit.plan
      elif $old.plan.operationID==$new.plan.operationID then $old==$new
      else $old.state=="Completed" and ($new.state=="Closed" or $new.state=="Completed") and
        $new.plan.expectedConfigID==$old.completion.configID and
        $new.plan.expectedAbortSlot==$old.completion.expectedAbortSlot and
        (if $new.plan.sequence=="add" then
          ($new.plan.finalVoterIDs|length)==(($old.completion.finalVoterIDs|length)+1) and
          ($old.completion.finalVoterIDs-$new.plan.finalVoterIDs|length)==0
         elif $new.plan.sequence=="leave" then
          ($new.plan.finalVoterIDs|length)==(($old.completion.finalVoterIDs|length)-1) and
          ($new.plan.finalVoterIDs-$old.completion.finalVoterIDs|length)==0
         else false end) and ($new.state!="Closed" or
           ($b.status.replicaStep!=null and $b.status.replicaStep.from==($old.completion.finalVoterIDs|length)))
      end;
    $cached[0] as $a | $live[0] as $b |
    if ($a|bound) and ($b|bound) and ($a|identity)==($b|identity) and
      ($previous==null or $previous==($b|identity)) and continuous($a;$b)
    then $b|identity else error("transport authority/config identity changed") end'
}
client_forward() {
  client_membership="$prefix-cr.json"
  k -n "$namespace" get rhizacluster sql -o json > "$logs/$1-forward-cr.json" || return 1
  # Even a live backend cannot reuse authorization from a different observed authority.
  client_observed_identity=$(client_transport_identity "$prefix-cr.json" "$logs/$1-forward-cr.json" "${client_identity-null}") || return 1
  client_identity=$client_observed_identity
  printf '%s\n' "$client_identity" > "$logs/$1-forward-identity.json" || return 1
  k -n "$namespace" get pods -l "$selector" -o json > "$logs/$1-forward-pods.json" || return 1
  k -n "$namespace" get endpoints bootstrap-client -o json > "$logs/$1-forward-endpoints.json" || return 1
  jq -e --slurpfile endpoints "$logs/$1-forward-endpoints.json" '
    [$endpoints[0].subsets[]?.addresses[]?.targetRef | select(.kind=="Pod")] as $ready |
    [.items[] | select(.metadata.deletionTimestamp==null and .status.phase=="Running" and
      any(.status.conditions[]?; .type=="Ready" and .status=="True")) |
      select(.metadata as $pod | any($ready[]; .name==$pod.name and .uid==$pod.uid)) |
      {name:.metadata.name,uid:.metadata.uid,containers:(.status.containerStatuses | map({name,containerID,restartCount}))}] |
    sort_by(.name)' "$logs/$1-forward-pods.json" > "$logs/$1-forward-ready.json" || return 1
  if [ -n "${client_forward_pid-}" ]; then
    printf '%s\n' "$client_target" > "$logs/$1-forward-previous.json" || return 1
    if jq -e --arg uid "$client_uid" 'any(.[];.uid==$uid)' "$logs/$1-forward-ready.json" >/dev/null; then
      jq -e --argjson previous "$client_target" 'any(.[];.==$previous)' "$logs/$1-forward-ready.json" >/dev/null || return 1
      kill -0 "$client_forward_pid" || return 1
      printf '%s\n' "$client_target" > "$logs/$1-forward-target.json" || return 1
      printf '%s\n' reuse > "$logs/$1-forward-action.txt"
      return $?
    fi
    client_node=$(managed_functional_node_id "$client_uid") || return 1
    # Only a certified leave may replace a lost transport; app/forward failures stay failures.
    client_retired=0
    for client_cr in "$prefix-cr.json" "$logs/$1-forward-cr.json"; do
      if jq -e --arg uid "$uid" --arg node "$client_node" '
        .metadata.uid==$uid and .status.repair.state=="Completed" and
        .status.repair.plan.sequence=="leave" and .status.repair.completion.kind=="Terminal" and
        (.status.repair.completion.finalVoterIDs|length)>=3 and
        (.status.repair.completion.finalVoterIDs|index($node)|not)' "$client_cr" >/dev/null; then
        client_retired=1 client_membership=$client_cr
      fi
    done
    [ "$client_retired" = 1 ] || return 1
    stop_owned_pid "$client_forward_pid" || return 1
    pids=$(printf '%s\n' "$pids" | awk -v stopped="$client_forward_pid" '{for(i=1;i<=NF;i++) if($i!=stopped) print $i}')
    client_forward_pid=''
    printf '%s\n' certified-retirement > "$logs/$1-forward-action.txt" || return 1
  else
    printf '%s\n' initial > "$logs/$1-forward-action.txt" || return 1
  fi
  cp "$client_membership" "$logs/$1-forward-membership.json" || return 1
  client_target=''
  for client_candidate in $(jq -r '.[].uid' "$logs/$1-forward-ready.json"); do
    client_node=$(managed_functional_node_id "$client_candidate") || return 1
    if jq -e --arg node "$client_node" '(.status.repair.completion.finalVoterIDs // [.status.bootstrapPlan.members[].member.node_id]) | index($node)!=null' "$client_membership" >/dev/null; then
      client_target=$(jq -ec --arg uid "$client_candidate" 'first(.[]|select(.uid==$uid))' "$logs/$1-forward-ready.json") || return 1
      break
    fi
  done
  [ -n "$client_target" ] || return 1
  printf '%s\n' "$client_target" > "$logs/$1-forward-target.json" || return 1
  client_pod=$(printf '%s\n' "$client_target" | jq -er '.name') || return 1
  client_uid=$(printf '%s\n' "$client_target" | jq -er '.uid') || return 1
  forward "$1" 8080 "pod/$client_pod" || return 1
  client_forward_pid=$forward_pid client_port=$forward_port
}
post() {
  post_tag=$1 post_route=$2
  client_forward "$post_tag" || return 1
  printf '%s\n' "$3" > "$private/request.json"
  if curl -q --silent --show-error --noproxy '*' --max-time 30 --config "$private/http.curl" --header 'Content-Type: application/json' --data-binary "@$private/request.json" --dump-header "$logs/$post_tag.headers" --output "$logs/$post_tag.json" --write-out '%{http_code}' "http://127.0.0.1:$client_port/$post_route" > "$logs/$post_tag.http-code" 2> "$logs/$post_tag.stderr"; then post_rc=0; else post_rc=$?; fi
  printf '%s\n' "$post_rc" > "$logs/$post_tag.exit"
  [ "$post_rc" = 0 ] && [ "$(cat "$logs/$post_tag.http-code")" = 200 ]
}
checkpoint() {
  point=$1 point_target=$2 point_sequence=$3 point_goal=${4-$2}
  if [ "$point_target" = 4 ]; then
    autoscale_intermediate_oracle "$prefix" "$point_goal" "$point_sequence" "$logs/$point-roster.json" "$uid" "$deployment_uid" "$hpa_uid" "$owner" || return 1
  else
    managed_functional_external_roster_oracle "$prefix-cr.json" "$prefix-pods.json" "$prefix-deployment.json" "$prefix-endpoints.json" "$point_target" "$logs/$point-roster.json" "$point_sequence" || return 1
  fi
  jq -e --argjson target "$point_target" '.status.replicas==$target' "$prefix-cr.json" >/dev/null || return 1
  cp "$prefix-cr.json" "$logs/$point-cr.json"
  cp "$prefix-pods.json" "$logs/$point-pods.json"
  cp "$prefix-deployment.json" "$logs/$point-deployment.json"
  cp "$prefix-endpoints.json" "$logs/$point-endpoints.json"
}
commit_readback() {
  row=$((row+1))
  post "$1-write" execute "$(jq -cn --argjson row "$row" --arg value "$1" '{request_id:$value,sql:("INSERT INTO autoscale VALUES ("+($row|tostring)+",\u0027"+$value+"\u0027)")}')"
  managed_initial_ack_oracle "$logs/$1-write.json" insert_ack
  post "$1-read" query "$(jq -cn --argjson row "$row" '{sql:("SELECT id,value FROM autoscale WHERE id="+($row|tostring)),consistency:"linearizable"}')"
  jq -e --argjson row "$row" --arg value "$1" '.rows==[[$row,$value]]' "$logs/$1-read.json" >/dev/null || return 1
  jq -cn --argjson row "$row" --arg value "$1" '[$row,$value]' >> "$logs/committed-rows.jsonl"
}
wait_phase() {
  wait_target=$1 wait_tag=$2 wait_sequence=$3
  deadline=$(( $(date +%s) + 360 ))
  intermediate=0
  while :; do
    snapshot_state
    applied=$(jq -r '.status.appliedVoterCount // .spec.voterCount' "$prefix-cr.json")
    if [ "$applied" = 4 ] && [ "$intermediate" = 0 ]; then
      if checkpoint "$wait_tag-intermediate-4" 4 "$wait_sequence" "$wait_target"; then
        intermediate=1
        commit_readback "$wait_tag-intermediate-4"
      fi
    fi
    jq -e '(.items|length)==1' "$prefix-hpa.json" >/dev/null
    jq '.items[0]' "$prefix-hpa.json" > "$prefix-controller.json"
    current_uid=$(jq -r '.metadata.uid' "$prefix-controller.json")
    [ "$current_uid" = "$hpa_uid" ]
    if checkpoint "$wait_tag" "$wait_target" "$wait_sequence" && autoscale_hpa_oracle "$prefix-controller.json" "$wait_target" "$owner" && scaledobject_ready; then
      [ "$intermediate" = 1 ] || { echo "missing exact intermediate four-voter evidence: $wait_tag" >&2; return 1; }
      cp "$prefix-controller.json" "$logs/$wait_tag-hpa.json"
      cp "$prefix-events.json" "$logs/$wait_tag-events.json"
      commit_readback "$wait_tag"
      return 0
    fi
    [ "$(date +%s)" -lt "$deadline" ] || { echo "autoscale phase timed out: $wait_tag" >&2; return 1; }
    sleep 1
  done
}
threshold_patch() {
  patch_kind=$1 patch_name=$2 patch_path=$3 patch_value=$4
  k -n "$namespace" get "$patch_kind" "$patch_name" -o json > "$logs/$phase-before-patch.json"
  patch_uid=$(jq -r '.metadata.uid' "$logs/$phase-before-patch.json")
  patch_rv=$(jq -r '.metadata.resourceVersion' "$logs/$phase-before-patch.json")
  jq -n --arg uid "$patch_uid" --arg rv "$patch_rv" --arg path "$patch_path" --arg value "$patch_value" '[{op:"test",path:"/metadata/uid",value:$uid},{op:"test",path:"/metadata/resourceVersion",value:$rv},{op:"replace",path:$path,value:$value}]' > "$logs/$phase-patch.json"
  k -n "$namespace" patch "$patch_kind" "$patch_name" --type=json --patch-file "$logs/$phase-patch.json" -o json > "$logs/$phase-patched.json"
}
if [ "${1-}" = --self-test ]; then return 0; fi
operator_pod_uid='' operator_deployment_uid='' operator_containers=''
k -n kube-system get pods -l component=kube-controller-manager -o json > "$logs/kube-controller-manager.json"
hpa_actor=$(kcm_hpa_actor "$logs/kube-controller-manager.json")
mark_phase bootstrap
deadline=$(( $(date +%s) + 300 ))
while :; do
  snapshot_state
  if checkpoint bootstrap 3 bootstrap; then break; fi
  [ "$(date +%s)" -lt "$deadline" ]; sleep 2
done
operator_pod_uid=$(jq -r '.items[0].metadata.uid' "$logs/functional-operator-current-pods.json")
operator_deployment_uid=$(jq -r '.metadata.uid' "$logs/functional-operator-current-deployment.json")
operator_containers=$(managed_functional_operator_container_identity "$logs/functional-operator-current-pods.json")
deployment_uid=$(jq -r '.items[0].metadata.uid' "$prefix-deployment.json")
deployment_name=$(jq -r '.items[0].metadata.name' "$prefix-deployment.json")
managed_functional_operator_running current "$operator_pod_uid" "$operator_deployment_uid" "$operator_containers"
row=0
post create execute '{"request_id":"autoscale-create","sql":"CREATE TABLE autoscale (id INTEGER PRIMARY KEY,value TEXT)"}'
managed_initial_ack_oracle "$logs/create.json" create_ack
commit_readback bootstrap
autoscale_start_watch
# One-step HPA rate limiting keeps each intermediate roster observable; Rhiza still certifies every step.
jq -n '{scaleUp:{stabilizationWindowSeconds:0,policies:[{type:"Pods",value:1,periodSeconds:60}]},scaleDown:{stabilizationWindowSeconds:0,policies:[{type:"Pods",value:1,periodSeconds:60}]}}' > "$logs/behavior.json"
for controller in hpa keda; do
  mark_phase "$controller-metrics"
  snapshot_state
  capture_metrics
  if [ "$controller" = hpa ]; then
    owner='' hpa_name=direct-memory
    jq -n --arg high "$high" --slurpfile behavior "$logs/behavior.json" '{apiVersion:"autoscaling/v2",kind:"HorizontalPodAutoscaler",metadata:{name:"direct-memory"},spec:{scaleTargetRef:{apiVersion:"rhiza.mrchypark.dev/v1alpha2",kind:"RhizaCluster",name:"sql"},minReplicas:3,maxReplicas:5,behavior:$behavior[0],metrics:[{type:"Resource",resource:{name:"memory",target:{type:"AverageValue",averageValue:$high}}}]}}' > "$logs/hpa-request.json"
    k -n "$namespace" create -f "$logs/hpa-request.json" -o json > "$logs/hpa-created.json"
    hpa_uid=$(jq -r '.metadata.uid' "$logs/hpa-created.json")
    created_at=$(jq -r '.metadata.creationTimestamp' "$logs/hpa-created.json")
  else
    jq -n --arg high "$high" --slurpfile behavior "$logs/behavior.json" '{apiVersion:"keda.sh/v1alpha1",kind:"ScaledObject",metadata:{name:"keda-memory"},spec:{scaleTargetRef:{apiVersion:"rhiza.mrchypark.dev/v1alpha2",kind:"RhizaCluster",name:"sql"},minReplicaCount:3,maxReplicaCount:5,pollingInterval:5,advanced:{horizontalPodAutoscalerConfig:{name:"keda-memory",behavior:$behavior[0]}},triggers:[{type:"memory",metricType:"AverageValue",metadata:{value:$high}}]}}' > "$logs/keda-request.json"
    k -n "$namespace" create -f "$logs/keda-request.json" -o json > "$logs/keda-created.json"
    owner=$(jq -r '.metadata.uid' "$logs/keda-created.json") hpa_name=keda-memory
    deadline=$(( $(date +%s) + 120 ))
    until k -n "$namespace" get hpa "$hpa_name" -o json > "$logs/keda-hpa-created.json" 2> "$logs/keda-hpa-created.stderr"; do
      [ "$(date +%s)" -lt "$deadline" ]; sleep 2
    done
    hpa_uid=$(jq -r '.metadata.uid' "$logs/keda-hpa-created.json")
    created_at=$(jq -r '.metadata.creationTimestamp' "$logs/keda-hpa-created.json")
    [ "$hpa_uid" != "$direct_hpa_uid" ]
  fi
  mark_phase "$controller-initial-3"
  deadline=$(( $(date +%s) + 180 ))
  while :; do
    snapshot_state
    k -n "$namespace" get hpa "$hpa_name" -o json > "$logs/$phase-hpa.json"
    if autoscale_hpa_oracle "$logs/$phase-hpa.json" 3 "$owner" && scaledobject_ready; then break; fi
    [ "$(date +%s)" -lt "$deadline" ]; sleep 2
  done
  commit_readback "$phase"
  mark_phase "$controller-up-5"
  up_at=$(date -u +%FT%TZ)
  if [ "$controller" = hpa ]; then threshold_patch hpa "$hpa_name" /spec/metrics/0/resource/target/averageValue "$low"; else threshold_patch scaledobject keda-memory /spec/triggers/0/metadata/value "$low"; fi
  wait_phase 5 "$controller-up-5" add
  mark_phase "$controller-down-3"
  down_at=$(date -u +%FT%TZ)
  if [ "$controller" = hpa ]; then threshold_patch hpa "$hpa_name" /spec/metrics/0/resource/target/averageValue "$high"; else threshold_patch scaledobject keda-memory /spec/triggers/0/metadata/value "$high"; fi
  wait_phase 3 "$controller-down-3" leave
  mark_phase "$controller-remove"
  if [ "$controller" = hpa ]; then
    direct_hpa_uid=$hpa_uid
    k -n "$namespace" delete hpa "$hpa_name" --wait=true --timeout=60s > "$logs/hpa-delete.txt"
  else
    k -n "$namespace" delete scaledobject keda-memory --wait=true --timeout=60s > "$logs/keda-delete.txt"
    k -n "$namespace" wait --for=delete "hpa/$hpa_name" --timeout=60s > "$logs/keda-hpa-delete.txt"
  fi
  k -n "$namespace" get hpa -o json > "$logs/$controller-hpas-after-delete.json"
  jq -e '.items==[]' "$logs/$controller-hpas-after-delete.json" >/dev/null
  jq -cn --arg controller "$controller" --arg uid "$hpa_uid" --arg name "$hpa_name" --arg owner "$owner" --arg created "$created_at" --arg deleted "$(date -u +%FT%TZ)" --arg upAt "$up_at" --arg downAt "$down_at" \
    --slurpfile initial "$logs/$controller-initial-3-hpa.json" --slurpfile up "$logs/$controller-up-5-hpa.json" --slurpfile down "$logs/$controller-down-3-hpa.json" --slurpfile events "$logs/$controller-down-3-events.json" \
    '{controller:$controller,hpaUID:$uid,hpaName:$name,ownerUID:$owner,createdAt:$created,deletedAt:$deleted,upAt:$upAt,downAt:$downAt,initial:$initial[0],up:$up[0],down:$down[0],events:$events[0].items}' >> "$logs/hpa-windows.jsonl"
done
autoscale_stop_watch
managed_functional_replica_progress_oracle "$functional_replica_watch_log" "$logs/progress.json" '3 4 5 4 3 4 5 4 3'
mark_phase audit
# The API audit backend batches appends; wait for its final successful scale write, not another scenario attempt.
deadline=$(( $(date +%s) + 15 ))
until jq -s -e 'map(select(.stage=="ResponseComplete" and .responseStatus.code>=200 and .responseStatus.code<300)) | ([.[]|select(.objectRef.resource=="deployments" and .objectRef.subresource=="scale")]|length>=8) and ([.[]|select(.objectRef.resource=="horizontalpodautoscalers" and .verb=="delete")]|length==2)' "$logs/audit/audit.log" >/dev/null; do
  [ "$(date +%s)" -lt "$deadline" ]; sleep 1
done
cp "$logs/audit/audit.log" "$logs/audit-final.jsonl"
scale_audit_oracle "$logs/audit-final.jsonl" "$uid" "$deployment_uid" "$hpa_actor" "$deployment_name" "$logs/hpa-windows.jsonl" > "$logs/scale-writers.json"
mark_phase final-readback
autoscale_expected_rows "$logs/committed-rows.jsonl" > "$logs/final-expected-rows.json"
post final-all-rows query '{"sql":"SELECT id,value FROM autoscale ORDER BY id","consistency":"linearizable"}'
autoscale_final_rows_oracle "$logs/final-all-rows.json" "$logs/final-expected-rows.json"
[ "$(git rev-parse HEAD)" = "$head" ] && [ -z "$(git status --porcelain)" ]
mark_phase complete
printf 'PASS: actual HPA and KEDA each certified 3->4->5->4->3 via RhizaCluster /scale; actual memory metrics; exact intermediate/end rosters and ACK/readback; scoped scale-writer audit; final linearizable exact eleven-row preservation. Threshold control-path test only, not load/performance qualification.\n' > "$logs/qualification.txt"
