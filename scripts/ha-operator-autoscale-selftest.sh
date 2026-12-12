#!/bin/sh
# shellcheck disable=SC2154,SC2034,SC2329,SC1091
# Sourced by the driver in --self-test; no cluster/network execution.
# Called below only in the parent fixture, not the isolated diagnostic child.
autoscale_policy_window_selftest() {
# Actual failed run: up at 09:50:39, reverse at 09:51:09. A 60-second
# policy has not expired at reversal even though the five-voter oracle passed.
jq -n '{status:{lastScaleTime:"2026-12-12T09:50:39Z"},spec:{behavior:{scaleUp:{policies:[{type:"Pods",value:1,periodSeconds:60}]},scaleDown:{policies:[{type:"Pods",value:1,periodSeconds:60}]}}}}' > "$scratch/policy-window"
policy_last=$(jq -nr '"2026-12-12T09:50:39Z"|fromdateiso8601')
[ "$(autoscale_policy_window_remaining "$scratch/policy-window" "$((policy_last+30))")" = 31 ]
[ "$(autoscale_policy_window_remaining "$scratch/policy-window" "$((policy_last+60))")" = 1 ]
[ "$(autoscale_policy_window_remaining "$scratch/policy-window" "$((policy_last+61))")" = 0 ]
[ "$(autoscale_policy_window_remaining "$scratch/policy-window" "$((policy_last+120))")" = 0 ]
for filter in 'del(.status.lastScaleTime)' '.status.lastScaleTime="invalid"' '.spec.behavior.scaleDown.policies[0].periodSeconds=0' '.spec.behavior.scaleDown.policies[0].value=2'; do
  jq "$filter" "$scratch/policy-window" > "$scratch/bad-policy-window"
  if autoscale_policy_window_remaining "$scratch/bad-policy-window" "$((policy_last+61))" >/dev/null 2>&1; then echo "accepted invalid policy window: $filter" >&2; exit 1; fi
done
if autoscale_policy_window_remaining "$scratch/policy-window" "$((policy_last-1))" >/dev/null 2>&1; then echo 'accepted future scale timestamp' >&2; exit 1; fi
}
for fixture_source in scripts/test-operator-autoscale.sh scripts/ha-operator-autoscale-phases.sh; do
  grep -F 'Retained-bootstrap-client canary only; no arbitrary client-loss or continuous Service availability qualification.' "$fixture_source" >/dev/null
done
autoscale_prepare_audit_log
audit_file="$logs/audit/audit.log"
[ -f "$audit_file" ] && [ -r "$audit_file" ] && [ -w "$audit_file" ]
[ "$(find "$logs/audit" -name audit.log -user "$(id -u)")" = "$audit_file" ]
[ "$(find "$logs/audit" -name audit.log -perm 0600)" = "$audit_file" ]
# Opening an existing file with a restrictive writer umask must retain runner access.
(umask 077; printf '%s\n' '{"stage":"ResponseComplete"}' >> "$audit_file")
[ "$(cat "$audit_file")" = '{"stage":"ResponseComplete"}' ]
[ "$(find "$logs/audit" -name audit.log -user "$(id -u)")" = "$audit_file" ]
awk '/^autoscale_prepare_audit_log$/{prepare=NR} /^kind create cluster /{create=NR;exit} END{exit !(prepare>0 && prepare<create)}' scripts/test-operator-autoscale.sh
rm -f "$audit_file"
rmdir "$logs/audit"

autoscale_capture_fixture_setup() {
for flag in true false separated separated-false missing duplicate malformed; do
  jq -n --arg flag "$flag" '{items:[{spec:{containers:[{name:"kube-controller-manager",command:
    (if $flag=="true" then ["kube-controller-manager","--use-service-account-credentials=true"]
     elif $flag=="false" then ["kube-controller-manager","--use-service-account-credentials=false"]
     elif $flag=="separated" then ["kube-controller-manager","--use-service-account-credentials","true"]
     elif $flag=="separated-false" then ["kube-controller-manager","--use-service-account-credentials","false"]
     elif $flag=="malformed" then ["kube-controller-manager","--use-service-account-credentials=TRUE"]
     elif $flag=="duplicate" then ["kube-controller-manager","--use-service-account-credentials=true","--use-service-account-credentials=false"]
     else ["kube-controller-manager"] end)}]}}]}' > "$scratch/kcm"
  if kcm_hpa_actor "$scratch/kcm" > "$scratch/actor" 2>/dev/null; then
    [ "$flag" = true ] && [ "$(cat "$scratch/actor")" = system:serviceaccount:kube-system:horizontal-pod-autoscaler ]
  else [ "$flag" != true ]; fi
done
private=$scratch nonce=abcdef012345 bucket=autoscale-abcdef012345 storage_port=12345 uid=test-cluster namespace=rhiza context=kind-rhiza-autoscale-fixture
sleep 30 &
storage_forward_pid=$!
register_owned_pid "$storage_forward_pid" sleep
printf 'test-only-config\n' > "$private/s3.curl"
fixture_prefix="cluster/clusters/$(printf '%s' "$uid" | od -An -tx1 | tr -d ' \n')/generations/0/assignments/aa/rhiza-c-$(printf '%064d' 0)"
jq -n --arg prefix "$fixture_prefix" --arg uid "$uid" '{metadata:{uid:$uid},status:{repair:{preparedHandoff:{sourcePrefix:$prefix}}}}' > "$logs/snapshot-99999-cr.json"
jq -n --arg uid "$uid" --arg ns "$namespace" '{items:[{metadata:{name:"learner-pod",uid:"owned-pod",namespace:$ns,labels:{"rhiza.mrchypark.dev/cluster-uid":$uid}},spec:{containers:[{name:"sql"}]},status:{containerStatuses:[{name:"sql",ready:false,restartCount:1}]}}]}' > "$logs/snapshot-99999-pods.json"
}
kubectl() {
  [ "$fixture_mode" != delayed-kubectl ] || autoscale_capture_fixture_delay
  [ "$1 $2 $3 $4" = "--kubeconfig $private/kubeconfig --context $context" ] || return 99
  case "$5" in --request-timeout=[123]s) ;; *) return 99 ;; esac
  if [ "$6 $7 $8 $9 ${11-} ${12-}" = "-n $namespace get pod -o json" ]; then
    if [ "$fixture_mode" = uid-drift ] && [ -e "$logs/failure-capture/log-requested" ]; then
      jq -e --arg pod "${10}" '.items[]|select(.metadata.name==$pod)|.metadata.uid="replacement-uid"' "$logs/snapshot-99999-pods.json"
      return
    fi
    jq -e --arg pod "${10}" '.items[]|select(.metadata.name==$pod)' "$logs/snapshot-99999-pods.json"
    return
  fi
  [ "$6 $7 $8" = "-n $namespace logs" ] || return 99
  jq -e --arg pod "$9" 'any(.items[];.metadata.name==$pod)' "$logs/snapshot-99999-pods.json" >/dev/null || return 99
  [ "${10} ${11} ${12} ${13}" = '-c sql --tail=200 --limit-bytes=65536' ] || return 99
  case "$#:${14-}" in 13:|14:--previous) ;; *) return 99 ;; esac
  if [ "$fixture_mode" = uid-drift ]; then : > "$logs/failure-capture/log-requested"; fi
  if [ "$fixture_mode" = leave-no-handoff ] && [ "${14-}" = --previous ]; then return 1; fi
  [ "$fixture_mode" != log-fail ] || return 42
  printf 'bounded SQL diagnostic\n'
  [ "$fixture_mode" != interrupted-logs ] || autoscale_capture_fixture_delay
}
curl() {
  fixture_output='' fixture_url='' fixture_headers=''
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --output) fixture_output=$2; shift 2 ;;
      --dump-header) fixture_headers=$2; shift 2 ;;
      --config) [ "$2" = "$private/s3.curl" ] || return 99; shift 2 ;;
      --max-time) [ "$2" -ge 1 ] && [ "$2" -le 5 ] || return 99; shift 2 ;;
      --max-filesize) fixture_limit=$2; [ "$2" -gt 0 ] && [ "$2" -le 2097152 ] || return 99; shift 2 ;;
      --noproxy|--write-out) shift 2 ;;
      -q|--silent|--show-error) shift ;;
      http://127.0.0.1:12345/autoscale-abcdef012345/*) fixture_url=$1; shift ;;
      *) return 99 ;;
    esac
  done
  fixture_calls=$((fixture_calls+1))
  if [ "$fixture_mode" = fetch-fail ]; then printf 'omit-error-body\n' > "$fixture_output"; return 42; fi
  printf 'HTTP/1.1 200 OK\n' > "$fixture_headers"
  if [ "$fixture_mode" = http-fail ]; then printf 'omit-error-body\n' > "$fixture_output"; printf '403'; return 0; fi
  case "$fixture_url" in
    *'?list-type=2&max-keys=128&prefix='*)
      fixture_key_prefix=$fixture_prefix fixture_size=10
      [ "$fixture_mode" != wrong-prefix ] || fixture_key_prefix=outside
      [ "$fixture_mode" != oversized ] || fixture_size=2097153
      printf '<ListBucketResult><IsTruncated>false</IsTruncated>' > "$fixture_output"
      for fixture_suffix in checkpoint/CURRENT "checkpoint/roots/00000000000000000023_$(printf '%064d' 0).json" archive/head.bin "archive/blocks/$(printf '%064d' 0)_00000000000000000001.bin"; do
        printf '<Contents><Key>%s/%s</Key><Size>%s</Size><ETag>test</ETag></Contents>' "$fixture_key_prefix" "$fixture_suffix" "$fixture_size" >> "$fixture_output"
      done
      if [ "$fixture_mode" = budget-overrun ]; then
        for fixture_n in 2 3 4 5 6 7; do
          printf '<Contents><Key>%s/archive/blocks/%064d_%020d.bin</Key><Size>10</Size></Contents>' "$fixture_key_prefix" 0 "$fixture_n" >> "$fixture_output"
        done
      fi
      printf '</ListBucketResult>' >> "$fixture_output" ;;
    *)
      case "$fixture_url" in *"/$fixture_prefix/"*) ;; *) return 99 ;; esac
      case "$fixture_mode" in
        body-overrun) dd if=/dev/zero of="$fixture_output" bs=2097153 count=1 2>/dev/null ;;
        budget-overrun)
          printf '%s\n' "$fixture_limit" >> "$logs/failure-capture/request-limits"
          if [ "$fixture_limit" -eq 2097152 ]; then fixture_bytes=2097151; else fixture_bytes=$((fixture_limit+1)); fi
          dd if=/dev/zero of="$fixture_output" bs="$fixture_bytes" count=1 2>/dev/null ;;
        *) printf 'test-body\n' > "$fixture_output" ;;
      esac ;;
  esac
  printf '200'
}
yq() {
  [ "$fixture_mode" != delayed-xml ] || autoscale_capture_fixture_delay
  command yq "$@"
}
autoscale_capture_fixture_delay() {
  sleep 30 &
  fixture_sleep=$!
  printf '%s\n' "$fixture_sleep" > "$logs/failure-capture/delayed.pid"
  wait "$fixture_sleep"
}
if [ "${1-}" = --failure-capture-self-test ]; then fixture_calls=0; return 0; fi
autoscale_policy_window_selftest
autoscale_capture_fixture_setup
export fixture_mode fixture_prefix
for fixture_mode in success leave-no-handoff uid-drift interrupted-logs fetch-fail http-fail wrong-prefix oversized body-overrun budget-overrun log-fail delayed-kubectl delayed-xml; do
  fixture_calls=0
  fixture_budget=45
  case "$fixture_mode" in delayed-*|interrupted-logs) fixture_budget=1 ;; esac
  fixture_start=$(date +%s)
  if [ "$fixture_mode" = leave-no-handoff ]; then
    jq -n --arg uid "$uid" '{metadata:{uid:$uid},status:{appliedVoterCount:5,replicas:4,repair:{state:"Closed",plan:{sequence:"leave",expectedConfigID:3}}}}' > "$logs/snapshot-99999-cr.json"
    jq -n --arg uid "$uid" --arg ns "$namespace" '{items:[range(1;5)|{metadata:{name:("owned-pod-"+tostring),uid:("pod-uid-"+tostring),namespace:$ns,labels:{"rhiza.mrchypark.dev/cluster-uid":$uid}},spec:{containers:[{name:"sql"}]},status:{containerStatuses:[{name:"sql",ready:true,restartCount:0}]}}]}' > "$logs/snapshot-99999-pods.json"
  else
    jq -n --arg prefix "$fixture_prefix" --arg uid "$uid" '{metadata:{uid:$uid},status:{repair:{preparedHandoff:{sourcePrefix:$prefix}}}}' > "$logs/snapshot-99999-cr.json"
    jq -n --arg uid "$uid" --arg ns "$namespace" '{items:[{metadata:{name:"learner-pod",uid:"owned-pod",namespace:$ns,labels:{"rhiza.mrchypark.dev/cluster-uid":$uid}},spec:{containers:[{name:"sql"}]},status:{containerStatuses:[{name:"sql",ready:false,restartCount:1}]}}]}' > "$logs/snapshot-99999-pods.json"
  fi
  if autoscale_failure_capture 7 --failure-capture-self-test "$fixture_budget" > "$scratch/diagnostic.stdout" 2> "$scratch/diagnostic.stderr"; then fixture_exit=0; else fixture_exit=$?; fi
  case "$fixture_mode" in
    success)
      if [ "$fixture_exit" != 0 ]; then cat "$scratch/diagnostic.stderr" >&2; echo "successful diagnostic fixture failed: $fixture_exit" >&2; exit 1; fi
      [ "$(wc -l < "$logs/failure-capture/index.tsv" | tr -d ' ')" = 4 ]
      grep -Fx 'bounded SQL diagnostic' "$logs/failure-capture/learner-pod-sql-current.log" >/dev/null; grep -Fx 'bounded SQL diagnostic' "$logs/failure-capture/learner-pod-sql-previous.log" >/dev/null ;;
    leave-no-handoff)
      [ "$fixture_exit" = 0 ]
      [ "$(wc -l < "$logs/failure-capture/pod-targets.tsv" | tr -d ' ')" = 4 ]
      [ "$(grep -c 'SKIP_previous_unavailable_restart_zero' "$logs/failure-capture/pod-logs-status.tsv")" = 4 ]
      for fixture_pod in 1 2 3 4; do
        grep -Fx 'bounded SQL diagnostic' "$logs/failure-capture/owned-pod-$fixture_pod-sql-current.log" >/dev/null
        [ "$(cat "$logs/failure-capture/owned-pod-$fixture_pod-sql-previous.exit")" = 1 ]
      done
      grep -F 'SKIP: no preparedHandoff sourcePrefix' "$logs/failure-capture/archive-status.txt" >/dev/null
      grep -Fx stage=scope_unavailable "$logs/failure-capture/archive-result.txt" >/dev/null
      [ ! -e "$logs/failure-capture/list.time" ] && [ ! -e "$logs/failure-capture/index.tsv" ] ;;
    fetch-fail) [ "$fixture_exit" = 42 ] ;;
    uid-drift)
      [ "$fixture_exit" = 1 ]
      [ ! -e "$logs/failure-capture/learner-pod-sql-current.log" ]
      [ ! -e "$logs/failure-capture/learner-pod-sql-previous.log" ]
      grep -F INVALID "$logs/failure-capture/learner-pod-logs-invalid.txt" >/dev/null
      grep -F INVALID_identity_after_logs "$logs/failure-capture/pod-logs-status.tsv" >/dev/null
      [ "$(cat "$logs/failure-capture/learner-pod-sql-current.exit")" = 0 ] ;;
    delayed-*|interrupted-logs)
      [ "$fixture_exit" = 124 ]; [ "$(( $(date +%s)-fixture_start ))" -le 5 ]
      ! kill -0 "$(cat "$logs/failure-capture/delayed.pid")" 2>/dev/null
      kill -0 "$storage_forward_pid"
      if [ "$fixture_mode" = interrupted-logs ]; then
        [ ! -e "$logs/failure-capture/learner-pod-sql-current.log" ]
        [ ! -e "$logs/failure-capture/learner-pod-sql-previous.log" ]
      fi ;;
    *) [ "$fixture_exit" = 1 ] ;;
  esac
  case "$fixture_mode" in fetch-fail|http-fail) [ ! -e "$logs/failure-capture/list.body" ] ;; esac
  case "$fixture_mode" in
    body-overrun) [ "$(find "$logs/failure-capture" -name '*.body' | wc -l | tr -d ' ')" = 1 ] ;;
    budget-overrun)
      [ "$(tail -n 1 "$logs/failure-capture/request-limits")" = 8 ]
      [ "$(wc -l < "$logs/failure-capture/index.tsv" | tr -d ' ')" = 8 ]
      [ "$(find "$logs/failure-capture" -name '*.body' ! -name list.body -exec wc -c {} \; | awk '{sum+=$1} END{print sum}')" = 16777208 ] ;;
  esac
  grep -Fx original_exit=7 "$logs/failure-capture/result.txt" >/dev/null
  [ ! -e "$private/autoscale-log-current.pending" ]
  [ ! -e "$private/autoscale-log-previous.pending" ]
  grep -Fx "diagnostic_exit=$fixture_exit" "$logs/failure-capture/result.txt" >/dev/null
  [ "$(cleanup_result 7 "$fixture_exit")" = 7 ]
  printf 'capture_fixture=%s diagnostic_exit=%s original_exit=7 elapsed_seconds=%s\n' "$fixture_mode" "$fixture_exit" "$(( $(date +%s)-fixture_start ))"
  rm -f "$logs/failure-capture"/*
  rmdir "$logs/failure-capture"
done
stop_owned_pid "$storage_forward_pid"
fixture_mode=success
if autoscale_failure_capture 7 --failure-capture-self-test > "$scratch/diagnostic.stdout" 2> "$scratch/diagnostic.stderr"; then exit 1; else [ "$?" = 2 ]; fi
[ ! -e "$logs/failure-capture/list.time" ]
grep -Fx 'pod_logs_exit=0' "$logs/failure-capture/stages.txt" >/dev/null
grep -Fx 'archive_exit=2' "$logs/failure-capture/stages.txt" >/dev/null
grep -Fx 'stage=storage_auth' "$logs/failure-capture/archive-result.txt" >/dev/null
rm -f "$logs/failure-capture"/*
rmdir "$logs/failure-capture"
unset fixture_mode fixture_prefix
diag_deadline=0 fixture_calls=0
if autoscale_diagnostic_get scope "$scratch/expired-diagnostic" 1024; then exit 1; else [ "$?" = 124 ]; fi
[ "$fixture_calls" = 0 ]
awk '/^cleanup\(\)/{active=1} active&&/if autoscale_failure_capture/{capture=NR} active&&/autoscale_stop_watch/{stop=NR;exit} END{exit !(capture>0 && capture<stop)}' scripts/test-operator-autoscale.sh
jq -cn '
  def event($r;$uid;$name;$rv;$previous;$n;$time;$sub;$actor;$verb):
    {auditID:($r+$rv),stage:"ResponseComplete",requestReceivedTimestamp:$time,responseStatus:{code:200},
     objectRef:{namespace:"rhiza",resource:$r,subresource:$sub,name:$name},verb:$verb,
     user:{username:$actor},userAgent:"kube-controller-manager/v1.35.8",
     requestObject:{metadata:{uid:$uid,resourceVersion:$previous},spec:{replicas:$n}},
     responseObject:{metadata:{uid:$uid,resourceVersion:$rv},spec:{replicas:$n}}};
  event("rhizaclusters";"cr";"sql";"1";null;3;"2026-12-05T00:00:00Z";"";"admin";"create"),
  event("deployments";"deploy";"workload";"2";null;3;"2026-12-05T00:00:00Z";"";"operator";"create"),
  range(0;8) as $i | [4,5,4,3,4,5,4,3][$i] as $n |
  ((if $i<4 then "2026-12-05T00:01:" else "2026-12-05T00:03:" end)+(["10","20","40","50"][$i%4])+"Z") as $time |
  event("rhizaclusters";"cr";"sql";(($i+2)|tostring);(($i+1)|tostring);$n;$time;"scale";"system:kube-controller-manager";"update"),
  event("deployments";"deploy";"workload";(($i+3)|tostring);(($i+2)|tostring);$n;$time;"scale";"system:serviceaccount:rhiza:rhiza-operator";"update")' > "$scratch/audit"
jq -cn '["hpa","keda"]|to_entries[]|.key as $i|.value as $c|
  def hpa($n): {metadata:{uid:$c,name:$c,ownerReferences:(if $c=="keda" then [{uid:"scaled",controller:true}] else [] end)},spec:{scaleTargetRef:{apiVersion:"rhiza.mrchypark.dev/v1alpha2",kind:"RhizaCluster",name:"sql"}},status:{desiredReplicas:$n}};
  {controller:$c,hpaUID:$c,hpaName:$c,ownerUID:(if $c=="keda" then "scaled" else "" end),
   createdAt:(if $i==0 then "2026-12-05T00:01:00Z" else "2026-12-05T00:03:00Z" end),
   upAt:(if $i==0 then "2026-12-05T00:01:05Z" else "2026-12-05T00:03:05Z" end),
   downAt:(if $i==0 then "2026-12-05T00:01:30Z" else "2026-12-05T00:03:30Z" end),
   deletedAt:(if $i==0 then "2026-12-05T00:02:00Z" else "2026-12-05T00:04:00Z" end),
   initial:hpa(3),up:hpa(5),down:hpa(3),events:[[3,5][]|{involvedObject:{uid:$c},reason:"SuccessfulRescale",message:("New size: "+(tostring)+";")}]}' > "$scratch/windows"
jq -cn --slurpfile windows "$scratch/windows" '$windows[] as $w|["create","delete"][] as $verb|
  {stage:"ResponseComplete",responseStatus:{code:200},verb:$verb,objectRef:{namespace:"rhiza",resource:"horizontalpodautoscalers",name:$w.hpaName},
   requestReceivedTimestamp:(if $verb=="create" then $w.createdAt else $w.deletedAt end),responseObject:$w.initial}' >> "$scratch/audit"
scale_audit_oracle "$scratch/audit" cr deploy system:kube-controller-manager workload "$scratch/windows" > "$scratch/report"
for batch in down both; do
  jq -c --arg batch "$batch" '
    if .objectRef.resource=="rhizaclusters" and .objectRef.subresource=="scale" then
      .responseObject.metadata.resourceVersion as $rv |
      if $rv=="4" or $rv=="8" or ($batch=="both" and ($rv=="2" or $rv=="6")) then empty
      elif $rv=="5" then .requestObject.metadata.resourceVersion="3"
      elif $rv=="9" then .requestObject.metadata.resourceVersion="7"
      elif $batch=="both" and $rv=="3" then .requestObject.metadata.resourceVersion="1"
      elif $batch=="both" and $rv=="7" then .requestObject.metadata.resourceVersion="5"
      else . end
    else . end' "$scratch/audit" > "$scratch/batch-audit"
  scale_audit_oracle "$scratch/batch-audit" cr deploy system:kube-controller-manager workload "$scratch/windows" >/dev/null
done
jq -c 'if .objectRef.resource=="rhizaclusters" and .objectRef.subresource=="scale" then .user.username="system:serviceaccount:kube-system:horizontal-pod-autoscaler" else . end' "$scratch/audit" > "$scratch/sa-audit"
scale_audit_oracle "$scratch/sa-audit" cr deploy system:serviceaccount:kube-system:horizontal-pod-autoscaler workload "$scratch/windows" >/dev/null
jq -sc '. + [(.[0]|.verb="patch"|.auditID="root-metadata"|.requestReceivedTimestamp="2026-12-05T00:04:10Z"|.requestObject=[{op:"add",path:"/metadata/labels/test",value:"ok"}]|.responseObject.metadata.resourceVersion="20")]|.[]' "$scratch/audit" > "$scratch/metadata-audit"
scale_audit_oracle "$scratch/metadata-audit" cr deploy system:kube-controller-manager workload "$scratch/windows" >/dev/null
for mutation in manual-cr manual-deployment wrong-actor wrong-rv outside-phase early-down-four missing-four wrong-end-goal; do
  jq -c --arg m "$mutation" '
    if $m=="missing-four" and .objectRef.resource=="deployments" and .objectRef.subresource=="scale" and .responseObject.spec.replicas==4 then empty
    elif $m=="wrong-end-goal" and .objectRef.resource=="rhizaclusters" and .objectRef.subresource=="scale" and .responseObject.spec.replicas==5 then .requestObject.spec.replicas=4 | .responseObject.spec.replicas=4
    elif $m=="early-down-four" and .objectRef.resource=="rhizaclusters" and .responseObject.metadata.resourceVersion=="4" then .requestReceivedTimestamp="2026-12-05T00:01:15Z"
    elif .verb=="update" and .responseObject.spec.replicas==5 then
      if ($m=="manual-cr" and .objectRef.resource=="rhizaclusters") or ($m=="manual-deployment" and .objectRef.resource=="deployments") then .objectRef.subresource="" | .verb="patch" | .user.username="admin"
      elif $m=="wrong-actor" then .user.username="admin"
      elif $m=="wrong-rv" then .requestObject.metadata.resourceVersion="999"
      elif $m=="outside-phase" then .requestReceivedTimestamp="2026-12-05T00:09:00Z"
      else . end
    else . end' "$scratch/audit" > "$scratch/bad"
  if scale_audit_oracle "$scratch/bad" cr deploy system:kube-controller-manager workload "$scratch/windows" >/dev/null 2>&1; then echo "accepted invalid audit: $mutation" >&2; exit 1; fi
done
for mutation in same-uid wrong-owner wrong-goal missing-event; do
  jq -c --arg m "$mutation" 'if .controller=="keda" then
    if $m=="same-uid" then .hpaUID="hpa"
    elif $m=="wrong-owner" then .ownerUID="other"
    elif $m=="wrong-goal" then .up.status.desiredReplicas=4
    else .events=[] end else . end' "$scratch/windows" > "$scratch/bad"
  if scale_audit_oracle "$scratch/audit" cr deploy system:kube-controller-manager workload "$scratch/bad" >/dev/null 2>&1; then echo "accepted invalid HPA window: $mutation" >&2; exit 1; fi
done
load_scale_oracles() { . scripts/ha-managed-scale-qualification.sh; }
load_scale_oracles
for observed in 00062 00063; do
  jq -c --arg source "snapshot-$observed" 'select(.source==$source)' scripts/fixtures/autoscale-intermediate-2061d963.jsonl > "$scratch/observed"
  prefix="$scratch/intermediate"
  for resource in cr deployment pods endpoints hpa; do jq ".$resource" "$scratch/observed" > "$prefix-$resource.json"; done
  fixture_uid=$(jq -r '.cr.metadata.uid' "$scratch/observed")
  fixture_dep=$(jq -r '.deployment.items[0].metadata.uid' "$scratch/observed")
  fixture_hpa=$(jq -r '.hpa.items[0].metadata.uid' "$scratch/observed")
  autoscale_intermediate_oracle "$prefix" 3 leave "$scratch/intermediate-result" "$fixture_uid" "$fixture_dep" "$fixture_hpa" ''
  jq -e '.finalGoal==3 and .desiredReplicas==3 and .target==4 and .completionConfigID==4 and (.certifiedRoster|length)==4' "$scratch/intermediate-result" >/dev/null
done
jq -c 'select(.source=="snapshot-00064")' scripts/fixtures/autoscale-intermediate-2061d963.jsonl > "$scratch/inflight"
for resource in cr deployment pods endpoints hpa; do jq ".$resource" "$scratch/inflight" > "$prefix-$resource.json"; done
if autoscale_intermediate_oracle "$prefix" 3 leave "$scratch/intermediate-result" "$fixture_uid" "$fixture_dep" "$fixture_hpa" '' >/dev/null 2>&1; then echo 'accepted in-flight non-four snapshot 64' >&2; exit 1; fi
for filter in '.cr.status.appliedVoterCount=5' '.cr.status.replicas=3' '.cr.status.repair.completion.configID=9' '.cr.status.repair.completion.finalVoterIDs[0]="wrong-node"' '.cr.spec.replicas=5' '.pods.items[0].metadata.uid="wrong-pod"' '.deployment.items[0].spec.replicas=3' '.endpoints.subsets[0].addresses|=.[1:]' '.hpa.items[0].status.desiredReplicas=4' '.cr.metadata.uid="other-cluster"'; do
  jq "$filter" "$scratch/observed" > "$scratch/bad-observed"
  for resource in cr deployment pods endpoints hpa; do jq ".$resource" "$scratch/bad-observed" > "$prefix-$resource.json"; done
  if autoscale_intermediate_oracle "$prefix" 3 leave "$scratch/intermediate-result" "$fixture_uid" "$fixture_dep" "$fixture_hpa" '' >/dev/null 2>&1; then echo "accepted mismatched intermediate: $filter" >&2; exit 1; fi
done
for resource in cr deployment pods endpoints hpa; do jq ".$resource" "$scratch/observed" > "$prefix-$resource.json"; done
if autoscale_intermediate_oracle "$prefix" 5 leave "$scratch/intermediate-result" "$fixture_uid" "$fixture_dep" "$fixture_hpa" '' >/dev/null 2>&1; then exit 1; fi
if autoscale_intermediate_oracle "$prefix" 3 add "$scratch/intermediate-result" "$fixture_uid" "$fixture_dep" "$fixture_hpa" '' >/dev/null 2>&1; then exit 1; fi
sleep 30 &
test_pid=$!
register_owned_pid "$test_pid" sleep
cp "$logs/process-$test_pid.identity" "$scratch/saved-identity"
printf 'wrong identity\n' > "$logs/process-$test_pid.identity"
if stop_owned_pid "$test_pid" >/dev/null 2>&1; then echo 'stopped mismatched process identity' >&2; exit 1; fi
kill -0 "$test_pid"
cp "$scratch/saved-identity" "$logs/process-$test_pid.identity"
stop_owned_pid "$test_pid"
if kill -0 "$test_pid" 2>/dev/null; then exit 1; fi

phase=scrape-gate prefix="$scratch/scrape" namespace=test
cp "$scratch/pods" "$prefix-pods.json"
cp scripts/fixtures/autoscale-first-scrape.json "$scratch/missing-metrics"
metrics_test_calls=0
k() {
  metrics_test_calls=$((metrics_test_calls+1))
  if [ "$metrics_test_calls" = 1 ]; then cat "$scratch/missing-metrics"; else cat "$scratch/metrics"; fi
}
capture_metrics
[ "$metrics_test_calls" = 2 ]
cmp "$scratch/missing-metrics" "$logs/$phase-metrics-1.json"
cmp "$scratch/metrics" "$logs/$phase-metrics.json"
[ "$low" = 104857 ] && [ "$high" = 10485760 ]
k() { return 42; }
phase=api-error
if capture_metrics; then exit 1; else [ "$?" = 42 ]; fi
[ "$(cat "$logs/$phase-metrics-1.json.exit")" = 42 ]
k() { printf '%s\n' '{"items":null}'; }
phase=invalid-metrics
if capture_metrics 2>/dev/null; then exit 1; else [ "$?" = 5 ]; fi

jq -c '.[]' scripts/fixtures/autoscale-final-rows-3cc62385.json > "$scratch/committed-rows"
autoscale_expected_rows "$scratch/committed-rows" > "$scratch/expected-final"
jq -n --slurpfile rows scripts/fixtures/autoscale-final-rows-3cc62385.json '{rows:$rows[0]}' > "$scratch/final-response"
autoscale_final_rows_oracle "$scratch/final-response" "$scratch/expected-final"
for filter in '.rows|=.[1:]' '.rows[0][1]="tampered"' '.rows += [.rows[0]]' '.rows[4][0]=1' '.rows += [[12,"extra"]]' '.rows|=reverse'; do
  jq "$filter" "$scratch/final-response" > "$scratch/bad-final"
  if autoscale_final_rows_oracle "$scratch/bad-final" "$scratch/expected-final"; then echo "accepted wrong final rows: $filter" >&2; exit 1; fi
done
for filter in '.[1:]' '.[4][0]=1' '. += [.[0]]' '.[4][1]=.[0][1]'; do
  jq -c "$filter | .[]" scripts/fixtures/autoscale-final-rows-3cc62385.json > "$scratch/bad-committed-rows"
  if autoscale_expected_rows "$scratch/bad-committed-rows" >/dev/null 2>&1; then echo "accepted invalid committed-row ledger: $filter" >&2; exit 1; fi
done

autoscale_transport_selftest() (
  set -eu
  . scripts/ha-operator-autoscale-phases.sh
  private=$scratch namespace=test selector=test context=test uid=test-cluster deployment_uid=deployment row=0
  jq -n --arg uid "$uid" '{metadata:{uid:$uid,generation:8},status:{bootstrapPlan:{members:[{podUID:"retained"}]},authority:{owner:{uid:$uid},generation:0,binding:{deploymentUID:"deployment",storageID:"storage"}}}}' > "$scratch/unit-qualified-cr.json"
  client_scope=$(client_scope_identity "$scratch/unit-qualified-cr.json")
  (
    kubectl() { return 1; }
    register_owned_pid() { wait "$1"; }
    # Use the driver's helper before the subshell-only stub below.
    # shellcheck disable=SC2218
    if forward startup-failed 8080 pod/a 2>/dev/null; then exit 1; fi
    kubectl() { printf '%s\n' 'Forwarding from 127.0.0.1:23456 -> 8080'; }
    # shellcheck disable=SC2218
    if forward startup-died 8080 pod/a 2>/dev/null; then exit 1; fi
  )
  fixture_mode=ready fixture_forwards=0 fixture_requests=0 fixture_closes=0 fixture_alive=1 pids=storage-owned
  k() {
    case " $* " in
      *' get rhizacluster '*)
        jq --arg mode "$fixture_mode" '
          .metadata.generation+=1 |
          if $mode=="uid-drift" then .metadata.uid="other"
          elif $mode=="authority-generation" then .status.authority.generation=1
          elif $mode=="deployment-binding" then .status.authority.binding.deploymentUID="other"
          elif $mode=="storage-binding" then .status.authority.binding.storageID="other"
          elif $mode=="extra-binding" then .status.authority.binding.extra="other"
          elif $mode=="no-bootstrap" then .status.bootstrapPlan.members=[]
          else . end |
          .status.repair={state:$mode}' "$scratch/unit-qualified-cr.json" ;;
      *' get pod a '*)
        jq -n --arg mode "$fixture_mode" '{metadata:{name:"a",uid:(if $mode=="pin-uid-drift" then "changed" else "retained" end),resourceVersion:"7",annotations:{existing:"preserved"}}}' ;;
      *' patch pod a '*)
        jq -e '.==[{op:"test",path:"/metadata/uid",value:"retained"},{op:"test",path:"/metadata/resourceVersion",value:"7"},{op:"add",path:"/metadata/annotations",value:{existing:"preserved","controller.kubernetes.io/pod-deletion-cost":"10000"}}]' "$logs/client-retained-patch.json" >/dev/null || return 1
        [ "$fixture_mode" != pin-patch-failed ] ;;
      *' get pods '*)
        jq -n --arg mode "$fixture_mode" '
          def pod($name;$uid): {metadata:{name:$name,uid:$uid},status:{phase:"Running",conditions:[{type:"Ready",status:"True"}],containerStatuses:[{name:"sql",containerID:("container-"+$uid),restartCount:0}]}};
          {items:[(if $mode=="rotated" then pod("c";"replacement") else pod("a";"retained") end),pod("z";"other")]} |
          if $mode=="restart" then .items[0].status.containerStatuses[0].restartCount=1
          elif $mode=="container-change" then .items[0].status.containerStatuses[0].containerID="changed"
          elif $mode=="nonselected-restart" then .items[1].status.containerStatuses[0].restartCount=1
          elif $mode=="retiring-first" then .items += [pod("0-retiring";"retiring")]
          else . end' ;;
      *' get endpoints '*)
        jq -n --arg mode "$fixture_mode" '{subsets:[{addresses:[
          {targetRef:{kind:"Pod",name:(if $mode=="rotated" then "c" else "a" end),uid:(if $mode=="no-ready" then "stale" elif $mode=="rotated" then "replacement" else "retained" end)}},
          {targetRef:{kind:"Pod",name:"z",uid:(if $mode=="no-ready" then "stale" else "other" end)}},
          (if $mode=="retiring-first" then {targetRef:{kind:"Pod",name:"0-retiring",uid:"retiring"}} else empty end)]}]}' ;;
      *) return 1 ;;
    esac
  }
  forward() {
    fixture_forwards=$((fixture_forwards+1))
    [ "$2" = 8080 ] || return 1
    case "$3" in pod/a|pod/c|pod/0-retiring) ;; *) return 1 ;; esac
    forward_pid=client-$fixture_forwards forward_port=23456 fixture_alive=1
    pids="$pids $forward_pid"
    printf '%s\n' "$3" > "$logs/$1-forward.log"
    [ "$fixture_mode" != retiring-first ] || fixture_mode=ready
    [ "$fixture_mode" != retained-retire-before-write ] || fixture_mode=rotated
    [ "$fixture_mode" != startup-failed ]
  }
  kill() { [ "$1" = -0 ] && [ "$fixture_alive" = 1 ]; }
  stop_owned_pid() {
    [ "$1" != storage-owned ] && [ "$fixture_mode" != stop-failed ] || return 1
    fixture_closes=$((fixture_closes+1))
    fixture_alive=0
  }
  managed_initial_ack_oracle() { return 0; }
  curl() {
    fixture_requests=$((fixture_requests+1))
    fixture_output='' fixture_url=''
    while [ "$#" -gt 0 ]; do
      case "$1" in
        --output) fixture_output=$2; shift 2 ;;
        http://*) fixture_url=$1; shift ;;
        *) shift ;;
      esac
    done
    printf '%s %s\n' "$client_forward_pid" "$fixture_url" >> "$logs/$fixture_unit-requests.txt"
    if [ "$fixture_mode" = http-failed ]; then printf 000; return 52; fi
    case "$fixture_url" in
      */execute) printf '{}\n' > "$fixture_output" ;;
      */query) jq -cn --argjson row "$row" --arg value "$fixture_unit" '{rows:[[$row,$value]]}' > "$fixture_output" ;;
      *) return 1 ;;
    esac
    [ "$fixture_mode" != die-after-write ] || fixture_alive=0
    [ "$fixture_mode" != drift-after-write ] || fixture_mode=storage-binding
    [ "$fixture_mode" != no-ready-after-write ] || fixture_mode=no-ready
    printf 200
  }
  client_pin
  for fixture_mode in no-bootstrap pin-uid-drift pin-patch-failed; do
    (
      if client_pin 2>/dev/null; then exit 1; fi
      [ "$fixture_requests" = 0 ] && [ "$fixture_forwards" = 0 ]
      printf 'pin_case=%s rejected=1 HTTP_calls=0 forwards=0\n' "$fixture_mode"
    )
  done
  fixture_mode=ready
  fixture_unit=unit-first
  commit_readback "$fixture_unit"
  [ "$fixture_requests" = 2 ] && [ "$fixture_forwards" = 1 ] && [ "$fixture_closes" = 1 ]
  [ "$pids" = storage-owned ] && [ -z "$client_forward_pid" ]
  [ "$(awk '{print $1}' "$logs/$fixture_unit-requests.txt" | sort -u)" = client-1 ]
  # A new unit never reuses the old session, even while the same Pod remains Ready.
  fixture_unit=unit-second
  commit_readback "$fixture_unit"
  [ "$fixture_requests" = 4 ] && [ "$fixture_forwards" = 2 ] && [ "$fixture_closes" = 2 ]
  [ "$(awk '{print $1}' "$logs/$fixture_unit-requests.txt" | sort -u)" = client-2 ]
  printf '%s\n' 'unit_pair_same_PID=1 next_unit_fresh_PID=1 storage_forward_preserved=1'
  (
    fixture_mode=retiring-first fixture_unit=unit-retiring-first fixture_requests=0 fixture_forwards=0 fixture_closes=0
    commit_readback "$fixture_unit"
    [ "$(cat "$logs/$fixture_unit-forward.log")" = pod/a ]
    [ "$fixture_requests" = 2 ] && [ "$fixture_forwards" = 1 ] && [ "$fixture_closes" = 1 ]
    [ "$pids" = storage-owned ]
    printf '%s\n' 'retiring_first_Pod_not_selected=1 retained_pair_same_PID=1'
  )
  for fixture_single in create final; do
    (
      fixture_unit=unit-$fixture_single fixture_forwards=0 fixture_requests=0 fixture_closes=0
      client_begin "$fixture_unit"
      post "$fixture_unit" "$([ "$fixture_single" = create ] && printf execute || printf query)" '{}'
      client_end
      [ "$fixture_requests" = 1 ] && [ "$fixture_forwards" = 1 ] && [ "$fixture_closes" = 1 ] && [ "$pids" = storage-owned ]
      printf 'single_unit=%s HTTP_calls=1 forwards=1 closes=1\n' "$fixture_single"
    )
  done
  for fixture_mode in startup-failed no-ready uid-drift authority-generation deployment-binding storage-binding extra-binding restart container-change nonselected-restart http-failed die-after-write drift-after-write no-ready-after-write stop-failed rotated retained-retire-before-write Closed Completed; do
    (
      fixture_unit=unit-$fixture_mode fixture_forwards=0 fixture_requests=0 fixture_closes=0 fixture_alive=1
      pids=storage-owned client_forward_pid=''
      if commit_readback "$fixture_unit" 2>/dev/null; then fixture_exit=0; else fixture_exit=$?; fi
      case "$fixture_unit" in
        unit-Closed|unit-Completed)
          [ "$fixture_exit" = 0 ] && [ "$fixture_requests" = 2 ] && [ "$fixture_forwards" = 1 ] && [ "$fixture_closes" = 1 ]
          [ "$pids" = storage-owned ] && [ -z "$client_forward_pid" ] ;;
        unit-http-failed|unit-die-after-write|unit-drift-after-write|unit-no-ready-after-write)
          [ "$fixture_exit" != 0 ] && [ "$fixture_requests" = 1 ] && [ "$fixture_forwards" = 1 ] ;;
        unit-stop-failed) [ "$fixture_exit" != 0 ] && [ "$fixture_requests" = 2 ] && [ "$fixture_forwards" = 1 ] ;;
        *) [ "$fixture_exit" != 0 ] && [ "$fixture_requests" = 0 ] ;;
      esac
      if [ "$fixture_unit" = unit-http-failed ]; then
        [ "$(cat "$logs/$fixture_unit-write.exit")" = 52 ] && [ "$(cat "$logs/$fixture_unit-write.http-code")" = 000 ]
      fi
      printf 'unit_case=%s exit=%s HTTP_calls=%s forwards=%s closes=%s\n' "$fixture_unit" "$fixture_exit" "$fixture_requests" "$fixture_forwards" "$fixture_closes"
      # Failure cleanup owns only the client; keep the independent storage transport.
      fixture_mode=cleanup
      for fixture_pid in $pids; do [ "$fixture_pid" = storage-owned ] || stop_owned_pid "$fixture_pid"; done
      [ "$fixture_closes" = "$fixture_forwards" ]
    )
  done
  fixture_mode=restart fixture_requests=0 fixture_forwards=0
  k -n "$namespace" get pods -o json > "$scratch/unit-snapshot-pods.json"
  if client_check_containers "$scratch/unit-snapshot-pods.json" "$scratch/unit-snapshot-containers.json" 2>/dev/null; then exit 1; fi
  [ "$fixture_requests" = 0 ] && [ "$fixture_forwards" = 0 ]
  fixture_mode=ready
  k -n "$namespace" get pods -o json | jq '.items[0].metadata.deletionTimestamp="now" | .items[0].status.containerStatuses=[]' > "$scratch/unit-retired-pods.json"
  client_check_containers "$scratch/unit-retired-pods.json" "$scratch/unit-retired-containers.json"
  printf '%s\n' "$client_containers" | jq -e 'has("retained") and has("other")' >/dev/null
  printf '%s\n' 'snapshot_restart_HTTP_calls=0 retirement_keeps_container_history=1 failure_cleanup_verified=1'
)
autoscale_transport_selftest --self-test
