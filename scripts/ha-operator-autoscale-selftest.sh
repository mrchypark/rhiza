#!/bin/sh
# shellcheck disable=SC2154,SC2034,SC2329,SC1091
# Sourced by the driver in --self-test; no cluster/network execution.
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
jq -n --arg prefix "$fixture_prefix" '{status:{repair:{preparedHandoff:{sourcePrefix:$prefix}}}}' > "$logs/snapshot-99999-cr.json"
jq -n '{items:[{metadata:{name:"learner-pod"},status:{containerStatuses:[{name:"sql",ready:false,restartCount:1}]}}]}' > "$logs/snapshot-99999-pods.json"
}
kubectl() {
  [ "$fixture_mode" != delayed-kubectl ] || autoscale_capture_fixture_delay
  [ "$1 $2 $3 $4" = "--kubeconfig $private/kubeconfig --context $context" ] || return 99
  case "$5" in --request-timeout=[123]s) ;; *) return 99 ;; esac
  [ "$6 $7 $8 $9" = "-n $namespace logs learner-pod" ] || return 99
  [ "${10} ${11} ${12} ${13}" = '-c sql --tail=200 --limit-bytes=65536' ] || return 99
  case "$#:${14-}" in 13:|14:--previous) ;; *) return 99 ;; esac
  [ "$fixture_mode" != log-fail ] || return 42
  printf 'bounded SQL diagnostic\n'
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
autoscale_capture_fixture_setup
export fixture_mode fixture_prefix
for fixture_mode in success fetch-fail http-fail wrong-prefix oversized body-overrun budget-overrun log-fail delayed-kubectl delayed-xml; do
  fixture_calls=0
  fixture_budget=45
  case "$fixture_mode" in delayed-*) fixture_budget=1 ;; esac
  fixture_start=$(date +%s)
  if autoscale_failure_capture 7 --failure-capture-self-test "$fixture_budget" > "$scratch/diagnostic.stdout" 2> "$scratch/diagnostic.stderr"; then fixture_exit=0; else fixture_exit=$?; fi
  case "$fixture_mode" in
    success) [ "$fixture_exit" = 0 ] && [ "$(wc -l < "$logs/failure-capture/index.tsv" | tr -d ' ')" = 4 ]; grep -Fx 'bounded SQL diagnostic' "$logs/failure-capture/sql-current.log" >/dev/null; grep -Fx 'bounded SQL diagnostic' "$logs/failure-capture/sql-previous.log" >/dev/null ;;
    fetch-fail) [ "$fixture_exit" = 42 ] ;;
    delayed-*)
      [ "$fixture_exit" = 124 ]; [ "$(( $(date +%s)-fixture_start ))" -le 5 ]
      ! kill -0 "$(cat "$logs/failure-capture/delayed.pid")" 2>/dev/null
      kill -0 "$storage_forward_pid" ;;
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
  grep -Fx "diagnostic_exit=$fixture_exit" "$logs/failure-capture/result.txt" >/dev/null
  [ "$(cleanup_result 7 "$fixture_exit")" = 7 ]
  printf 'capture_fixture=%s diagnostic_exit=%s original_exit=7 elapsed_seconds=%s\n' "$fixture_mode" "$fixture_exit" "$(( $(date +%s)-fixture_start ))"
  rm -f "$logs/failure-capture"/*
  rmdir "$logs/failure-capture"
done
unset fixture_mode fixture_prefix
stop_owned_pid "$storage_forward_pid"
if autoscale_failure_capture 7 > "$scratch/diagnostic.stdout" 2> "$scratch/diagnostic.stderr"; then exit 1; else [ "$?" = 2 ]; fi
[ ! -e "$logs/failure-capture/list.time" ]
rm -f "$logs/failure-capture"/*
rmdir "$logs/failure-capture"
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
  private=$scratch namespace=test selector=test context=test prefix="$scratch/transport-certificate" uid=test-cluster
  fixture_new_node=$(managed_functional_node_id new)
  jq -n --arg node "$fixture_new_node" --arg uid "$uid" '
    ("a"*64) as $digest | [$node,"survivor-2","survivor-3"] as $members |
    {metadata:{uid:$uid,generation:8},status:{authority:{owner:{namespace:"test",name:"sql",uid:$uid,logicalID:"autoscale"},generation:0,binding:{deploymentUID:"deployment",storageID:"storage"},pendingWrite:false,everApplicationReserved:true},
      repair:{state:"Completed",plan:{operationID:"leave-4",sequence:"leave",clusterUID:$uid,generation:0,deploymentUID:"deployment",storageID:"storage",expectedConfigID:3,expectedAbortSlot:0,oldNodeID:"retired",oldWALIdentity:"wal",replacement:{podName:"retired",podUID:"retired",nodeID:"retired",publicKey:("a"*44),peerURL:"quic://retired:9090"},bootstrapPlanDigest:$digest,finalVoterIDs:$members},
      completion:{operationID:"leave-4",planDigest:$digest,expectedConfigID:3,expectedAbortSlot:0,kind:"Terminal",configID:4,slot:60,hash:$digest,finalVoterIDs:$members}}}}' > "$prefix-cr.json"
  # A failed forward startup must not be mistaken for a listening transport.
  (
    kubectl() { return 1; }
    register_owned_pid() { wait "$1"; }
    # Use the driver's real helper before installing the fixture-only stub below.
    # shellcheck disable=SC2218
    if forward startup-failed 8080 pod/ready 2>/dev/null; then exit 1; fi
    kubectl() { printf '%s\n' 'Forwarding from 127.0.0.1:23456 -> 8080'; }
    # A stale listening announcement is not proof that the process is still alive.
    # shellcheck disable=SC2218
    if forward startup-died 8080 pod/ready 2>/dev/null; then exit 1; fi
  )
  client_port=12345 client_forward_pid=client-old client_uid=old pids='storage-owned client-old'
  client_target='{"name":"retiring","uid":"old","containers":[{"name":"sql","containerID":"old-container","restartCount":0}]}'
  fixture_mode=ready fixture_forwards=0 fixture_requests=0 fixture_stops=''
  k() {
    case " $* " in
      *' get pods '*)
        # The intermediate-four observation can already overlap the next scale step.
        jq -n --arg mode "$fixture_mode" '{items:[{metadata:{name:"retiring",uid:"old",deletionTimestamp:"now"},status:{phase:"Running",conditions:[{type:"Ready",status:"True"}],containerStatuses:[{name:"sql",containerID:"old-container",restartCount:0}]}},{metadata:{name:"ready",uid:"new"},status:{phase:"Running",conditions:[{type:"Ready",status:"True"}],containerStatuses:[{name:"sql",containerID:(if $mode=="app-restarted" then "restarted-container" else "new-container" end),restartCount:(if $mode=="app-restarted" then 1 else 0 end)}]}}]}' ;;
      *' get endpoints '*)
        if [ "$fixture_mode" = no-ready ]; then
          printf '%s\n' '{"subsets":[{"addresses":[{"targetRef":{"kind":"Pod","name":"ready","uid":"stale"}}]}]}'
        else
          printf '%s\n' '{"subsets":[{"addresses":[{"targetRef":{"kind":"Pod","name":"retiring","uid":"old"}},{"targetRef":{"kind":"Pod","name":"ready","uid":"new"}}]}]}'
        fi ;;
      *' get rhizacluster '*)
        jq --arg mode "$fixture_mode" '
          .metadata.generation+=1 |
          .status.replicaStep={generation:0,deploymentUID:"deployment",configID:4,from:3,to:4} |
          if $mode=="uid-drift" then .metadata.uid="other-cluster"
          elif $mode=="authority-generation" then .status.authority.generation=1
          elif $mode=="deployment-binding" then .status.authority.binding.deploymentUID="other-deployment"
          elif $mode=="storage-binding" then .status.authority.binding.storageID="other-storage"
          elif $mode=="extra-binding" then .status.authority.binding.extra="other-binding"
          elif $mode=="config-gap" then .status.repair.plan.expectedConfigID=99
          elif $mode=="step-config-gap" then .status.replicaStep.configID=99
          elif $mode=="operation-drift" then .status.repair.plan.operationID="unrelated"
          elif ($mode|startswith("terminal-")) then
            .status.replicaStep={generation:0,deploymentUID:"deployment",configID:4,from:4,to:3} |
            .status.repair.plan.operationID="leave-5" | .status.repair.plan.expectedConfigID=4 |
            .status.repair.plan.oldNodeID="survivor-4" |
            .status.repair.plan.replacement={podName:"survivor-4",podUID:"survivor-4",nodeID:"survivor-4",publicKey:("a"*44),peerURL:"quic://survivor-4:9090"} |
            .status.repair.plan.finalVoterIDs -= ["survivor-4"] |
            .status.repair.completion.operationID="leave-5" | .status.repair.completion.expectedConfigID=4 |
            .status.repair.completion.configID=5 | .status.repair.completion.slot=70 |
            .status.repair.completion.finalVoterIDs=.status.repair.plan.finalVoterIDs |
            if $mode=="terminal-cleared" then del(.status.replicaStep)
            elif $mode=="terminal-step-config" then .status.replicaStep.configID=5
            elif $mode=="terminal-step-direction" then .status.replicaStep.from=2
            elif $mode=="terminal-step-roster" then .status.replicaStep.from=5 | .status.replicaStep.to=4
            elif $mode=="terminal-operation" then .status.repair.completion.operationID="unrelated"
            elif $mode=="terminal-plan-config" then .status.repair.plan.expectedConfigID=9
            elif $mode=="terminal-generation" then .status.replicaStep.generation=1
            elif $mode=="terminal-deployment" then .status.replicaStep.deploymentUID="unrelated"
            else . end
          elif ($mode=="closed" or $mode=="closed-config-gap" or $mode=="closed-operation-reuse" or $mode=="closed-step-gap") then
            .status.repair.state="Closed" | .status.repair.completion=null |
            .status.repair.plan.operationID="add-5" | .status.repair.plan.sequence="add" |
            .status.repair.plan.expectedConfigID=4 | .status.repair.plan.oldNodeID=.status.repair.plan.finalVoterIDs[0] |
            .status.repair.plan.replacement={podName:"next-voter",podUID:"next-voter",nodeID:"next-voter",publicKey:("a"*44),peerURL:"quic://next:9090"} |
            .status.repair.plan.finalVoterIDs += ["next-voter"] |
            if $mode=="closed-config-gap" then .status.repair.plan.expectedConfigID=99 | .status.replicaStep.configID=99
            elif $mode=="closed-operation-reuse" then .status.repair.plan.operationID="leave-4"
            elif $mode=="closed-step-gap" then .status.replicaStep.from=5
            else . end
          else . end' "$prefix-cr.json" ;;
      *) return 1 ;;
    esac
  }
  stop_owned_pid() {
    [ "$1" != storage-owned ] || return 1
    [ "$fixture_mode" != stop-failed ] || return 1
    fixture_stops="$fixture_stops $1"
  }
  kill() { [ "$1" = -0 ] && [ "$fixture_mode" != live-forward-died ]; }
  forward() {
    fixture_forwards=$((fixture_forwards+1))
    [ "$2" = 8080 ] && [ "$3" = pod/ready ] || return 1
    printf '%s\n' "$3" > "$logs/$1-forward.log"
    [ "$fixture_mode" != dead-forward ] || return 1
    forward_pid=client-$fixture_forwards forward_port=23456
    pids="$pids $forward_pid"
  }
  curl() {
    fixture_requests=$((fixture_requests+1))
    case " $* " in
      *' http://127.0.0.1:23456/execute '*)
        [ "$fixture_mode" = request-failed ] || { printf 200; return 0; } ;;
    esac
    printf 000
    printf '%s\n' 'curl: (52) Empty reply from server' >&2
    return 52
  }
  # The same request fails on the stale bootstrap port, without resubmission.
  if curl http://127.0.0.1:12345/execute > "$logs/transport-baseline.http-code" 2> "$logs/transport-baseline.stderr"; then exit 1; else [ "$?" = 52 ]; fi
  [ "$fixture_requests" = 1 ]
  for fixture_mode in uid-drift authority-generation deployment-binding storage-binding extra-binding config-gap step-config-gap operation-drift closed-config-gap closed-operation-reuse closed-step-gap; do
    fixture_requests=0 fixture_forwards=0
    if post "transport-$fixture_mode" execute '{"request_id":"must-not-send"}' 2>/dev/null; then
      printf 'accepted transport identity/config drift: %s HTTP_calls=%s\n' "$fixture_mode" "$fixture_requests" >&2
      exit 1
    fi
    [ "$fixture_requests" = 0 ] && [ "$fixture_forwards" = 0 ]
    printf 'transport_identity_reject=%s branch=retired HTTP_calls=0 forward_calls=0\n' "$fixture_mode"
  done
  fixture_mode=ready
  fixture_requests=0
  post transport-intermediate execute '{"request_id":"intermediate"}'
  [ "$fixture_requests" = 1 ] && [ "$fixture_forwards" = 1 ]
  [ "$fixture_stops" = ' client-old' ]
  printf '%s\n' 'transport_neighbor=completed-to-next-prepared HTTP_calls=1 forward_calls=1'
  [ "$(printf '%s\n' "$pids" | wc -w | tr -d ' ')" = 2 ]
  post transport-final execute '{"request_id":"final"}'
  [ "$fixture_requests" = 2 ] && [ "$fixture_forwards" = 1 ]
  [ "$fixture_stops" = ' client-old' ]
  [ "$(cat "$logs/transport-intermediate-forward-action.txt")" = certified-retirement ]
  [ "$(cat "$logs/transport-final-forward-action.txt")" = reuse ]
  cmp "$logs/transport-intermediate-forward-target.json" "$logs/transport-final-forward-target.json"
  fixture_live_target=$client_target
  for fixture_mode in uid-drift authority-generation deployment-binding storage-binding extra-binding config-gap step-config-gap operation-drift closed-config-gap closed-operation-reuse closed-step-gap; do
    fixture_requests=0 fixture_forwards=0
    if post "transport-live-$fixture_mode" execute '{"request_id":"must-not-send"}' 2>/dev/null; then
      printf 'accepted live-backend identity/config drift: %s HTTP_calls=%s\n' "$fixture_mode" "$fixture_requests" >&2
      exit 1
    fi
    [ "$fixture_requests" = 0 ] && [ "$fixture_forwards" = 0 ]
    printf 'transport_identity_reject=%s branch=live HTTP_calls=0 forward_calls=0\n' "$fixture_mode"
  done
  fixture_mode=closed fixture_requests=0 fixture_forwards=0
  post transport-next-closed execute '{"request_id":"next-closed"}'
  [ "$fixture_requests" = 1 ] && [ "$fixture_forwards" = 0 ]
  printf '%s\n' 'transport_neighbor=completed-to-next-closed branch=live HTTP_calls=1 forward_calls=0'
  client_forward_pid=client-old client_uid=old client_target='{"name":"retiring","uid":"old","containers":[]}'
  fixture_requests=0 fixture_forwards=0
  post transport-retired-closed execute '{"request_id":"retired-closed"}'
  [ "$fixture_requests" = 1 ] && [ "$fixture_forwards" = 1 ]
  printf '%s\n' 'transport_neighbor=completed-to-next-closed branch=retired HTTP_calls=1 forward_calls=1'
  cp "$prefix-cr.json" "$scratch/transport-original-cr.json"
  jq '.status.authority.binding.storageID="moved" | .status.repair.plan.storageID="moved"' "$scratch/transport-original-cr.json" > "$prefix-cr.json"
  fixture_mode=ready fixture_requests=0 fixture_forwards=0
  if post transport-cached-and-live-binding-drift execute '{"request_id":"must-not-send"}' 2>/dev/null; then exit 1; fi
  [ "$fixture_requests" = 0 ] && [ "$fixture_forwards" = 0 ]
  printf '%s\n' 'transport_identity_reject=cached-and-live-binding-drift branch=live HTTP_calls=0 forward_calls=0'
  cp "$scratch/transport-original-cr.json" "$prefix-cr.json"
  for fixture_mode in live-forward-died app-restarted; do
    fixture_requests=0 fixture_forwards=0
    if post "transport-$fixture_mode" execute '{"request_id":"must-not-send"}' 2>/dev/null; then exit 1; fi
    [ "$fixture_requests" = 0 ] && [ "$fixture_forwards" = 0 ]
  done
  for fixture_mode in stop-failed no-ready dead-forward request-failed; do
    client_forward_pid=client-old client_uid=old client_target='{"name":"retiring","uid":"old","containers":[]}'
    fixture_requests=0 fixture_forwards=0
    if post "transport-$fixture_mode" execute '{"request_id":"unknown-outcome"}' 2>/dev/null; then exit 1; fi
    if [ "$fixture_mode" = request-failed ]; then
      [ "$fixture_requests" = 1 ] && [ "$fixture_forwards" = 1 ]
      [ "$(cat "$logs/transport-$fixture_mode.exit")" = 52 ]
      [ "$(cat "$logs/transport-$fixture_mode.http-code")" = 000 ]
    else
      [ "$fixture_requests" = 0 ]
      [ ! -f "$logs/transport-$fixture_mode.exit" ]
    fi
  done
  # A remaining member's lost Ready endpoint is not a retirement certificate.
  fixture_mode=no-ready client_forward_pid=client-current client_uid=new client_target=$fixture_live_target
  fixture_requests=0 fixture_forwards=0
  if post transport-member-unready execute '{"request_id":"must-not-send"}' 2>/dev/null; then exit 1; fi
  [ "$fixture_requests" = 0 ] && [ "$fixture_forwards" = 0 ]
  # FinishRepair and clearing the completed replicaStep are separate status CASes.
  jq '.status.repair.plan.finalVoterIDs += ["survivor-4"] | .status.repair.completion.finalVoterIDs += ["survivor-4"]' "$scratch/transport-original-cr.json" > "$prefix-cr.json"
  for fixture_branch in live retired; do
    for fixture_mode in terminal-window terminal-cleared terminal-step-config terminal-step-direction terminal-step-roster terminal-operation terminal-plan-config terminal-generation terminal-deployment; do
      client_uid=new client_target=$fixture_live_target client_forward_pid=client-current
      if [ "$fixture_branch" = retired ]; then
        client_uid=old client_target='{"name":"retiring","uid":"old","containers":[]}' client_forward_pid=client-old
      fi
      fixture_requests=0 fixture_forwards=0
      if post "transport-$fixture_branch-$fixture_mode" execute '{"request_id":"terminal-window-canary"}' 2>/dev/null; then fixture_exit=0; else fixture_exit=$?; fi
      case "$fixture_mode" in
        terminal-window|terminal-cleared)
          if [ "$fixture_exit" != 0 ]; then printf 'rejected normal split-CAS state: %s branch=%s HTTP_calls=%s\n' "$fixture_mode" "$fixture_branch" "$fixture_requests" >&2; exit 1; fi
          [ "$fixture_requests" = 1 ]
          if [ "$fixture_branch" = live ]; then [ "$fixture_forwards" = 0 ]; else [ "$fixture_forwards" = 1 ]; fi
          printf 'transport_terminal_neighbor=%s branch=%s HTTP_calls=1 forward_calls=%s\n' "$fixture_mode" "$fixture_branch" "$fixture_forwards" ;;
        *)
          [ "$fixture_exit" != 0 ] && [ "$fixture_requests" = 0 ] && [ "$fixture_forwards" = 0 ]
          printf 'transport_terminal_reject=%s branch=%s HTTP_calls=0 forward_calls=0\n' "$fixture_mode" "$fixture_branch" ;;
      esac
    done
  done
)
autoscale_transport_selftest --self-test
