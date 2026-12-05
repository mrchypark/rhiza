#!/bin/sh
# shellcheck disable=SC2154,SC2034,SC2329
# Sourced by the driver in --self-test; no cluster/network execution.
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
  (if $i<4 then "2026-12-05T00:01:" else "2026-12-05T00:03:" end)+(["10","20","40","50"][$i%4])+"Z" as $time |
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
jq -c 'if .objectRef.resource=="rhizaclusters" and .objectRef.subresource=="scale" then .user.username="system:serviceaccount:kube-system:horizontal-pod-autoscaler" else . end' "$scratch/audit" > "$scratch/sa-audit"
scale_audit_oracle "$scratch/sa-audit" cr deploy system:serviceaccount:kube-system:horizontal-pod-autoscaler workload "$scratch/windows" >/dev/null
jq -sc '. + [(.[0]|.verb="patch"|.auditID="root-metadata"|.requestReceivedTimestamp="2026-12-05T00:04:10Z"|.requestObject=[{op:"add",path:"/metadata/labels/test",value:"ok"}]|.responseObject.metadata.resourceVersion="20")]|.[]' "$scratch/audit" > "$scratch/metadata-audit"
scale_audit_oracle "$scratch/metadata-audit" cr deploy system:kube-controller-manager workload "$scratch/windows" >/dev/null
for mutation in manual-cr manual-deployment wrong-actor wrong-rv outside-phase early-down-four; do
  jq -c --arg m "$mutation" '
    if $m=="early-down-four" and .objectRef.resource=="rhizaclusters" and .responseObject.metadata.resourceVersion=="4" then .requestReceivedTimestamp="2026-12-05T00:01:15Z"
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
