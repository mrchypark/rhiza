#!/bin/sh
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
prefix_binding() {
  jq -Sce '
    . as $cr | .status.applicationInit.plan as $p | .status.authority as $a |
    if $p.clusterUID==$cr.metadata.uid and $a.owner.uid==$cr.metadata.uid and
      $a.generation==0 and $p.generation==0 and
      $p.deploymentUID==$a.binding.deploymentUID and $p.storageID==$a.binding.storageID and
      $p.physicalBinding==$cr.status.bootstrapPlan.physicalBinding and
      ($p.physicalBinding|type)=="string" and ($p.physicalBinding|test("^[0-9a-f]{64}$")) and
      ($p.bootstrapPlanDigest|type)=="string" and ($p.bootstrapPlanDigest|test("^[0-9a-f]{64}$")) and
      $cr.status.bootstrapPlan.durability=="before-ack" and
      ($p.assignmentID|type)=="string" and ($p.assignmentID|length)>0 and
      ($cr.status.bootstrapPlan.clusterID|type)=="string" and
      ($a.binding.deploymentUID|length)>0 and ($a.binding.storageID|length)>0
    then {uid:$cr.metadata.uid,owner:$a.owner,generation:$a.generation,binding:$a.binding,plan:$p,cluster:$cr.status.bootstrapPlan.clusterID}
    else error("unqualified live UID/generation/storage binding") end' "$1"
}
prefix_final_path() {
  prefix_binding "$1" > "$2" || return 1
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
