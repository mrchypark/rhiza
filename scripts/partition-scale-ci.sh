#!/bin/sh
# Sourced inside the single-node Kind fixture after a committed seed.
[ "${mode:-}" = --scale-ci ] || exit 2
phase=baseline
secret reader-auth --from-file=token="$private/partition"
roster
jq -S '.status.bootstrapPlan.members | sort_by(.podUID)' "$private/cr" > "$private/members"
voters="rhiza.mrchypark.dev/cluster-uid=$uid"
readers="rhiza.mrchypark.dev/reader-cluster-uid=$uid"
stable() {
  roster
  jq -S '.status.bootstrapPlan.members | sort_by(.podUID)' "$private/cr" > "$private/current"
  cmp "$private/members" "$private/current"
}
inventory() {
  k get deployment source-reader-east -o json | jq -e --arg uid "$uid" --argjson n "$count" '
    any(.metadata.ownerReferences[];.controller and .uid==$uid) and
    .spec.replicas==$n and .status.observedGeneration==.metadata.generation and
    .status.readyReplicas==$n and .status.updatedReplicas==$n' >/dev/null || return 1
  k get pods -l "$readers" -o json | jq -e --argjson n "$count" --arg image "$candidate" '
    .items | select(length==$n and all(.[];
      .metadata.deletionTimestamp==null and .spec.automountServiceAccountToken==false and
      .spec.containers[0].image==$image and .status.containerStatuses[0].ready and
      .status.containerStatuses[0].restartCount==0)) |
    map({uid:.metadata.uid,ip:.status.podIP,role:"reader"}) | sort_by(.uid)' > "$private/readers"
}
counters() {
  for ip in $(jq -r '.[].ip' "$private/voters"); do
    curl_test -f --config /auth/fixture-auth "http://$ip:8080/fixture/counters"
    echo
  done
}
sample() {
  ctl get --raw "/api/v1/nodes/$RHIZA_NODE_CONTAINER/proxy/stats/summary" |
    jq -e --slurpfile expected "$private/pods" '
      [.pods[] | . as $p | $expected[0][] | select(.uid==$p.podRef.uid) |
        {uid,role,cpuNs:$p.cpu.usageCoreNanoSeconds,rssBytes:$p.memory.rssBytes,time:$p.cpu.time}] |
      sort_by(.uid) | select(map(.uid)==($expected[0]|map(.uid)|sort) and
        all(.[]; .cpuNs>0 and .rssBytes>0))'
}
stage() {
  count=$1
  phase="scale-$count-$2"
  stable
  patch=$(jq -nc --arg uid "$uid" --arg image "$candidate" --argjson n "$count" '
    {metadata:{uid:$uid},spec:{partitionReaders:[{name:"east",partition:"A",table:"read_items",
      kind:"sql",sourceServiceName:"voters",replicas:$n,image:$image,credentialsSecretName:"reader-auth"}]}}')
  k patch rhizacluster source --type=merge -p "$patch"
  deadline=$(($(date +%s)+150))
  until inventory; do [ "$(date +%s)" -lt "$deadline" ] || exit 1; sleep 2; done
  cp "$private/readers" "$private/start"
  stable
  k get pods -l "$voters" -o json | jq -e '.items | select(length==3) |
    map({uid:.metadata.uid,ip:.status.podIP,role:"source"})' > "$private/voters"
  jq -s 'add' "$private/readers" "$private/voters" > "$private/pods"
  until sample > "$private/pre"; do [ "$(date +%s)" -lt "$deadline" ] || exit 1; sleep 2; done
  counters > "$private/before"
  case "$2" in second) fixture update ;; missing) fixture delete ;; esac
  for ip in $(jq -r '.[].ip' "$private/readers"); do
    for api in sql kv; do
      value=$(curl_test -f "http://$ip:8080/read?mode=linearizable&api=$api")
      [ "$value" = "$2" ]
    done
  done
  counters > "$private/after"
  # Kubelet samples asynchronously. Require fresh counters for every same UID.
  deadline=$(($(date +%s)+60))
  until sample > "$private/post" && jq -e --slurpfile pre "$private/pre" '
    all(to_entries[]; .value.cpuNs > $pre[0][.key].cpuNs)' "$private/post" >/dev/null; do
    [ "$(date +%s)" -lt "$deadline" ] || exit 1
    sleep 3
  done
  inventory
  cmp "$private/start" "$private/readers"
  stable
  jq -en --arg phase "$phase" --argjson n "$count" --slurpfile members "$private/members" --slurpfile before "$private/before" \
    --slurpfile after "$private/after" --slurpfile pre "$private/pre" --slurpfile post "$private/post" '
    def delta($k): ($after|map(.[$k])|add)-($before|map(.[$k])|add);
    ($members[0]|map({podUID,nodeID:.member.node_id})) as $roster |
    ($roster|map(.nodeID)|unique|length) as $size |
    {phase:$phase,readers:$n,voters:$size,majority:(($size/2|floor)+1),roster:$roster,
     sourceQueries:delta("queries"),responseBodyBytes:delta("bodyBytes"),
     pods:[$post[0]|to_entries[]|.key as $i|.value +
       {cpuDeltaNs:(.value.cpuNs-$pre[0][$i].cpuNs),start:$pre[0][$i].time}]} |
    select(.voters==3 and .majority==2 and .sourceQueries==2*$n and .responseBodyBytes>0)' > "$PARTITION_RESULTS/$phase.json"
}
stage 1 first
stage 3 second
stage 1 missing
