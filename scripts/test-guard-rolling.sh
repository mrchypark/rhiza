#!/bin/sh
# Functional test on a fresh disposable namespace only. The caller owns setup
# and teardown. Requires the managed-reference GuardOnly fixture, its immutable
# /auth/http in guard-client, and a second compatible, digest-pinned image.
set -eu
umask 077
# Deletion readiness and disappearance are distinct. Only count the interval
# after retirement begins and before the new voter reports Ready.
classify() {
  jq -ce --slurpfile before "$1" --arg img "$2" '
    ($before[0]|map(.uid)) as $old |
    [.[]|select(.uid as $u|$old|index($u)!=null)] as $remaining |
    (3-($remaining|length)) as $gone |
    ($gone+($remaining|map(select(.terminating))|length)) as $retired |
    (map(select(.image==$img and .ready))|length) as $ready |
    {gone:$gone,retired:$retired,newReady:$ready,
     phase:(if $retired==$ready+1 then "replace-\($retired)"
            elif $retired==$ready then "ready-\($ready)" else error("non-sequential replacement") end)}'
}
summarize() {
  jq -Rse --arg lane "$1" --rawfile marks "$2" '
    def millis: (tonumber*1000|round);
    ($marks|split("\n")|map(select(length>0)|split("\t")|{at:(.[0]|millis),phase:.[1]})) as $samples |
    split("\n") | map(select(length>0) | split("\t") |
      {phase:.[0],i:(.[1]|tonumber),min:(.[2]|tonumber),rc:.[3],http:.[4],
       start:(.[5]|millis),finish:(.[6]|millis),body:(try (.[7]|fromjson) catch null)}) |
    def slot: type=="number" and .>0 and .==floor;
    def pass: .rc=="0" and .http=="200" and .start<=.finish and
      (if $lane=="execute" then
        .body.status=="committed" and (.body.slot|slot) and (.body.retry_through_slot|slot) and
        .body.retry_through_slot>=.body.slot and .body.rows_affected==1
       else .body.rows[0][0] as $n | ($n|type)=="number" and $n>=.min and .body.rows==[[$n,$n,$n]] end);
    # Include leading and trailing waits even when there are no successes.
    def stats($from;$to):
      (map(select(pass))) as $ok |
      ([$from] + ($ok|map(.finish)) + [$to]|sort) as $t |
      {attempts:length,errors:(length-($ok|length)),successes:($ok|length),
       maxSuccessGapMs:([range(1;$t|length) as $i | $t[$i]-$t[$i-1]]|max)};
    stats(.[0].start;.[-1].finish) +
    {lane:$lane,total:length,failures:map(select(pass|not)|del(.body)),
      phases:(group_by(.phase)|map(
        .[0].phase as $p |
        ($samples|map(select(.phase==$p)|.at)) as $seen |
        ($samples|map(select(.at>$seen[-1] and .phase!=$p))|.[0].at) as $next |
        {key:$p,value:(stats(($seen[0]//.[0].start);([$next,.[-1].finish]|max)) +
          {observations:($seen|length),
           contained:([.[]|select(pass and .start >= $seen[0] and .finish <= $seen[-1])]|length)})})|from_entries),
      consecutive:(map(.i)==[range(1;length+1)])}'
}
accepted() {
  jq -e '.failures==[] and .consecutive and .phases.before.successes>=2 and .phases.after.successes>=2 and
    ([.phases["replace-1"],.phases["replace-2"],.phases["replace-3"]] |
      all(.[]; .observations>=2 and .contained>=2))' >/dev/null
}
if [ "${1:-}" = --self-test ]; then
  printf '%s\n' 'before 1 0 0 200 1 2 {"rows":[[1,1,1]]}' 'during 2 2 0 200 2 3 {"rows":[[1,1,1]]}' \
    'during 3 2 0 503 3 4 null' 'after 4 2 0 200 4 5 {"rows":[[3,2,2]]}' |
    tr ' ' '\t' | summarize query /dev/null | jq -e '.consecutive and .maxSuccessGapMs==3000 and (.failures|map(.i))==[2,3,4]' >/dev/null
  printf '%s\n' 'before 1 0 0 200 1 2 {"status":"committed","slot":2,"retry_through_slot":9,"rows_affected":1}' \
    'during 2 0 28 000 3 4 null' 'after 4 0 0 200 4 5 {"status":"rejected"}' |
    tr ' ' '\t' | summarize execute /dev/null | jq -e '(.consecutive|not) and (.failures|map(.i))==[2,4]' >/dev/null
  marks=$(mktemp)
  trap 'rm -f "$marks"' EXIT
  printf '%s\n' '[{"uid":"a"},{"uid":"b"},{"uid":"c"}]' > "$marks"
  printf '%s\n' '[{"uid":"a"},{"uid":"b"},{"uid":"c","terminating":true}]' |
    classify "$marks" rev2 | jq -e '.phase=="replace-1" and .gone==0 and .retired==1' >/dev/null
  printf '%s\n' '[{"uid":"a"},{"uid":"d","image":"rev2","ready":true}]' |
    classify "$marks" rev2 | jq -e '.phase=="replace-2" and .gone==2 and .newReady==1' >/dev/null
  if printf '%s\n' '[{"uid":"a"}]' | classify "$marks" rev2 2>/dev/null; then exit 1; fi
  : > "$marks"
  good=$(
    i=0
    for phase in before replace-1 replace-2 replace-3 after; do
      printf '%s\t%s\n' "$i" "$phase" >> "$marks"
      for _ in 1 2; do
        i=$((i+1))
        printf '%s\t%s\t0\t0\t200\t%s\t%s\t{"rows":[[1,1,1]]}\n' "$phase" "$i" "$((i-1))" "$i"
      done
      printf '%s\t%s\n' "$i" "$phase" >> "$marks"
    done)
  printf '%s\n' "$good" | summarize query "$marks" | accepted
  if printf '%s\n' "$good" | sed 's/replace-2/during/' | summarize query "$marks" | accepted; then exit 1; fi
  if printf '%s\n' "$good" | sed '5s/replace-2/during/' | summarize query "$marks" | accepted; then exit 1; fi
  # All requests can succeed yet fall outside the observed change window.
  printf '2\treplace-1\n2.5\treplace-1\n' > "$marks"
  printf '%s\n' "$good" | summarize query "$marks" | jq -e '.phases["replace-1"]|.observations==2 and .contained==0' >/dev/null
  exit 0
fi
: "${TEST_CONTEXT:?}" "${TEST_NAMESPACE:?}" "${TEST_NAMESPACE_UID:?}" "${NEW_WRITER:?}"
case "$TEST_NAMESPACE" in rhiza-live-?*|rhiza-guard-?*) ;; *) exit 2 ;; esac
[ "$TEST_CONTEXT" = "kind-$TEST_NAMESPACE" ]
printf '%s\n' "$NEW_WRITER" | grep -Eq '^[A-Za-z0-9./:_-]+@sha256:[a-f0-9]{64}$'
k() { kubectl --context "$TEST_CONTEXT" --request-timeout=15s -n "$TEST_NAMESPACE" "$@"; }
owned() { [ "$(k get namespace "$TEST_NAMESPACE" -o jsonpath='{.metadata.uid}')" = "$TEST_NAMESPACE_UID" ]; }
client() { k exec guard-client -- "$@"; }
post() {
  client curl -qfsS --noproxy '*' --connect-timeout 2 --max-time 7 --config /auth/http \
    -H 'Content-Type: application/json' --data "$3" "http://$1:8080/$2"
}
owned
logs=$(mktemp -d "${TMPDIR:-/tmp}/rhiza-roll.XXXXXXXX")
printf 'Evidence: %s\n' "$logs"
service() { k get svc rhiza-sql -o json | jq -ce '{uid:.metadata.uid,ip:.spec.clusterIP,selector:.spec.selector}'; }
svc=$(service)
id=$(printf '%s' "$svc" | jq -er '.selector["rhiza.mrchypark.dev/cluster-uid"]|select(length>0)')
cluster=$(k get rhizaclusters -o json | jq -er --arg id "$id" '
  .items|select(length==1)|.[0]|select(.metadata.uid==$id and .spec.replicas==3 and
    .spec.persistentVolume==null and .status.authority.generation==0 and .status.authority.transition==null)|.metadata.name')
dep=$(k get deployment -o json | jq -cer --arg id "$id" '
  [.items[]|select(any(.metadata.ownerReferences[]?;.uid==$id))] | select(length==1) | .[0] |
  select(.status.readyReplicas==3 and .status.updatedReplicas==3) | {uid:.metadata.uid,name:.metadata.name,image:.spec.template.spec.containers[0].image}')
name=$(printf '%s' "$dep" | jq -er '.name')
image=$(printf '%s' "$dep" | jq -er '.image')
[ "$image" != "$NEW_WRITER" ]
snapshot() {
  k get pods -l "rhiza.mrchypark.dev/cluster-uid=$id" -o json | jq -ce '
    [.items[] | {name:.metadata.name,uid:.metadata.uid,ip:.status.podIP,image:.spec.containers[0].image,
      guarded:any(.spec.containers[0].env[]?;.name=="RHIZA_GENERATION_GUARD" and (.value|endswith("-v1"))),
      terminating:(.metadata.deletionTimestamp!=null),
      ready:(.metadata.deletionTimestamp==null and any(.status.conditions[]?;.type=="Ready" and .status=="True")),
      restarts:.status.containerStatuses[0].restartCount}]|sort_by(.uid)'
}
snapshot > "$logs/before"
jq -e --arg img "$image" 'length==3 and all(.[];.image==$img and .ready and .guarded and .restarts==0)' "$logs/before" >/dev/null
# No uniqueness constraint: a duplicate execution must be observable.
post rhiza-sql execute '{"request_id":"roll-create","sql":"CREATE TABLE rollout(seq INTEGER NOT NULL)"}' |
  jq -e '.status=="committed" and .slot>0' >/dev/null
work=$(client mktemp -d /tmp/rhiza-roll.XXXXXXXX)
printf '%s\n' "$work" | grep -Eq '^/tmp/rhiza-roll[.][a-zA-Z0-9]+$'
# Both clocks use monotonic Linux uptime in the same client Pod (10ms resolution).
mark() {
  # shellcheck disable=SC2016 # Interpreted by the isolated in-Pod shell.
  client sh -ec 'read -r now rest </proc/uptime
    echo "$2" > "$1/next"; mv "$1/next" "$1/phase"
    printf "%s\t%s\n" "$now" "$2"' sh "$work" "$1" >> "$logs/marks"
}
run() {
  # Independent first attempts, even on transport failure. A single fresh
  # connection per call exercises the Service rather than a sticky backend.
  kubectl --context "$TEST_CONTEXT" -n "$TEST_NAMESPACE" exec -i guard-client -- sh -se -- "$work" "$1" <<'LANE'
cd "$1"
i=0
while [ "$i" -lt 6000 ]; do
  phase=$(cat phase)
  [ "$phase" != stop ] || exit 0
  i=$((i+1))
  watermark=0
  if [ "$2" = execute ]; then
    body="{\"request_id\":\"roll-$i\",\"sql\":\"INSERT INTO rollout VALUES ($i)\"}"
  else
    [ ! -f ack ] || watermark=$(cat ack)
    body='{"sql":"SELECT COUNT(*),COUNT(DISTINCT seq),COALESCE(MAX(seq),0) FROM rollout","consistency":"linearizable"}'
  fi
  rc=0
  read -r start rest </proc/uptime
  code=$(curl -qsS --noproxy '*' --connect-timeout 2 --max-time 7 --config /auth/http \
    -H 'Content-Type: application/json' --data "$body" -o "$2.out" -w '%{http_code}' "http://rhiza-sql:8080/$2") || rc=$?
  read -r finish rest </proc/uptime
  result=null
  if [ "$code" = 200 ] && [ "$rc" = 0 ]; then
    result=$(cat "$2.out")
    if [ "$2" = execute ]; then echo "$i" > next-ack; mv next-ack ack; fi
  fi
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$phase" "$i" "$watermark" "$rc" "$code" "$start" "$finish" "$result"
  sleep 0.1
done
exit 1
LANE
}
report() {
  for lane in execute query; do
    summarize "$lane" "$logs/marks" < "$logs/$lane.tsv" > "$logs/$lane.json" || return 1
    cat "$logs/$lane.json"
  done
}
cleanup() {
  rc=$?
  trap - EXIT INT TERM HUP
  set +e
  if [ -n "$pids" ]; then
    if owned && mark stop; then
      snapshot > "$logs/last-pods"
    else
      rc=1
      for pid in $pids; do kill "$pid" 2>/dev/null; done
    fi
    for pid in $pids; do wait "$pid" || rc=1; done
    report || rc=1
  fi
  if [ "$rc" != 0 ]; then
    for f in authority changes marks; do
      if [ -s "$logs/$f" ]; then tail -n6 "$logs/$f" >&2; fi
    done
  fi
  exit "$rc"
}
pids=
trap cleanup EXIT
trap 'exit 1' INT TERM HUP
mark before
for lane in execute query; do
  run "$lane" > "$logs/$lane.tsv" &
  pids="$pids $!"
done
sleep 2
for lane in execute query; do [ -s "$logs/$lane.tsv" ]; done
owned
[ "$(service)" = "$svc" ]
mark pending
patch=$(k get rhizacluster "$cluster" -o json | jq -ce --arg id "$id" --arg old "$image" --arg new "$NEW_WRITER" '
  "/spec/workload/podTemplate/spec/containers/0/image" as $p |
  [{op:"test",path:"/metadata/uid",value:$id},{op:"test",path:$p,value:$old},
   {op:"add",path:"/metadata/annotations",value:((.metadata.annotations//{})+{"rhiza.mrchypark.dev/upgrade-strategy":"Rolling"})},
   {op:"replace",path:$p,value:$new}]')
k patch rhizacluster "$cluster" --type=json -p "$patch"
deadline=$(($(date +%s)+360))
while :; do
  [ "$(service)" = "$svc" ]
  k get rhizacluster "$cluster" -o json | jq -ce --arg id "$id" '
    select(.metadata.uid==$id and .status.authority.generation==0 and .status.authority.transition==null and
      .status.replicaStep==null and (.status.recoveryHistory//[])==[]) |
    {repair:.status.repair.state,roster:.status.appliedVoterIDs,
     pending:.status.authority.guardRolloutPending,committed:.status.authority.guardRollout}' >> "$logs/authority"
  snapshot > "$logs/current"
  cat "$logs/current" >> "$logs/pods"
  classify "$logs/before" "$NEW_WRITER" < "$logs/current" >> "$logs/changes"
  mark "$(tail -n1 "$logs/changes" | jq -er .phase)"
  jq -e '[.[] | select(.ready)] | length>=2' "$logs/current" >/dev/null
  if jq -se '[.[].pending|select(.!=null)]|unique|length==1' "$logs/authority" &&
    jq -se '.[-1] as $last | $last.pending==null and $last.committed!=null and
      [$last.committed]==([.[].pending|select(.!=null)]|unique)' "$logs/authority" &&
    jq -e --slurpfile old "$logs/before" --arg img "$NEW_WRITER" '
    length==3 and all(.[];.uid as $uid|.ready and .guarded and .restarts==0 and .image==$img and
      ($old[0]|map(.uid)|index($uid))==null)' "$logs/current" >/dev/null &&
    k get deployment "$name" -o json | jq -e --argjson before "$dep" --arg img "$NEW_WRITER" '
      .metadata.uid==$before.uid and .status.observedGeneration==.metadata.generation and
      .spec.template.spec.containers[0].image==$img and .status.updatedReplicas==3 and .status.readyReplicas==3' >/dev/null; then
    break
  fi
  if [ "$(date +%s)" -ge "$deadline" ]; then echo "rollout timed out" >&2; exit 1; fi
  sleep 0.5
done
mark after
sleep 2
mark stop
for pid in $pids; do wait "$pid"; done
pids=
[ "$(service)" = "$svc" ]
report
for lane in execute query; do accepted < "$logs/$lane.json"; done
n=$(jq -r '.total' "$logs/execute.json")
for pod in $(jq -r '.[].name' "$logs/current"); do
  k logs "$pod" -c sql | grep -Fx 'RHIZA_ROLLING_FIXTURE_REVISION=2' >/dev/null
  printf '%s revision=2\n' "$pod" >> "$logs/revisions"
done
for endpoint in rhiza-sql $(jq -r '.[].ip' "$logs/current"); do
  post "$endpoint" query '{"sql":"SELECT COUNT(*),COUNT(DISTINCT seq),MIN(seq),MAX(seq) FROM rollout","consistency":"linearizable"}' |
    jq -e --argjson n "$n" '.rows==[[$n,$n,1,$n]]' >/dev/null
done
printf 'PASS: Service stable, generation unchanged, all three Pod identities replaced with revision 2, %s unique writes\n' "$n"
