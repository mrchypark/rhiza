#!/bin/sh
# Functional test on a fresh disposable namespace only. The caller owns setup
# and teardown. Requires the managed-reference GuardOnly fixture, its immutable
# /auth/http in guard-client, and a second compatible, digest-pinned image.
set -eu
umask 077
summarize() {
  jq -Rse --arg lane "$1" '
    split("\n") | map(select(length>0) | split("\t") |
      {phase:.[0],i:(.[1]|tonumber),min:(.[2]|tonumber),rc:.[3],http:.[4],body:(.[5]|fromjson)}) |
    def slot: type=="number" and .>0 and .==floor;
    def pass: .rc=="0" and .http=="200" and
      (if $lane=="execute" then
        .body.status=="committed" and (.body.slot|slot) and (.body.retry_through_slot|slot) and
        .body.retry_through_slot>=.body.slot and .body.rows_affected==1
       else .body.rows[0][0] as $n | ($n|type)=="number" and $n>=.min and .body.rows==[[$n,$n,$n]] end);
    {lane:$lane,total:length,failures:map(select(pass|not)|del(.body)),
      phases:(group_by(.phase)|map({key:.[0].phase,value:length})|from_entries),
      consecutive:(map(.i)==[range(1;length+1)])}'
}
if [ "${1:-}" = --self-test ]; then
  printf '%s\n' 'before 1 0 0 200 {"rows":[[1,1,1]]}' 'during 2 2 0 200 {"rows":[[1,1,1]]}' \
    'during 3 2 0 503 null' 'after 4 2 0 200 {"rows":[[3,2,2]]}' |
    tr ' ' '\t' | summarize query | jq -e '.consecutive and (.failures|map(.i))==[2,3,4]' >/dev/null
  printf '%s\n' 'before 1 0 0 200 {"status":"committed","slot":2,"retry_through_slot":9,"rows_affected":1}' \
    'during 2 0 28 000 null' 'after 4 0 0 200 {"status":"rejected"}' |
    tr ' ' '\t' | summarize execute | jq -e '(.consecutive|not) and (.failures|map(.i))==[2,4]' >/dev/null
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
# shellcheck disable=SC2016 # Interpreted by the isolated in-Pod shell.
mark() { client sh -ec 'echo "$2" > "$1/next"; mv "$1/next" "$1/phase"' sh "$work" "$1"; }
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
  code=$(curl -qsS --noproxy '*' --connect-timeout 2 --max-time 7 --config /auth/http \
    -H 'Content-Type: application/json' --data "$body" -o "$2.out" -w '%{http_code}' "http://rhiza-sql:8080/$2") || rc=$?
  result=null
  if [ "$code" = 200 ] && [ "$rc" = 0 ]; then
    result=$(cat "$2.out")
    if [ "$2" = execute ]; then echo "$i" > next-ack; mv next-ack ack; fi
  fi
  printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$phase" "$i" "$watermark" "$rc" "$code" "$result"
  sleep 0.1
done
exit 1
LANE
}
cleanup() {
  rc=$?
  trap - EXIT INT TERM HUP
  if owned; then mark stop || rc=1; else rc=1; fi
  for pid in $pids; do wait "$pid" || rc=1; done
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
mark during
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
  sleep 1
done
mark after
sleep 2
mark stop
for pid in $pids; do wait "$pid"; done
pids=
[ "$(service)" = "$svc" ]
for lane in execute query; do
  summarize "$lane" < "$logs/$lane.tsv" > "$logs/$lane.json"
  cat "$logs/$lane.json"
done
jq -se 'all(.[];.failures==[] and .consecutive and .phases.before>0 and .phases.during>0 and .phases.after>0)' \
  "$logs/execute.json" "$logs/query.json" >/dev/null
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
