#!/bin/sh
# Shared first-attempt SQL stream for compatible rolling and BlueGreen deployments.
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
       maxResponseMs:([.[] | .finish-.start]|max),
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
k() { kubectl --context "$TEST_CONTEXT" --request-timeout=15s -n "$TEST_NAMESPACE" "$@"; }
owned() { [ "$(k get namespace "$TEST_NAMESPACE" -o jsonpath='{.metadata.uid}')" = "$TEST_NAMESPACE_UID" ]; }
client() { k exec guard-client -- "$@"; }
post() {
  client curl -qfsS --noproxy '*' --connect-timeout 2 --max-time 7 --config /auth/http \
    -H 'Content-Type: application/json' --data "$3" "http://$1:8080/$2"
}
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
  kubectl --context "$TEST_CONTEXT" -n "$TEST_NAMESPACE" exec -i guard-client -- sh -se -- "$work" "$1" "${2:-rhiza-sql}" "${3:-7}" <<'LANE'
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
  code=$(curl -qsS --noproxy '*' --connect-timeout 2 --max-time "$4" --config /auth/http \
    -H 'Content-Type: application/json' --data "$body" -o "$2.out" -w '%{http_code}' "http://$3:8080/$2") || rc=$?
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
