#!/bin/sh
# Deterministic fixtures only. No cluster access, faults, or timing samples.
set -eu
cd "$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
logs=$(mktemp -d)
trap 'rm -f "$logs"/*; rmdir "$logs"' EXIT
private=$logs
export scenario=handoff-async durability=async
export uid=old svc_uid=service target=new nonce=test old_ips=test namespace=test
# shellcheck source=/dev/null
. scripts/guard-async-timing.sh

reject() {
  reason=$1
  shift
  if "$@" >/dev/null; then
    echo "accepted invalid evidence: $reason" >&2
    exit 1
  fi
}

# Exercise the real log parser including uid selection and nanoseconds.
k() {
  printf '%s\n' \
    'GUARD_RECOVERY_PHASE ts=1970-01-01T00:00:01Z phase=quorum_suspect_started uid=old since=1970-01-01T00:00:01Z grace_seconds=15' \
    'GUARD_RECOVERY_PHASE ts=1970-01-01T00:00:05Z phase=quorum_suspect_reset uid=old previous_since=1970-01-01T00:00:01Z' \
    'GUARD_RECOVERY_PHASE ts=1970-01-01T00:00:13Z phase=quorum_suspect_started uid=old since=1970-01-01T00:00:12.123456789Z grace_seconds=15' \
    'GUARD_RECOVERY_PHASE ts=1970-01-01T00:00:18Z phase=quorum_suspect_reset uid=other previous_since=1970-01-01T00:00:12.123456789Z' \
    'GUARD_RECOVERY_PHASE ts=1970-01-01T00:00:19.5Z phase=quorum_suspect_reset uid=old previous_since=1970-01-01T00:00:12.123456789Z'
}
printf '10\n' > "$logs/transient-start"
short_fault=short-test
printf %s fault-uid > "$private/$short_fault.owned"
printf '%s\n' '{"uid":"fault-uid","at":14}' > "$logs/transient-injected.json"
printf '%s\n' '{"uid":"fault-uid"}' > "$logs/$short_fault-AllRecovered.json"
printf '18\n' > "$logs/transient-recovered"
printf '35\n' > "$logs/transient-end"
guard_phases > "$logs/parsed"
transient() {
  jq "$1" "$logs/parsed" > "$logs/transient-phases.json"
  transient_summary
}
transient . > "$logs/result"
jq -e '.started==1 and .reset==1 and .since=="1970-01-01T00:00:12.123456789Z"' "$logs/result" >/dev/null
reject empty transient '[]'
reject stale transient '.[:2]'
reject unmatched transient '.[3].previous_since=.[0].since'
reject reversed transient 'reverse'
reject missing-reset transient '.[:3]'
reject stale-clock transient '.[2].since=.[0].since | .[3].previous_since=.[0].since'
reject missing-clock transient 'del(.[2].since)'
reject completed-before-injection transient '.[3].ts="1970-01-01T00:00:13.5Z"'
reject started-after-healing transient '.[2].ts="1970-01-01T00:00:19Z"'
printf '%s\n' '{"uid":"fault-uid","at":11}' > "$logs/transient-injected.json"
transient . >/dev/null
printf '%s\n' '{"uid":"other","at":11}' > "$logs/transient-injected.json"
reject foreign-injection transient .
printf '%s\n' '{"uid":"fault-uid"}' > "$logs/transient-injected.json"
reject missing-injection-time transient .

printf '100\n' > "$logs/injection-start"
printf '115\n' > "$logs/first-kv-success"
printf '%s\n' '[{"uid":"a"},{"uid":"b"},{"uid":"c"}]' > "$logs/new.json"
jq -n '[range(4)|{n:30}]' > "$logs/kv-summary.json"
printf '%s\n' '{"ts":101,"uid":"new","kind":"ADDED"}' > "$logs/rhizaclusters.jsonl"
printf '%s\n' '{"ts":90,"uid":"service","kind":"ADDED","selected":"old","generation":"0"}' \
  '{"ts":110,"uid":"service","kind":"MODIFIED","selected":"new","generation":"0"}' > "$logs/services.jsonl"
pods() {
  jq -cn '[{ts:102,uid:"a"},{ts:103,uid:"b"},{ts:104,uid:"c"},
    {ts:105,uid:"a",ready:false},{ts:107,uid:"a"},{ts:108,uid:"b"}] |
    map({cluster:"new",generation:"0",kind:"MODIFIED",ready:true}+.)' |
    jq -c "($1)[]" > "$logs/pods.jsonl"
  timing_summary
}
pods . > "$logs/result"
jq -e '.all_ready_to_selector_ms==3000 and .request_to_target_cr_ms==1000 and
  .selector_to_observed_kv_success_ms==5000' "$logs/result" >/dev/null
reject absent pods '[]'
reject flap pods '.[:4]'
reject late-ready pods '.[:5] | .[4].ts=111'
reject deleted pods '.[5].kind="DELETED"'
reject wrong-roster pods '.[2].uid="x"'
reject wrong-generation pods '.[2].generation="1"'
reject out-of-order pods '.[5].ts=106'
reject pre-creation pods '.[0].ts=100'
reject missing-time pods 'del(.[1].ts)'
reject negative-time pods '.[0].ts=-1'
printf '109\n' > "$logs/first-kv-success"
reject negative-latency pods .
: > "$logs/first-kv-success"
reject missing-success pods .

# Retry one unavailable response. A bad first 200 must fail even though
# another attempt would return exactly the expected published value.
wait_for() {
  shift
  "$@" || "$@" || "$@"
}
http() {
  attempts=$((attempts+1))
  case "$attempts" in
    1) return 1 ;;
    2) printf '%s\n' "$first_reply" > "$private/body" ;;
    *) printf '%s\n' "$correct" > "$private/body" ;;
  esac
}
exercise_response() {
  attempts=0
  first_reply=$1
  first_kv_response || exit 1
  [ "$attempts" = 2 ] || exit 1
  verify_first_kv
}

# SQL/Graph occupy slots 1..5. KV ACKs at 7,9,...,65 are not a publication oracle.
printf '%s\n' '{"transition":{"operationID":"managed-async/v1/test"}}' > "$logs/reserved.json"
jq -cn 'range(1;6)|{slot:.}' > "$private/baseline-acks.jsonl"
jq -cn 'range(1;31)|{i:.,slot:(5+2*.)}' > "$logs/kv-acks.jsonl"
cut() {
  jq -n --arg tip "$1" --arg op "${2:-test}" \
    '[{phase:"fenced",operation_id:("managed-async/v1/"+$op),outcome:"ok",tip:$tip}]' > "$logs/guard-phases.json"
  published_kv
}
get_value() {
  jq -n --arg i "$1" 'if $i=="missing" then {found:false}
    else {found:true,value:(("before-"+$i)|@base64)} end' > "$private/body"
  verify_first_kv
}
cut 65 > "$logs/published-kv.json"
get_value 30
correct=$(cat "$private/body")
exercise_response "$correct"
reject empty-value exercise_response '{"found":true}'
reject malformed-response exercise_response '{}'
reject empty-body exercise_response ''
reject multiple-responses exercise_response "{} $correct"
reject broken-json exercise_response '{' 2>"$logs/parse-error"
reject lost-published get_value 29
cut 62 > "$logs/published-kv.json"
get_value 28
reject unpublished-tail get_value 30
reject missing-published get_value missing
cut 5 > "$logs/published-kv.json"
get_value missing
reject unexpected-tail get_value 1
reject foreign-cut cut 65 other
printf '[]\n' > "$logs/guard-phases.json"
reject missing-cut published_kv
reject uncovered-baseline cut 4 2> "$logs/error"
grep -q "sealed cut does not cover SQL/Graph test prerequisites" "$logs/error"
echo 'Guard handoff oracles passed'
