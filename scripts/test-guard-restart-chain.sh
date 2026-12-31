#!/bin/sh
# Synthetic receipts only. No Kubernetes, chaos injection, or timing samples.
set -eu
cd "$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
logs=$(mktemp -d)
trap 'rm -f "$logs"/*; rmdir "$logs"' EXIT
private=$logs
export writer=test namespace=ns nonce=test svc_uid=svc chaos_kind=podchaos query=test operator_pod=operator
export uid=old source_name=source target=new hop=ab durability=before-ack
# shellcheck source=/dev/null
. scripts/guard-restart-chain.sh

reject() {
  reason=$1
  shift
  if "$@" >/dev/null; then
    echo "accepted invalid evidence: $reason" >&2
    exit 1
  fi
}

digest=$(printf '%064d' 1)
reservation() {
  jq -n --arg mode "$durability" --arg digest "$digest" '
    {replicas:4,transition:{serviceUID:"svc",expectedGeneration:0,targetClusterUID:"new",
      targetAssignment:("guard-v1-"+$digest),operationID:("managed-"+$mode+"/v1/"+$digest)}} |
    if $mode=="async" then .transition+={guardVersion:"async-v1",durability:"async",
      acceptedUnpublishedTailLoss:true} else . end' | jq "$1" > "$private/source"
  chain_reservation
}
reservation . > "$logs/expected-reservation.json"
prior=2026-12-31T11:56:30Z
clock=2026-12-31T11:56:49.133666158Z
# Exercise lose_pair itself, including its diagnostic jq invocation. Stub
# only cluster operations, faults and delays; keep both admission gates.
# shellcheck disable=SC2329
(
  export baseline="$logs/old.json"
  printf '%s\n' '[{"uid":"x"},{"uid":"y"},{"uid":"z"}]' > "$baseline"
  stage() { [ "$1" = ab-reservation ]; }
  restart_roster() { printf '%s\n' '[{"running":true},{"running":true},{"running":true}]' > "$private/roster"; }
  kill_pair() { [ "${round:?}" -le 2 ]; }
  guard() { [ "$round" -eq 2 ]; }
  sleep() { [ "$1" = 1 ]; }
  observed=$prior
  after=$prior
  scale_calls=0
  race=reserved
  k() {
    case "$*" in
      "get rhizacluster source -o json")
        jq --argjson scaled "${scaled:?}" --argjson round "$round" --arg race "$race" '
          {metadata:{uid:"old",resourceVersion:(if $round==2 then "104" else "103" end)},
           spec:{replicas:(if $scaled then 4 else 3 end),automaticRecovery:"A",failureGraceSeconds:12},
           status:{bootstrapPlan:{durability:"before-ack",members:["x","y","z"]|map({podUID:.})},
             authority:{transition:(if $scaled or ($round==2 and $race=="reserved") then .transition else null end)}}}' \
          "$logs/expected-reservation.json" ;;
      "get svc rhiza-sql -o json")
        jq -n --arg clock "$observed" '
          {metadata:{uid:"svc",annotations:{"rhiza.mrchypark.dev/recovery-source":"old",
            "rhiza.mrchypark.dev/quorum-lost-since":$clock}},
           spec:{selector:{"rhiza.mrchypark.dev/cluster-uid":"old","rhiza.mrchypark.dev/generation":"0"}}}' ;;
      "scale rhizacluster/source "*)
        scale_calls=$((scale_calls+1))
        [ "$*" = "scale rhizacluster/source --current-replicas=3 --resource-version=104 --replicas=4" ] &&
          [ "$round" -eq 2 ] && [ "$race" != conflict ] && observed=$after ;;
      *) return 1 ;;
    esac
  }
  reject reserved-during-kill lose_pair
  [ "$scale_calls" -eq 0 ]
  race=conflict
  reject scale-conflict lose_pair
  [ "$scale_calls" -eq 1 ]
  [ "$scaled" = false ]
  race=none
  after=$clock
  reject changed-during-scale lose_pair
  observed=$prior
  after=$prior
  lose_pair
  [ "$scale_calls" -eq 3 ]
  jq -se --arg clock "$prior" '
    length==4 and .[0]==.[1] and .[2]==$clock and
    .[3]=={rounds:2,scaled:true,replicas:4,service_matches:true,transition_fields:(.[0].transition|keys)}' \
    "$logs/expected-reservation.json" "$logs/ab-reserved.json" "$logs/ab-suspect.json" "$logs/ab-admission.json" >/dev/null
)
reject wrong-service reservation '.transition.serviceUID="other"'
reject manual reservation '.transition.manual=true'
reject not-scaled reservation '.replicas=3'
reject wrong-version reservation '.transition.guardVersion="async-v1"'
durability=async
reject no-consent reservation 'del(.transition.acceptedUnpublishedTailLoss)'
reject wrong-mode reservation '.transition.durability="before-ack"'
reservation . > "$logs/ab-reserved.json"
op=$(jq -r .transition.operationID "$logs/ab-reserved.json")
printf '%s\n' '[{"uid":"a"},{"uid":"b"},{"uid":"c"}]' > "$logs/ab-new.json"

# shellcheck disable=SC2329 # Called by the sourced receipt checks.
k() {
  case "$1 $2" in
    "get rhizaclusters") jq "$filter" "$logs/clusters" ;;
    "get svc") jq "$filter" "$logs/service" ;;
    "logs pod/operator") sed "$edit" "$logs/events" ;;
    *) return 1 ;;
  esac
}
jq -n --arg digest "$digest" --arg op "$op" '
  {items:[{}, {metadata:{uid:"new",name:"replacement"},spec:{replicas:3,automaticRecovery:"A",failureGraceSeconds:12},
    status:{applicationInit:{plan:{assignmentID:("guard-v1-"+$digest)}},
      bootstrapPlan:{durability:"async",members:["a","b","c"]|map({podUID:.})},
      authority:{evidence:{Anchor:$digest}},
      recoveryHistory:[{sourceUID:"old",targetUID:"new",anchor:$digest,operationID:$op,
        completedAt:"2026-12-31T11:57:04Z"}]}}]}' > "$logs/clusters"
jq -n --arg digest "$digest" '
  {metadata:{uid:"svc",annotations:{"rhiza.mrchypark.dev/recovery-cutover":$digest}},
   spec:{selector:{"rhiza.mrchypark.dev/cluster-uid":"new","rhiza.mrchypark.dev/generation":"0"}}}' > "$logs/service"
filter='.spec.selector["rhiza.mrchypark.dev/generation"]="1"'
reject wrong-generation chain_switched
filter='.items[1].spec.replicas=4'
reject applied-proposal chain_target
filter='.items[1].spec.failureGraceSeconds=30'
reject default-grace chain_target
filter='.items[1].status.recoveryHistory[0].operationID="unrelated"'
reject wrong-history chain_target
filter='.items[1].status.authority.evidence={anchor:"incorrect"}'
reject missing-anchor chain_target
filter=.
chain_switched
chain_target
(
  hop='bc' uid=new target=third
  cp "$logs/ab-new.json" "$logs/bc-new.json"
  jq '.transition.targetClusterUID="third" | .transition.operationID|=sub("1$";"2")' \
    "$logs/ab-reserved.json" > "$logs/bc-reserved.json"
  successor='.items+=[.items[1]] | .items[2].metadata.uid="third" |
    .items[2].status.recoveryHistory |= .+[ (.[0] | .sourceUID="new" | .targetUID="third" |
      .operationID|=sub("1$";"2") | .completedAt="2026-12-31T11:58:04Z") ]'
  filter="$successor"
  chain_target
  filter="$successor | .items[2].spec.failureGraceSeconds=30"
  reject second-default-grace chain_target
  filter="$successor | .items[2].status.recoveryHistory[0].completedAt=\"2026-12-31T11:57:05Z\""
  reject rewritten-prefix chain_target
)

src="namespace=ns cluster=source uid=old"
incident="$src since=$clock grace_seconds=12 grace_source=cr"
success="$src target=replacement outcome=ok operation_id=$op anchor=$digest"
printf 'GUARD_RECOVERY_PHASE ts=%s phase=%s\n' \
  "$prior" "quorum_suspect_started $src since=$prior grace_seconds=12 grace_source=cr" \
  2026-12-31T11:56:31Z "quorum_suspect_reset $src previous_since=$prior" \
  "$clock" "quorum_suspect_started $incident" \
  2026-12-31T11:57:01.133666158Z "grace_expired $incident elapsed_ms=12000" \
  2026-12-31T11:57:02Z "fenced $success tip=6" \
  2026-12-31T11:57:03Z "cutover $success" \
  2026-12-31T11:57:04Z "manual_recovery_requested namespace=ns cluster=source uid=other" > "$logs/events"
# The first clock bracketed the scale proposal. Only the second, fresh
# incident reached grace after both victims restarted.
edit=''
chain_phases
jq -e '.observed and .resets==1 and (.original_clock|not) and .tip==6' "$logs/ab-phases.json" >/dev/null
edit='1,2d'
reject missing-scale-clock chain_phases
edit='2d'
reject unpaired-restart chain_phases
edit='3d'
reject reset-without-restart chain_phases
edit="3s/since=$clock/since=$prior/"
reject reused-clock chain_phases
edit='4s/01.133666158/01.133666157/'
reject early-expiry chain_phases
edit='3,4s/grace_seconds=12/grace_seconds=30/'
reject wrong-grace chain_phases
jq -e '.error=="invalid_start" and .events[2].grace==30 and .events[4].tip==6 and
  .events[4].bound_success and .events[5].bound_success' "$logs/ab-phases.json" >/dev/null
edit='3,4s/grace_source=cr/grace_source=profile/'
reject wrong-grace-source chain_phases
# Also qualify the single uninterrupted clock path and unrelated earlier resets.
printf '"%s"\n' "$clock" > "$logs/ab-suspect.json"
printf '"%s"\n' "$clock" > "$logs/ab-after-scale.json"
edit='7s/uid=other/uid=old/'
reject manual-attempt chain_phases
edit="2s/previous_since=$prior/previous_since=$clock/"
reject current-reset chain_phases
edit='2s/previous_since=/unknown=/'
reject missing-reset-clock chain_phases
edit='2s/previous_since=/unknown=/;1,2s/uid=old/uid=other/'
chain_phases
edit='4d'
reject no-grace chain_phases
edit="4s/since=$clock/since=$prior/"
reject stale-clock chain_phases
edit='4s/elapsed_ms=12000/elapsed_ms=11999/'
reject short-grace chain_phases
edit='4s/elapsed_ms=12000//'
reject missing-elapsed chain_phases
edit='5s/uid=old/uid=other/'
reject foreign-seal chain_phases
edit='6s/operation_id=/other=/'
reject foreign-cutover chain_phases
edit='6s/anchor=/other=/'
reject foreign-anchor chain_phases
edit=''
chain_phases

ack() {
  printf '{"status":"committed","slot":%s}\n' "$2" > "$logs/$1.json"
}
ack ack-create 3
ack ack-1 4
ack graph-ack-a 5
ack graph-ack-b 6
ack graph-ack-c 7
export graph='[["a"],["b"]]'
durability=before-ack
reject lost-before-ack chain_published 2>/dev/null
edit='5s/tip=6/tip=7/'
chain_phases
chain_published > "$logs/cut"
jq -e '.graph==[["a"],["b"],["c"]] and (.unpublished_tail|not)' "$logs/cut" >/dev/null
durability=async
edit='5s/tip=6/tip=5/'
chain_phases
reject missing-index-prerequisite chain_published 2>/dev/null
edit=''
chain_phases
chain_published > "$logs/cut"
jq -e '.graph==[["a"],["b"]] and .unpublished_tail' "$logs/cut" >/dev/null
graph=$(jq -c .graph "$logs/cut")
hop='bc'
ack ack-2 7
ack graph-ack-d 8
printf '%s\n' '{"tip":8}' > "$logs/bc-phases.json"
chain_published > "$logs/cut"
jq -e '.graph==[["a"],["b"],["d"]]' "$logs/cut" >/dev/null
printf '%s\n' '{"tip":7}' > "$logs/bc-phases.json"
chain_published > "$logs/cut"
jq -e '.graph==[["a"],["b"]] and .unpublished_tail' "$logs/cut" >/dev/null
ack ack-2 6
reject stale-slot chain_published
ack ack-2 8
reject duplicate-slot chain_published
echo "Guard restart chain oracles passed"
