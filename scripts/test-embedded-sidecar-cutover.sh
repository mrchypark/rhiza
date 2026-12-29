#!/bin/sh
# Functional test only, against a caller-owned disposable namespace. Caller
# provisions and removes a 3-voter NoPVC managed-embedded-app, stable rhiza-sql
# Service, in-namespace curl Pod "client" and two pinned sleep-capable images.
# Never use an application namespace: the script patches live cluster specs.
# For #640, a caller may hold the first recoveryHistory update with a CEL
# admission rule in a disposable API group, archive/delete the old parent
# after cutover, upgrade the controller, then remove the hold. Supply that
# archive via ORPHAN_PARENT_JSON only for this explicitly isolated test.
# Publish the archive at that path atomically when the operator is upgraded.
set -eu
: "${TEST_CONTEXT:?}" "${TEST_NAMESPACE:?}" "${TEST_NAMESPACE_UID:?}"
: "${SIDECAR_A:?}" "${SIDECAR_B:?}"
case "$TEST_NAMESPACE" in rhiza-side-?*) ;; *) exit 2 ;; esac
[ "$SIDECAR_A" != "$SIDECAR_B" ]
for image in "$SIDECAR_A" "$SIDECAR_B"; do
  printf '%s\n' "$image" | grep -Eq '^[a-zA-Z0-9./:_-]+@sha256:[0-9a-f]{64}$'
done
resource=rhizaclusters.${TEST_GROUP:-rhiza.mrchypark.dev}
k() { kubectl --context "$TEST_CONTEXT" --request-timeout=20s -n "$TEST_NAMESPACE" "$@"; }
owned() {
  [ "$(k get ns "$TEST_NAMESPACE" -o jsonpath='{.metadata.uid}')" = "$TEST_NAMESPACE_UID" ]
}
post() {
  k exec client -- curl -fsS --max-time 12 -H 'Content-Type: application/json' \
    --data "$2" "http://rhiza-sql:8080/$1"
}
rows() {
  post query '{"sql":"SELECT id FROM application_items ORDER BY id","consistency":"linearizable"}' |
    jq -e --argjson n "$1" '.columns==["id"] and has("rows") and
      (if .rows==null then [] else .rows end) == [range(0;$n)|[.]]' >/dev/null
}
active() {
  k get svc rhiza-sql -o json | jq -er '.spec.selector["rhiza.mrchypark.dev/cluster-uid"] | select(length>0)'
}
history_ready() {
  k get "$resource" "$cluster" -o json | jq -e --arg from "$previous" --arg to "$uid" --argjson n "$step" '
    .metadata.uid==$to and (.status.recoveryHistory|length)==$n and
    (.status.recoveryHistory[-1]|.sourceUID==$from and .targetUID==$to and .planned==true)' >/dev/null
}
adopt_orphan() {
  until [ -f "$ORPHAN_PARENT_JSON" ]; do
    [ "$(date +%s)" -lt "$deadline" ] || { echo "missing archived parent" >&2; exit 1; }
    sleep 2
  done
  owned
  [ "$(active)" = "$uid" ]
  jq -e --arg from "$previous" --arg to "$uid" --arg ns "$TEST_NAMESPACE" '
    .metadata.namespace==$ns and .metadata.uid==$from and
    .status.authority.transition.targetClusterUID==$to' "$ORPHAN_PARENT_JSON" >/dev/null
  parent=$(jq -er '.metadata.name' "$ORPHAN_PARENT_JSON")
  live=$(k get "$resource" "$parent" --ignore-not-found -o name)
  [ -z "$live" ]
  k get "$resource" "$cluster" -o json | jq -e '.status.recoveryHistory==null' >/dev/null
  k create secret generic "rhiza-orphan-$uid" --from-file="parent.json=$ORPHAN_PARENT_JSON" --dry-run=client -o json |
    jq '.immutable=true' | k create -f -
  k annotate service rhiza-sql "rhiza.mrchypark.dev/adopt-orphan-uid=$uid"
}
ready() {
  uid=$(active) || return 1
  [ "$uid" != "$previous" ] || return 1
  # The first structural edit must follow the verified genesis record.
  cluster=$(k get "$resource" -o json | jq -er --arg uid "$uid" --argjson step "$step" '
    .items[]|select(.metadata.uid==$uid and .spec.replicas==3 and .spec.persistentVolume==null and
      ($step>0 or ((.status.guardSourceIdentity // "")|test("^[0-9a-f]{64}$"))) and
      .status.authority.transition==null and .status.authority.generation==0)|.metadata.name') || return 1
  k get pods -l "rhiza.mrchypark.dev/cluster-uid=$uid" -o json |
    jq -e --arg image "$side" --arg primary "$primary" '
    .items | length==3 and all(.[];
      .metadata.deletionTimestamp==null and .spec.containers[0].image==$primary and
      (.spec.containers[1:] | map([.name,.image]))==(if $image=="" then [] else [["observer",$image]] end) and
      (.status.containerStatuses|length)==(.spec.containers|length) and
      all(.status.containerStatuses[]; .ready and .state.running!=null))' >/dev/null || return 1
  rows "$step"
}
owned
previous=
step=0
initial=$(active)
primary=$(k get "$resource" -o json | jq -er --arg uid "$initial" '
  .items[]|select(.metadata.uid==$uid)|.spec.workload.podTemplate.spec.containers|select(length==1)|.[0].image')
for side in "" "$SIDECAR_A" "$SIDECAR_B" ""; do
  if [ "$step" -gt 0 ]; then
    owned
    [ "$(active)" = "$previous" ]
    patch=$(jq -cn --arg id "$previous" --arg image "$side" --argjson n "$step" '
      "/spec/workload/podTemplate/spec/containers" as $c |
      [{op:"test",path:"/metadata/uid",value:$id},
       (if $n==1 then {op:"add",path:($c+"/-"),value:{name:"observer",image:$image,command:["sleep","1800"],
         resources:{requests:{cpu:"5m",memory:"8Mi"},limits:{cpu:"50m",memory:"32Mi"}}}}
        elif $n==2 then {op:"replace",path:($c+"/1/image"),value:$image}
        else {op:"remove",path:($c+"/1")} end)]')
    k patch "$resource" "$cluster" --type=json -p "$patch"
  fi
  deadline=$(($(date +%s)+180))
  until ready; do
    [ "$(date +%s)" -lt "$deadline" ] || { echo "cutover $step timed out" >&2; exit 1; }
    sleep 2
  done
  if [ "$step" -gt 0 ]; then
    if [ "$step" -eq 1 ] && [ -n "${ORPHAN_PARENT_JSON:-}" ]; then
      adopt_orphan
    fi
    until history_ready; do
      [ "$(date +%s)" -lt "$deadline" ] || { echo "history $step timed out" >&2; exit 1; }
      sleep 2
    done
    if [ "$step" -eq 1 ] && [ -n "${ORPHAN_PARENT_JSON:-}" ]; then
      k patch service rhiza-sql --type=json -p "$(jq -nc --arg uid "$uid" '
        "/metadata/annotations/rhiza.mrchypark.dev~1adopt-orphan-uid" as $path |
        [{op:"test",path:$path,value:$uid},{op:"remove",path:$path}]')"
      k delete secret "rhiza-orphan-$uid"
    fi
  fi
  # Never re-submit a write on an ambiguous result.
  post execute "{\"request_id\":\"side-$step\",\"sql\":\"INSERT INTO application_items (id,value) VALUES ($step,'side')\"}" |
    jq -e '.status=="committed" and .rows_affected==1' >/dev/null
  step=$((step+1))
  rows "$step"
  [ "$(active)" = "$uid" ]
  printf 'active=%s uid=%s ready=3 rows=%s sidecar=%s\n' "$cluster" "$uid" "$step" "${side:-none}"
  previous=$uid
done
