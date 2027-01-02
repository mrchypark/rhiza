#!/bin/sh
# Functional, not a throughput benchmark. Only the caller's disposable Kind
# cluster, real GuardOnly BeforeAck reference Pods, and in-cluster HTTP traffic.
set -eu
umask 077
# shellcheck source=scripts/test-guard-traffic.sh
. scripts/test-guard-traffic.sh

accepted_traffic() {
  jq -e '.consecutive and .errors==0 and .attempts==.successes and .phases.before.successes>=2 and
    .phases.prepare.successes>=2 and .phases.after.successes>=2 and .maxResponseMs<200000' >/dev/null
}
accepted_gate() {
  jq -se '.[0].phase=="blue" and .[-1].phase=="green" and .[-1].pending==0 and
    any(.[];(.phase=="draining" or .phase=="drained") and .pending>=2) and
    .[-1].queued>=2 and .[-1].forwarded>0 and
    ([.[].phase]|map(if .=="blue" then 0 elif .=="draining" then 1 elif .=="drained" then 2
      elif .=="green" then 3 else error("unexpected gate state") end)|.==sort)' >/dev/null
}
if [ "${1:-}" = --self-test ]; then
  good='{"phase":"blue","pending":0}
{"phase":"drained","pending":2}
{"phase":"green","pending":0,"queued":2,"forwarded":12}'
  printf '%s\n' "$good" | accepted_gate
  if printf '%s\n' "$good" | sed '/drained/d' | accepted_gate; then exit 1; fi
  if printf '%s\n' "$good" | sed '2a\
{"phase":"blue"}' | accepted_gate; then exit 1; fi
  ok='{"consecutive":true,"attempts":6,"successes":6,"errors":0,"maxResponseMs":5000,
       "phases":{"before":{"successes":2},"prepare":{"successes":2},"after":{"successes":2}}}'
  printf '%s' "$ok" | accepted_traffic
  for bad in '.errors=1' '.consecutive=false' '.maxResponseMs=200001' '.phases.prepare.successes=0'; do
    if printf '%s' "$ok" | jq "$bad" | accepted_traffic; then exit 1; fi
  done
  exit 0
fi

: "${TEST_CONTEXT:?}" "${TEST_NAMESPACE:?}" "${TEST_NAMESPACE_UID:?}" "${NEW_WRITER:?}" "${TMPDIR:?}"
printf '%s\n' "$TEST_NAMESPACE" | grep -Eq '^rhiza-guard-[0-9]+-[0-9]+$'
[ "$TEST_CONTEXT" = "kind-$TEST_NAMESPACE" ] && [ "${NEW_WRITER%@*}" = "localhost/$TEST_NAMESPACE-next" ] || exit 2
printf '%s\n' "${NEW_WRITER#*@}" | grep -Eq '^sha256:[a-f0-9]{64}$'
owned
logs=$(mktemp -d "$TMPDIR/rhiza-livebg.XXXXXXXX")
printf 'Live deployment evidence: %s\n' "$logs"
backend() {
  k get svc rhiza-sql -o json | jq -ce '
    select(.spec.selector["rhiza.mrchypark.dev/generation"]=="0") |
    {uid:.metadata.uid,ip:.spec.clusterIP,cluster:.spec.selector["rhiza.mrchypark.dev/cluster-uid"]}'
}
svc=$(backend)
id=$(printf '%s' "$svc" | jq -er '.cluster|select(length>0)')
cluster=$(k get rhizaclusters -o json | jq -er --arg id "$id" '
  .items|select(length==1)|.[0]|select(.metadata.uid==$id and .spec.replicas==3 and
    .spec.persistentVolume==null and .status.authority.transition==null)|.metadata.name')
image=$(k get rhizacluster "$cluster" -o jsonpath='{.spec.workload.podTemplate.spec.containers[0].image}')
[ "${image%@*}" = "localhost/$TEST_NAMESPACE-reference" ]
gate=rhiza-handoff
# The fixed Service pointing to the gateway remains available while the
# operator changes the selector of the backend Service. No namespace-wide
# ConfigMap updates; only the two participants may update this one record.
jq -n --arg image "$image" --arg ns "$TEST_NAMESPACE" --arg gate "$gate" --argjson svc "$svc" '
  def obj($k;$n):{kind:$k,apiVersion:"v1",metadata:{name:$n}};
  def rbac($k;$n):obj($k;$n)+{apiVersion:"rbac.authorization.k8s.io/v1"};
  def rule($resource;$name;$verbs):{apiGroups:[""],resources:[$resource],resourceNames:[$name],verbs:$verbs};
  def binding($name;$sa):rbac("RoleBinding";$name)+{
    roleRef:{apiGroup:"rbac.authorization.k8s.io",kind:"Role",name:$name},
    subjects:[{kind:"ServiceAccount",name:$sa,namespace:$ns}]};
  rule("configmaps";"rhiza-sql-handoff";["get","update"]) as $control |
  {apiVersion:"v1",kind:"List",items:[
    obj("ConfigMap";"rhiza-sql-handoff")+{data:{serviceUID:$svc.uid,sourceUID:$svc.cluster}},
    obj("ServiceAccount";$gate),
    rbac("Role";$gate)+{rules:[$control,rule("services";"rhiza-sql";["get"]),
      {apiGroups:[""],resources:["pods"],verbs:["list"]}]},
    binding($gate;$gate),
    rbac("Role";"operator-handoff")+{rules:[$control]},
    binding("operator-handoff";"rhiza-operator"),
    obj("Service";$gate)+{spec:{selector:{app:$gate},ports:[{port:8080}]}},
    obj("Pod";$gate)+{metadata:{name:$gate,labels:{app:$gate}},spec:{
      serviceAccountName:$gate,restartPolicy:"Never",activeDeadlineSeconds:900,
      securityContext:{runAsNonRoot:true,seccompProfile:{type:"RuntimeDefault"}},
      containers:[{name:"gateway",image:$image,imagePullPolicy:"IfNotPresent",
        securityContext:{allowPrivilegeEscalation:false,capabilities:{drop:["ALL"]}},
        env:[{name:"POD_NAMESPACE",valueFrom:{fieldRef:{fieldPath:"metadata.namespace"}}}],
        args:["serve-handoff-gateway","--listen=0.0.0.0:8080","--service=rhiza-sql",
          "--service-uid="+$svc.uid,"--source-uid="+$svc.cluster,"--wait=180s","--max-pending=128"],
        readinessProbe:{httpGet:{port:8080,path:"/readyz"},periodSeconds:1}}]}}
  ]}' | k create --validate=strict -f -
kubectl --context "$TEST_CONTEXT" -n "$TEST_NAMESPACE" wait --for=condition=Ready "pod/$gate" --timeout=90s
ready_deadline=$(($(date +%s)+15))
until client curl -qfsS --noproxy '*' --connect-timeout 1 --max-time 2 "http://$gate:8080/readyz" >/dev/null 2>&1; do
  [ "$(date +%s)" -lt "$ready_deadline" ] || { echo "handoff Service $gate not reachable" >&2; exit 1; }
  sleep 0.25
done
gateway() {
  k get pod "$gate" -o json | jq -ce '
    select(.status.containerStatuses[0].restartCount==0 and .status.containerStatuses[0].ready) |
    {uid:.metadata.uid,id:.status.containerStatuses[0].containerID}'
}
gate_pod=$(gateway)
status() {
  client curl -qfsS --noproxy '*' --connect-timeout 2 --max-time 5 "http://$gate:8080/handoff/status" |
    jq -ce '{phase,pending,queued,forwarded}' >> "$logs/gateway"
}
status
jq -e '.phase=="blue"' "$logs/gateway" >/dev/null
post "$gate" execute '{"request_id":"roll-create","sql":"CREATE TABLE rollout(seq INTEGER NOT NULL)"}' |
  jq -e '.status=="committed" and .slot>0' >/dev/null
work=$(client mktemp -d /tmp/rhiza-livebg.XXXXXXXX)
printf '%s\n' "$work" | grep -Eq '^/tmp/rhiza-livebg[.][a-zA-Z0-9]+$'
pids=
cleanup() {
  rc=$?
  trap - EXIT INT TERM HUP
  set +e
  if [ -n "$pids" ]; then
    if owned; then mark stop; fi
    for pid in $pids; do kill "$pid" 2>/dev/null; wait "$pid"; done
    report
  fi
  if [ "$rc" != 0 ]; then
    for f in gateway service marks; do
      if [ -s "$logs/$f" ]; then tail -n5 "$logs/$f" >&2; fi
    done
  fi
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 1' INT TERM HUP
mark before
for lane in execute query; do
  run "$lane" "$gate" 200 > "$logs/$lane.tsv" &
  pids="$pids $!"
done
sleep 2
for lane in execute query; do [ -s "$logs/$lane.tsv" ]; done
owned
[ "$(backend)" = "$svc" ]
patch=$(k get rhizacluster "$cluster" -o json | jq -ce --arg id "$id" --arg old "$image" --arg new "$NEW_WRITER" '
  "/spec/workload/podTemplate/spec/containers/0/image" as $p |
  [{op:"test",path:"/metadata/uid",value:$id},{op:"test",path:$p,value:$old},
   {op:"add",path:"/metadata/annotations",value:((.metadata.annotations//{})+{"rhiza.mrchypark.dev/upgrade-strategy":"LiveBlueGreen"})},
   {op:"replace",path:$p,value:$new}]')
k patch rhizacluster "$cluster" --type=json -p "$patch"
mark prepare
deadline=$(($(date +%s)+360))
burst=false
while :; do
  backend | jq -ce --argjson old "$svc" 'select(.uid==$old.uid and .ip==$old.ip)' >> "$logs/service"
  status
  phase=$(tail -n1 "$logs/gateway" | jq -er '.phase')
  case "$phase" in
    blue) ;;
    draining|drained)
      if [ "$burst" = false ]; then
        mark handoff
        burst=true
        for i in 1 2 3 4; do
          kubectl --context "$TEST_CONTEXT" -n "$TEST_NAMESPACE" exec guard-client -- \
            curl -qfsS --noproxy '*' --connect-timeout 2 --max-time 200 --config /auth/http \
              -H 'Content-Type: application/json' --data '{"sql":"SELECT id FROM guard_ci","consistency":"linearizable"}' \
              "http://$gate:8080/query" > "$logs/burst-$i.json" &
          pids="$pids $!"
        done
      fi
      ;;
    green) break ;;
    *) exit 1 ;;
  esac
  if [ "$(date +%s)" -ge "$deadline" ]; then echo "live handoff timed out" >&2; exit 1; fi
  sleep 0.25
done
mark after
sleep 2
mark stop
for pid in $pids; do wait "$pid"; done
pids=
report
for lane in execute query; do accepted_traffic < "$logs/$lane.json"; done
for i in 1 2 3 4; do jq -e '.rows==[[1]]' "$logs/burst-$i.json" >/dev/null; done
[ "$(gateway)" = "$gate_pod" ]
status
accepted_gate < "$logs/gateway"
target=$(backend | jq -er --argjson old "$svc" 'select(.uid==$old.uid and .ip==$old.ip and .cluster!=$old.cluster) | .cluster')
jq -se --arg a "$id" --arg b "$target" 'map(.cluster)|group_by(.)|length==2 and
  (map(.[0])|sort)==([$a,$b]|sort)' "$logs/service" >/dev/null
k get pods -l "rhiza.mrchypark.dev/cluster-uid=$target" -o json |
  jq -ce --arg img "$NEW_WRITER" '.items|select(length==3 and all(.[];
    .spec.containers[0].image==$img and .status.containerStatuses[0].ready and .status.containerStatuses[0].restartCount==0)) |
    map({name:.metadata.name,uid:.metadata.uid,ip:.status.podIP})' > "$logs/green"
for pod in $(jq -r '.[].name' "$logs/green"); do
  k logs "$pod" -c sql | grep -Fx 'RHIZA_ROLLING_FIXTURE_REVISION=2' >/dev/null
done
n=$(jq -er '.total' "$logs/execute.json")
for endpoint in "$gate" rhiza-sql $(jq -r '.[].ip' "$logs/green"); do
  post "$endpoint" query '{"sql":"SELECT seq FROM rollout ORDER BY seq","consistency":"linearizable"}' |
    jq -e --argjson n "$n" '.rows==[range(1;$n+1)|[.]]' >/dev/null
done
# Verify post-cutover successor lineage (status.recoveryHistory) and retired
# predecessor tracking (status.retired) are actually recorded by the operator.
target_cluster=$(k get rhizaclusters -o json | jq -er --arg id "$target" '.items[]|select(.metadata.uid==$id)|.metadata.name')
post_deadline=$(($(date +%s)+60))
while :; do
  if k get rhizacluster "$target_cluster" -o json | jq -e --arg src "$id" --arg dst "$target" '
      (.status.recoveryHistory // []) | any(.[]; .sourceUID==$src and .targetUID==$dst and .planned==true)' >/dev/null &&
     k get rhizacluster "$cluster" -o json | jq -e --arg dst "$target" '
      .status.retired.successorUID==$dst and ((.status.retired.retiredAt // "") | length > 0)' >/dev/null; then
    break
  fi
  if [ "$(date +%s)" -ge "$post_deadline" ]; then
    echo "post-cutover recoveryHistory or retired status not recorded" >&2
    k get rhizacluster "$target_cluster" -o jsonpath='{.status}' >&2; echo >&2
    k get rhizacluster "$cluster" -o jsonpath='{.status}' >&2; echo >&2
    exit 1
  fi
  sleep 1
done
printf 'PASS: live BlueGreen, different peer protocol, %s exact writes; queued reads and writes; recoveryHistory and retired status recorded\n' "$n"
