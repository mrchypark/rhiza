#!/bin/sh
# Functional test, one Docker-hosted Kubernetes node. No changes outside a
# fresh namespace except importing/removing a uniquely tagged test image.
# RHIZA_TEST_CONTEXT=... RHIZA_DOCKER_CONTEXT=... RHIZA_NODE_CONTAINER=... \
#   sh scripts/test-partition-learner.sh [--preflight|--run|--guard-run|--async-run]
# --guard-run requests one manual, guarded BeforeAck replacement by Service
# annotation. No traffic disruption, shared RBAC or CRD changes are required.
# --async-run permits loss of unpublished writes. Only the test application's
# operator probe pauses (45s); the old voters, quorum and network remain live.
set -eu
set +x
umask 077
cd "$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
# shellcheck source=/dev/null
. scripts/ha-managed-bootstrap-fixture.sh
: "${RHIZA_TEST_CONTEXT:?explicit local Kubernetes context required}"
: "${RHIZA_DOCKER_CONTEXT:?explicit local Docker context required}"
: "${RHIZA_NODE_CONTAINER:?Docker container running the Kubernetes node required}"
mode=${1:---preflight}
case "$mode" in --preflight|--run|--guard-run|--async-run|--scale-ci) ;; *) exit 2 ;; esac
guard=false
service=voters
durability=before-ack
automatic=OFF
if [ "$mode" = --async-run ]; then
  durability=async
  automatic=A
fi
version=$durability-guard-v1
if [ "$mode" = --guard-run ] || [ "$mode" = --async-run ]; then
  guard=true
  service=rhiza-sql
fi
operator=ghcr.io/mrchypark/rhiza-operator@sha256:c7e6734e26f7d94c9ae7294e41944fbb548de95f4be8f2d7645c718ae12c972a
gateway=ghcr.io/versity/versitygw@sha256:30292fc2eeacc67a36993b01f7a7a5e3361a19cced0e80c1d71cfa2a4b0a2499
client=curlimages/curl:8.12.1@sha256:94e9e444bcba979c2ea12e27ae39bee4cd10bc7041a472c4727a558e213744e6
if [ "$mode" = --scale-ci ]; then
  [ "${GITHUB_ACTIONS:-}" = true ] && [ "$RHIZA_TEST_CONTEXT" = "kind-partition-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT" ] || exit 2
  operator=${PARTITION_OPERATOR:?}
  gateway=floci/floci:2.3.0@sha256:e0b292df4dc9559b7b1bf4f51bdda4bb8e269276236438cd03cae661260ea8a9
fi
d() { docker --context "$RHIZA_DOCKER_CONTEXT" "$@"; }
ctl() { kubectl --context "$RHIZA_TEST_CONTEXT" --request-timeout=20s "$@"; }
ctr() { d exec -i "$node" ctr -n k8s.io "$@"; }
for tool in kubectl docker jq yq go; do command -v "$tool" >/dev/null; done
node=$(d inspect --type container -f '{{.Id}}' "$RHIZA_NODE_CONTAINER")
cluster=$(ctl get namespace kube-system -o jsonpath='{.metadata.uid}')
node_kube() {
  if [ "$mode" = --scale-ci ]; then set -- --kubeconfig=/etc/kubernetes/admin.conf "$@"; fi
  d exec "$node" kubectl --request-timeout=20s "$@"
}
[ -n "$cluster" ] && [ "$cluster" = "$(node_kube get namespace kube-system -o jsonpath='{.metadata.uid}')" ] ||
  { echo 'Kubernetes context does not match the local Docker node' >&2; exit 2; }
arch=$(ctl get nodes -o json | jq -er '.items | select(length==1) | .[0] |
  select(any(.status.conditions[]; .type=="Ready" and .status=="True")) |
  .status.nodeInfo.architecture | select(.=="arm64" or .=="amd64")')
ctl get crd rhizaclusters.rhiza.mrchypark.dev -o json | jq -e '
  .spec.versions[] | select(.name=="v1alpha2" and .served) |
  .schema.openAPIV3Schema.properties.spec.properties.workload.properties.podTemplate.properties.spec.properties.containers.items.properties |
  has("env") and has("ports") and has("readinessProbe")' >/dev/null
ctr version </dev/null >/dev/null
if [ "$mode" = --async-run ]; then
  ctl get crd rhizaclusters.rhiza.mrchypark.dev -o json | jq -e '
    .spec.versions[] | select(.name=="v1alpha2" and .served) |
    .schema.openAPIV3Schema.properties.status.properties.bootstrapPlan.properties.durability.enum |
    index("async")!=null' >/dev/null
fi
echo "Matched local Kubernetes node ($arch), containerd and installed CRD"
[ "$mode" != --preflight ] || exit 0
random() { od -An -N32 -tx1 /dev/urandom | tr -d ' \n'; }
suffix=$(random | cut -c1-16)
[ "${#suffix}" -eq 16 ]
ns="rhiza-partition-$suffix"
candidate="docker.io/library/$ns:local"
k() { ctl -n "$ns" "$@"; }
private=$(mktemp -d /tmp/rhiza-partition.XXXXXXXX)
ns_uid=''
built=''
imported=''
pinned=''
digest=''
ctr_digest() {
  ctr images ls </dev/null | awk -v ref="$1" '$1==ref {print $3}' | grep -E '^sha256:[0-9a-f]{64}$'
}
remove_import() {
  [ "$(ctr_digest "$1")" = "$digest" ] || { echo "Image identity changed, not deleting $1" >&2; return 1; }
  ctr images rm "$1" </dev/null || return 1
  ctr images ls -q </dev/null > "$private/check" && ! grep -Fxq "$1" "$private/check"
}
phase=build
owned() {
  [ -n "$ns_uid" ] && [ "$(ctl get namespace "$ns" -o jsonpath='{.metadata.uid}')" = "$ns_uid" ]
}
cleanup() {
  rc=$?
  trap - EXIT INT TERM HUP
  set +e
  if [ -n "$ns_uid" ]; then
    if owned; then
      if [ "$rc" -ne 0 ]; then k get pods -o wide >&2; fi
      ctl delete namespace "$ns" --wait=false || rc=1
      ctl --request-timeout=135s wait --for=delete namespace/"$ns" --timeout=120s || rc=1
      ctl get namespace "$ns" --ignore-not-found -o name > "$private/check" && [ ! -s "$private/check" ] || rc=1
    else
      echo "Namespace identity changed, not deleting $ns" >&2
      rc=1
    fi
  fi
  if [ -n "$pinned" ]; then remove_import "$pinned" || rc=1; fi
  if [ -n "$imported" ]; then remove_import "$candidate" || rc=1; fi
  if [ -n "$built" ]; then
    if [ "$(d image inspect -f '{{.Id}}' "$candidate")" = "$built" ]; then
      d image rm "$candidate" || rc=1
      d image ls -q "$candidate" > "$private/check" && [ ! -s "$private/check" ] || rc=1
    else
      echo "Image identity changed, not deleting $candidate" >&2
      rc=1
    fi
  fi
  case "$private" in /tmp/rhiza-partition.????????) rm -rf "$private" || rc=1 ;; *) rc=1 ;; esac
  echo "phase=$phase exit=$rc namespace=$ns candidate=$candidate"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
echo "namespace=$ns candidate=$candidate"
mkdir "$private/build"
out="$private/build/app"
(cd examples/partition-learner && CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -mod=readonly -o "$out" .)
d build --platform "linux/$arch" --provenance=false -t "$candidate" -f - "$private/build" <<'DOCKERFILE'
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --chmod=0555 app /app
ENTRYPOINT ["/app"]
DOCKERFILE
built=$(d image inspect -f '{{.Id}}' "$candidate")
d save "$candidate" -o "$private/image.tar"
ctr images ls -q </dev/null > "$private/check"
if grep -F "docker.io/library/$ns:" "$private/check" || grep -F "docker.io/library/$ns@" "$private/check"; then exit 1; fi
ctr images import - < "$private/image.tar"
imported=yes
digest=$(ctr_digest "$candidate")
app_image=$candidate
if [ "$guard" = true ]; then
  app_image="docker.io/library/$ns@$digest"
  # Depending on containerd, the local import may already add a digest alias.
  ctr images ls -q </dev/null > "$private/check"
  if ! grep -Fxq "$app_image" "$private/check"; then
    ctr images tag "$candidate" "$app_image" </dev/null
  fi
  pinned=$app_image
  [ "$(ctr_digest "$pinned")" = "$digest" ]
fi
phase=namespace
ns_uid=$(ctl create namespace "$ns" -o jsonpath='{.metadata.uid}')
owned
create() { owned && k create --validate=strict -f - -o name; }
create <<'YAML'
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: namespace-only
spec:
  podSelector: {}
  policyTypes: [Ingress]
  ingress:
    - from:
        - podSelector: {}
YAML
secret() { k create secret generic "$@" --dry-run=client -o json | jq '.immutable=true' | create; }
for f in admin access secret partition fixture; do
  random > "$private/$f"
  [ "$(wc -c < "$private/$f")" -eq 64 ]
done
printf 'aws-sigv4 = "aws:amz:us-east-1:s3"\nuser = "%s:%s"\n' "$(cat "$private/access")" "$(cat "$private/secret")" > "$private/s3"
printf 'header = "Authorization: Bearer %s"\n' "$(cat "$private/fixture")" > "$private/fixture-auth"
printf 'header = "Authorization: Bearer %s"\n' "$(cat "$private/partition")" > "$private/partition-auth"
secret gateway-auth --from-file="$private/access" --from-file="$private/secret"
secret test-client --from-file="$private/s3" --from-file="$private/fixture-auth" --from-file="$private/partition-auth"
secret partition --from-file="$private/partition"
secret fixture --from-file="$private/fixture"
phase=storage
jq -n --arg gw "$gateway" --arg client "$client" --arg mode "$mode" '
  def cred($key): {valueFrom:{secretKeyRef:{name:"gateway-auth",key:$key}}};
  def pod($name;$container;$volume): {apiVersion:"v1",kind:"Pod",metadata:{name:$name,labels:{app:$name}},spec:{
    automountServiceAccountToken:false,restartPolicy:"Never",activeDeadlineSeconds:900,
    securityContext:{runAsUser:65532,runAsGroup:65532,fsGroup:65532,runAsNonRoot:true,seccompProfile:{type:"RuntimeDefault"}},
    containers:[($container+{name:$name,securityContext:{allowPrivilegeEscalation:false,capabilities:{drop:["ALL"]}}})],volumes:[$volume]}};
  {apiVersion:"v1",kind:"List",items:[
    pod("versity";{image:$gw,args:["--port",":9000","--health","/_/health","posix","/data"],
       env:[({name:"ROOT_ACCESS_KEY"}+cred("access")),({name:"ROOT_SECRET_KEY"}+cred("secret"))],
       volumeMounts:[{name:"data",mountPath:"/data"}]};{name:"data",emptyDir:{}}),
    {apiVersion:"v1",kind:"Service",metadata:{name:"versity"},spec:{selector:{app:"versity"},ports:[{port:9000}]}},
    pod("test-client";{image:$client,command:["sleep","900"],volumeMounts:[{name:"auth",mountPath:"/auth",readOnly:true}]};
      {name:"auth",secret:{secretName:"test-client",defaultMode:288}})
  ]} | if $mode=="--scale-ci" then
    .items[0].spec = {automountServiceAccountToken:false,enableServiceLinks:false,
      containers:[{name:"floci",image:$gw,readinessProbe:{tcpSocket:{port:4566},periodSeconds:2}}]} |
    .items[1].spec.ports[0].targetPort=4566
  else . end' | create
k --request-timeout=160s wait --for=condition=Ready pod/versity pod/test-client --timeout=150s
curl_test() { k exec test-client -- curl -q -sS --noproxy '*' --connect-timeout 3 --max-time 15 "$@"; }
if [ "$mode" != --scale-ci ]; then
  curl_test --retry 6 --retry-connrefused --retry-delay 1 -f -o /dev/null http://versity:9000/_/health
fi
[ "$(curl_test -f --config /auth/s3 -X PUT -o /dev/null -w '%{http_code}' "http://versity:9000/$ns")" = 200 ]
phase=operator
profile_template=deploy/operator-managed/profile.example.json
if [ "$guard" = true ]; then
  profile_template=deploy/operator-managed/profile.nopvc.example.json
fi
jq --arg init "$operator" --arg bucket "$ns" --argjson guard "$guard" --arg writer "$app_image" --arg service "$service" \
 --arg durability "$durability" --arg version "$version" \
 --rawfile admin "$private/admin" --rawfile access "$private/access" --rawfile secret "$private/secret" '
 .InitImage=$init | .PeerPort=9090 |
 if $guard then
   .WriterImage=$writer | .Service=$service |
   .Policy={allowDataLoss:($durability=="async"),failureGraceSeconds:8,cooldownSeconds:60,maxRecoveriesPerDay:1} |
   .Storage.objstore_sync_interval=1000000000 | .Storage.objstore_durability=$durability
 else . end |
 .Storage += {admin_token:$admin,objstore_endpoint:"versity:9000",objstore_bucket:$bucket,
   objstore_region:"us-east-1",objstore_insecure:true,objstore_access_key:$access,objstore_secret_key:$secret}' "$profile_template" > "$private/runtime.json"
jq -e 'all(.. | strings; startswith("REPLACE_WITH_") | not)' "$private/runtime.json" >/dev/null
secret runtime --from-file="$private/runtime.json"
ctl kustomize deploy/operator-managed > "$private/install.yaml"
yq -N -o=json -I=0 'select(.kind != "ValidatingAdmissionPolicy" and .kind != "ValidatingAdmissionPolicyBinding")' "$private/install.yaml" > "$private/install.jsonl"
if [ "$guard" = true ]; then
  yq -N -o=json -I=0 '.' deploy/operator/guard-only-rbac.yaml >> "$private/install.jsonl"
fi
managed_fixture_render_install "$private/install.jsonl" "$ns" "$operator" false > "$private/rendered"
jq -e --arg ns "$ns" '
 .items |= map(select(.kind!="ClusterRole" and .kind!="ClusterRoleBinding")) |
 (.items[]|select(.kind=="Role" and .metadata.name=="rhiza-guard-pin-reader")|.rules) |= map(select(.resources!=["secrets"])) |
 if all(.items[]; .metadata.namespace==$ns and (.kind|IN("ServiceAccount","Role","RoleBinding","Deployment"))) then .
 else error("unexpected install scope") end |
 (.items[]|select(.kind=="Deployment" and .metadata.name=="rhiza-operator")|.spec.template.spec.containers[]|select(.name=="operator")|.args)+=["--poll-interval=1s"]' "$private/rendered" | create
k --request-timeout=160s rollout status deployment/rhiza-operator --timeout=150s
phase=voters
yq -o=json '.' deploy/operator-managed/embedded-application.example.yaml | jq --arg app "$app_image" --arg ns "$ns" --arg native "$guard" --arg automatic "$automatic" '
 .metadata={name:"source",namespace:$ns} | .spec.logicalID=$ns | .spec.runtimeProfileRef.name="runtime" |
 .spec.automaticRecovery=$automatic |
 .spec.workload.podTemplate.spec.containers[0] |= (
    .image=$app | .name="app" | .ports[1].containerPort=9090 |
    .env=[{name:"PARTITION_NATIVE",value:$native},{name:"PARTITION_TOKEN",valueFrom:{secretKeyRef:{name:"partition",key:"partition"}}},
          {name:"FIXTURE_TOKEN",valueFrom:{secretKeyRef:{name:"fixture",key:"fixture"}}}])' | create
uid=$(k get rhizaclusters source -o json | jq -er '.metadata.uid|select(length>0)')
jq -n --arg uid "$uid" --arg service "$service" '{apiVersion:"v1",kind:"Service",metadata:{name:$service},
 spec:{selector:{"rhiza.mrchypark.dev/cluster-uid":$uid,"rhiza.mrchypark.dev/generation":"0"},ports:[{port:8080,targetPort:"http",protocol:"TCP"}]}}' | create
svc_uid=$(k get service "$service" -o json | jq -er '.metadata.uid|select(length>0)')
roster() {
  k get rhizaclusters source -o json > "$private/cr" || return 1
  k get pods -l "rhiza.mrchypark.dev/cluster-uid=$uid" -o json | jq -e --arg uid "$uid" --arg app "$app_image" --slurpfile cr "$private/cr" '
    ($cr[0] | .metadata.uid==$uid and .spec.replicas==3 and .status.bootstrapPlan.reconfiguration==true) and
    (.items|length)==3 and all(.items[]; .metadata.deletionTimestamp==null and (.spec.containers|length)==1 and
      .spec.containers[0].image==$app and .status.containerStatuses[0].ready==true and .status.containerStatuses[0].restartCount==0) and
    ([.items[].metadata.uid]|sort)==([$cr[0].status.bootstrapPlan.members[].podUID]|sort)' >/dev/null
}
deadline=$(($(date +%s)+240))
until roster; do [ "$(date +%s)" -lt "$deadline" ] || exit 1; sleep 2; done
source_url=http://$service:8080
deny() {
  code=$(curl_test -o /dev/null -w '%{http_code}' "$@")
  case "$code" in 401|403|400) ;; *) echo "Expected access denied, observed $code" >&2; exit 1 ;; esac
}
fixture() {
  curl_test --config /auth/fixture-auth -f -X POST -o /dev/null "$source_url/fixture?step=$1"
}
deny "$source_url/partition"
deny --config /auth/partition-auth "$source_url/partition?partition=B"
deny --config /auth/partition-auth -X POST "$source_url/fixture?step=seed"
fixture seed
if [ "$mode" = --scale-ci ]; then
  # shellcheck source=scripts/partition-scale-ci.sh
  . scripts/partition-scale-ci.sh
  phase=verified
  exit 0
fi
phase=learner
if [ "$guard" = true ]; then
  jq -n --arg ns "$ns" --arg svc "$service" '
    {apiVersion:"v1",kind:"List",items:[
      {apiVersion:"v1",kind:"ServiceAccount",metadata:{name:"learner"}},
      {apiVersion:"rbac.authorization.k8s.io/v1",kind:"Role",metadata:{name:"learner"},
       rules:[{apiGroups:[""],resources:["services"],resourceNames:[$svc],verbs:["get"]}]},
      {apiVersion:"rbac.authorization.k8s.io/v1",kind:"RoleBinding",metadata:{name:"learner"},
       roleRef:{apiGroup:"rbac.authorization.k8s.io",kind:"Role",name:"learner"},
       subjects:[{kind:"ServiceAccount",name:"learner",namespace:$ns}]}
    ]}' | create
fi
jq -n --arg app "$candidate" --arg url "$source_url/partition" --argjson guard "$guard" --arg svc "$svc_uid" --arg source "$uid" '
  {apiVersion:"v1",kind:"Pod",metadata:{name:"learner"},spec:{
    automountServiceAccountToken:$guard,enableServiceLinks:false,restartPolicy:"Never",activeDeadlineSeconds:600,
    securityContext:{runAsNonRoot:true,seccompProfile:{type:"RuntimeDefault"}},
    containers:[{name:"learner",image:$app,imagePullPolicy:"Never",
      securityContext:{allowPrivilegeEscalation:false,capabilities:{drop:["ALL"]}},
      env:[{name:"PARTITION_URL",value:$url},
           {name:"PARTITION_TOKEN",valueFrom:{secretKeyRef:{name:"partition",key:"partition"}}}],
      readinessProbe:{httpGet:{path:"/readyz",port:8080},periodSeconds:2}}]}} |
    if $guard then .spec.serviceAccountName="learner" |
      .spec.containers[0].env += [{name:"PARTITION_NATIVE",value:"true"},{name:"PARTITION_SERVICE_UID",value:$svc},{name:"PARTITION_SOURCE_UID",value:$source}]
    else . end' | create
k --request-timeout=100s wait --for=condition=Ready pod/learner --timeout=90s
learner_identity() {
  k get pod learner -o json | jq -e --argjson guard "$guard" '
    select(.spec.automountServiceAccountToken==$guard and
      (if $guard then .spec.serviceAccountName=="learner" and (.spec.volumes|length)==1 and
       all(.spec.volumes[0].projected.sources[]; has("serviceAccountToken") or has("configMap") or has("downwardAPI"))
       else (.spec.volumes//[]|length)==0 end) and
      (.spec.containers|length)==1 and (.spec.containers[0].env|map(.name)|sort)==
        (if $guard then ["PARTITION_NATIVE","PARTITION_SERVICE_UID","PARTITION_SOURCE_UID","PARTITION_TOKEN","PARTITION_URL"]
         else ["PARTITION_TOKEN","PARTITION_URL"] end) and
      (.spec.containers[0].envFrom//[]|length)==0 and .status.containerStatuses[0].restartCount==0 and
      .status.containerStatuses[0].ready==true and (.status.podIP|test("^[0-9.]+$"))) |
      {uid:.metadata.uid,ip:.status.podIP,id:.status.containerStatuses[0].containerID}'
}
learner_identity > "$private/learner"
reader=$(jq -er '.ip' "$private/learner")
learner_url="http://$reader:8080"
check() {
  value=$(curl_test -f "$learner_url/read?mode=$1&api=$2")
  [ "$value" = "$3" ] || { echo "Read mismatch ($phase $1 $2)" >&2; exit 1; }
  echo "$phase $1 $2: $3"
}
phase=initial
curl_test -f -X POST -o /dev/null "$learner_url/sync"
check local sql first
check local kv first
check linearizable sql first
check linearizable kv first
guard_pods() {
  k get pods -l "rhiza.mrchypark.dev/cluster-uid=$1" -o json | jq -e --arg uid "$1" --arg app "$app_image" --arg ready "$2" --arg version "$version" '
    .items | select(length==3 and all(.[];
      .metadata.deletionTimestamp==null and .status.phase=="Running" and
      (.spec.containers|length)==1 and .spec.containers[0].image==$app and
      any(.spec.containers[0].env[]?;.name=="RHIZA_GENERATION_GUARD" and .value==$version) and
      any(.spec.containers[0].env[]?;.name=="RHIZA_CLUSTER_UID" and .value==$uid) and
      (.status.containerStatuses|length)==1 and (.status.containerStatuses[0] |
       .state.running!=null and .restartCount==0 and (.containerID|length)>0 and ($ready!="ready" or .ready)))) |
    map({uid:.metadata.uid,ip:.status.podIP,id:.status.containerStatuses[0].containerID}) |
    select(all(.[];.ip|test("^[0-9.]+$")) and (map(.ip)|unique|length)==3) | sort_by(.uid)'
}
switched() {
  k get rhizacluster source -o json > "$private/source" || return 1
  target=$(jq -er --arg svc "$svc_uid" --arg uid "$uid" --arg mode "$automatic" --arg version "$version" '
    select(.metadata.uid==$uid and .spec.automaticRecovery==$mode) | .status.authority.transition |
    select(.serviceUID==$svc and .expectedGeneration==0 and (.operationID|length)>0 and
      (if $mode=="A" then .manual==false and .durability=="async" and .guardVersion==$version and
       .acceptedUnpublishedTailLoss==true else .manual==true end)) |
    .targetClusterUID | select(.!=$uid and length>0)' "$private/source") || return 1
  k get service "$service" -o json | jq -e --arg svc "$svc_uid" --arg uid "$uid" --arg target "$target" '
    .metadata.uid==$svc and .metadata.annotations["rhiza.mrchypark.dev/recover-source-uid"]==null and
    .metadata.annotations["rhiza.mrchypark.dev/recovery-source"]==$uid and
    .spec.selector=={"rhiza.mrchypark.dev/cluster-uid":$target,"rhiza.mrchypark.dev/generation":"0"}' >/dev/null || return 1
  guard_pods "$target" ready > "$private/new" || return 1
  k get endpointslices -l "kubernetes.io/service-name=$service" -o json |
    jq -e --slurpfile pods "$private/new" '
      ([.items[].endpoints[] | select(.conditions.ready==true) | .targetRef.uid]|sort)==($pods[0]|map(.uid)|sort)' >/dev/null
}
probe_voters() {
  for ip in $(jq -r '.[].ip' "$1"); do
    code=$(curl_test --config /auth/partition-auth -o /dev/null -w '%{http_code}' "http://$ip:8080/partition")
    [ "$code" = "$2" ] || { echo "Unexpected direct partition status $code, expected $2" >&2; exit 1; }
  done
}
armed() {
  k get service "$service" -o json | jq -e --arg svc "$svc_uid" --arg uid "$uid" '
    .metadata.uid==$svc and .spec.selector["rhiza.mrchypark.dev/cluster-uid"]==$uid and
    .metadata.annotations["rhiza.mrchypark.dev/quorum-lost-since"]==null and
    .metadata.annotations["rhiza.mrchypark.dev/recover-source-uid"]==null and
    (.metadata.annotations["rhiza.mrchypark.dev/embedded-guard-armed"]|test("^[0-9a-f]{64}$"))' >/dev/null
}
hex_text() { printf '%s' "$1" | od -An -v -tx1 | tr -d ' \n'; }
await_publication() {
  # Independent, read-only lower bound. Compare the applied slot of a fresh
  # post-seed RHP1 snapshot with the tip of the exact source RHZAHD3! HEAD.
  # The operator additionally validates the complete archive during restore.
  curl_test -f --config /auth/partition-auth "$source_url/partition" > "$private/seed"
  [ "$(head -c 4 "$private/seed")" = RHP1 ]
  seed_slot=$(od -An -v -tu1 -N 2048 "$private/seed" | awk '
    {for(i=1;i<=NF;i++) b[++n]=$i}
    function number(p,k, x,j) {
      if(p+k-1>n) exit 1
      for(j=0;j<k;j++) x=x*256+b[p+j]
      return x
    }
    END{p=5; for(i=1;i<=3;i++) p+=4+number(p,4)
      slot=number(p,8); if(slot<=0 || slot>2147483647) exit 1; print int(slot)}')
  k get rhizacluster source -o json > "$private/source"
  assignment=$(jq -er --arg uid "$uid" '
    select(.metadata.uid==$uid and .status.bootstrapPlan.durability=="async" and .status.authority.transition==null) |
    .status.applicationInit.plan|select(.generation==0 and .clusterUID==$uid)|.assignmentID|select(length>0)' "$private/source")
  cluster_id=$(jq -er '.status.bootstrapPlan.clusterID|select(test("^[a-zA-Z0-9_.-]+$") and .!="." and .!="..")' "$private/source")
  root=$(jq -er '.Storage.objstore_prefix|select(test("^[a-zA-Z0-9_-]+$"))' "$private/runtime.json")
  head_url="http://versity:9000/$ns/$root/clusters/$(hex_text "$uid")/generations/0/assignments/$(hex_text "$assignment")/$cluster_id/archive/head.bin"
  deadline=$(($(date +%s)+45))
  while :; do
    code=$(curl_test --config /auth/s3 -w '%{http_code}' "$head_url" > "$private/observed" && tail -c 3 "$private/observed")
    case "$code" in
      200)
        [ "$(head -c 8 "$private/observed")" = 'RHZAHD3!' ]
        tip=$(od -An -v -tu1 -j 72 -N 8 "$private/observed" | awk '
          NF==8 {for(i=1;i<=8;i++) n=n*256+$i; if(n>2147483647) exit 1; print int(n)}')
        if [ "$tip" -ge "$seed_slot" ]; then
          echo "Async seed snapshot slot=$seed_slot published HEAD tip=$tip"
          return
        fi ;;
      404) ;;
      *) echo "Archive HEAD read failed: status=$code" >&2; exit 1 ;;
    esac
    [ "$(date +%s)" -lt "$deadline" ] || exit 1
    sleep 1
  done
}
pause_probes() {
  phase=arming
  deadline=$(($(date +%s)+60))
  until armed; do [ "$(date +%s)" -lt "$deadline" ] || exit 1; sleep 1; done
  phase=publication
  await_publication
  armed
  phase='automatic-recovery'
  owned
  for ip in $(jq -r '.[].ip' "$private/old"); do
    [ "$(curl_test -f --config /auth/fixture-auth -X POST "http://$ip:8080/fixture?step=pause-probe")" = ok ]
  done
  deadline=$(($(date +%s)+20))
  until k get service "$service" -o json | jq -e --arg svc "$svc_uid" --arg uid "$uid" '
    .metadata.uid==$svc and .spec.selector["rhiza.mrchypark.dev/cluster-uid"]==$uid and
    .metadata.annotations["rhiza.mrchypark.dev/recover-source-uid"]==null and
    .metadata.annotations["rhiza.mrchypark.dev/recovery-source"]==$uid and
    (.metadata.annotations["rhiza.mrchypark.dev/quorum-lost-since"]|length)>0' >/dev/null; do
    [ "$(date +%s)" -lt "$deadline" ] || exit 1; sleep 1
  done
  # Probe suppression must not suppress real quorum reads.
  probe_voters "$private/old" 200
}
if [ "$guard" = true ]; then
  guard_pods "$uid" ready > "$private/old"
  probe_voters "$private/old" 200
  pause_probes
  deadline=$(($(date +%s)+300))
  until switched; do [ "$(date +%s)" -lt "$deadline" ] || exit 1; sleep 2; done
  k get rhizaclusters -o json | jq -e --arg target "$target" --arg mode "$durability" --slurpfile pods "$private/new" '
    .items | length==2 and any(.[];
      .metadata.uid==$target and .spec.automaticRecovery=="OFF" and .status.authority.transition==null and .status.bootstrapPlan.durability==$mode and
      ([.status.bootstrapPlan.members[].podUID]|sort)==($pods[0]|map(.uid)|sort) and
      (.status.authority.evidence.Anchor|test("^[a-f0-9]{64}$")))' >/dev/null
  probe_voters "$private/old" 503
  probe_voters "$private/new" 200
  if [ "$mode" = --guard-run ]; then
    phase=restored
    check linearizable sql first
    check linearizable kv first
  fi
fi
phase=update
# On Async the first strong read after cutover must see a value never
# present in the old learner. CAS expects the restored seed, not absence.
fixture update
if [ "$mode" != --async-run ]; then
  check local sql first
  check local kv first
fi
check linearizable sql second
check local kv second
check local sql second
if [ "$guard" = true ]; then
  check linearizable kv second
  # A previously unseen write must be refused even when sent directly to
  # every surviving old process, not merely filtered out by Service routing.
  for ip in $(jq -r '.[].ip' "$private/old"); do
    code=$(curl_test --config /auth/fixture-auth -X POST -o /dev/null -w '%{http_code}' "http://$ip:8080/fixture?step=delete")
    [ "$code" = 503 ] || { echo "Unexpected old writer status $code" >&2; exit 1; }
  done
  check linearizable sql second
fi
phase=delete
fixture delete
check local kv second
check linearizable kv missing
check local sql missing
check local kv missing
if [ "$guard" = true ]; then
  cp "$private/new" "$private/new_before"
  switched
  cmp "$private/new_before" "$private/new"
  guard_pods "$uid" running > "$private/after"
  cmp "$private/old" "$private/after"
  probe_voters "$private/old" 503
  probe_voters "$private/new" 200
  echo "durability=$durability automaticRecovery=$automatic: same Service, three surviving old voters rejected direct strong reads and writes, three replacement voters serving"
else
  roster
fi
learner_identity > "$private/learner_after"
cmp "$private/learner" "$private/learner_after"
phase=verified
