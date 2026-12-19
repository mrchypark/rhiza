#!/bin/sh
# Functional qualification only: one operator, separate namespace profiles, no chaos.
set -eu
cd "$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"

ack_oracle() {
  jq -e '.status=="committed" and (.slot|type)=="number" and .slot>0 and .slot==(.slot|floor) and (.retry_through_slot|type)=="number" and .retry_through_slot>=.slot' "$1" >/dev/null
}
read_oracle() { jq -e --arg expected "$1" '.rows==[[$expected]]' "$2" >/dev/null; }
rbac_oracle() {
  rbac_prefix=$1 rbac_expected=$2
  shift 2
  if "$@" > "$rbac_prefix.stdout" 2> "$rbac_prefix.stderr"; then rbac_actual_exit=0; else rbac_actual_exit=$?; fi
  printf '%s\n' "$rbac_actual_exit" > "$rbac_prefix.exit"
  [ ! -s "$rbac_prefix.stderr" ] || return 1
  case "$rbac_expected:$rbac_actual_exit" in yes:0|no:1) ;; *) return 1 ;; esac
  printf '%s\n' "$rbac_expected" | cmp - "$rbac_prefix.stdout"
}
profile_reject_oracle() {
  case "$1" in
    bucket) profile_error='runtime profile differs from committed storage or application policy' ;;
    protocol) profile_error='cluster runtime profile Secret identity or contents mismatch' ;;
    peer-port) profile_error='runtime peer port differs from committed bootstrap plan' ;;
    *) return 1 ;;
  esac
  sed -n 's/^.*initializer cluster app-b\/database failed: //p' "$2" | grep -Fx "$profile_error" >/dev/null
}
cleanup_result() {
  if [ "$1" -eq 0 ] && [ "$2" -ne 0 ]; then printf '1\n'; else printf '%s\n' "$1"; fi
}
http_status_oracle() { [ "$2" -eq 0 ] && [ "$(cat "$3")" = "$1" ]; }
versity_denial_oracle() {
  http_status_oracle 404 "$(cat "$1.exit")" "$1.http-code" &&
    http_status_oracle 404 "$(cat "$1-diagnostic-get.exit")" "$1-diagnostic-get.http-code" &&
    yq -p=xml -o=json '.' "$1-diagnostic-get.body" |
    jq -e 'del(."+p_xml") | keys==["Error"] and .Error.Code=="XAdminUserNotFound"' >/dev/null
}
if [ "${1-}" = --self-test ]; then
  scratch=$(mktemp -d)
  trap 'rm -f "$scratch/receipt" "$scratch/read" "$scratch/auth.stdout" "$scratch/auth.stderr" "$scratch/auth.exit" "$scratch/probe.exit" "$scratch/probe.http-code" "$scratch/probe-diagnostic-get.exit" "$scratch/probe-diagnostic-get.http-code" "$scratch/probe-diagnostic-get.body"; rmdir "$scratch"' EXIT HUP INT TERM
  printf '%s\n' '{"status":"committed","slot":1,"retry_through_slot":65537}' > "$scratch/receipt"
  ack_oracle "$scratch/receipt"
  for invalid in '{}' '{"status":"unknown","slot":1,"retry_through_slot":9}' '{"status":"committed","slot":0,"retry_through_slot":9}' '{"status":"committed","slot":1.5,"retry_through_slot":9}' '{"status":"committed","slot":3,"retry_through_slot":2}'; do
    printf '%s\n' "$invalid" > "$scratch/receipt"
    if ack_oracle "$scratch/receipt"; then exit 1; fi
  done
  printf '%s\n' '{"rows":[["tenant-a"]]}' > "$scratch/read"
  read_oracle tenant-a "$scratch/read"
  if read_oracle tenant-b "$scratch/read"; then exit 1; fi
  auth_fixture() {
    case "$1" in
      yes) printf 'yes\n' ;;
      no) printf 'no\n'; return 1 ;;
      api-error) printf 'no\n'; printf 'API connection failed\n' >&2; return 1 ;;
      arbitrary-exit) printf 'no\n'; return 42 ;;
      empty) return 1 ;;
    esac
  }
  rbac_oracle "$scratch/auth" yes auth_fixture yes
  rbac_oracle "$scratch/auth" no auth_fixture no
  for invalid in yes api-error arbitrary-exit empty; do
    if rbac_oracle "$scratch/auth" no auth_fixture "$invalid" 2>/dev/null; then exit 1; fi
    case "$invalid" in yes) expected_exit=0 ;; arbitrary-exit) expected_exit=42 ;; *) expected_exit=1 ;; esac
    [ "$(cat "$scratch/auth.exit")" -eq "$expected_exit" ]
    if [ "$invalid" = api-error ]; then [ "$(cat "$scratch/auth.stderr")" = 'API connection failed' ]; fi
  done
  for pair in 'bucket|runtime profile differs from committed storage or application policy' 'protocol|cluster runtime profile Secret identity or contents mismatch' 'peer-port|runtime peer port differs from committed bootstrap plan'; do
    change=${pair%%|*} error=${pair#*|}
    printf '2026/12/05 00:00:00 initializer cluster app-b/database failed: %s\n' "$error" > "$scratch/read"
    profile_reject_oracle "$change" "$scratch/read"
    printf 'initializer cluster app-b/database failed: API unavailable\n' > "$scratch/read"
    if profile_reject_oracle "$change" "$scratch/read"; then exit 1; fi
    printf 'initializer cluster app-b/database failed: %s: unrelated error\n' "$error" > "$scratch/read"
    if profile_reject_oracle "$change" "$scratch/read"; then exit 1; fi
  done
  if (exit "$(cleanup_result 42 1)"); then cleanup_test_exit=0; else cleanup_test_exit=$?; fi
  [ "$cleanup_test_exit" -eq 42 ]
  if (exit "$(cleanup_result 0 1)"); then cleanup_test_exit=0; else cleanup_test_exit=$?; fi
  [ "$cleanup_test_exit" -eq 1 ]
  [ "$(cleanup_result 0 0)" -eq 0 ]
  printf '403' > "$scratch/read"
  http_status_oracle 403 0 "$scratch/read"
  if http_status_oracle 200 0 "$scratch/read"; then exit 1; fi
  if http_status_oracle 403 7 "$scratch/read"; then exit 1; fi
  printf '200' > "$scratch/read"
  http_status_oracle 200 0 "$scratch/read"
  if http_status_oracle 404 0 "$scratch/read"; then exit 1; fi
  printf '0' > "$scratch/probe.exit"
  printf '404' > "$scratch/probe.http-code"
  printf '0' > "$scratch/probe-diagnostic-get.exit"
  printf '404' > "$scratch/probe-diagnostic-get.http-code"
  printf '<Error><Code>XAdminUserNotFound</Code></Error>' > "$scratch/probe-diagnostic-get.body"
  versity_denial_oracle "$scratch/probe"
  printf '<Error><Code>NoSuchBucket</Code></Error>' > "$scratch/probe-diagnostic-get.body"
  if versity_denial_oracle "$scratch/probe"; then exit 1; fi
  printf '<Error><Code>XAdminUserNotFound</Code></Error>' > "$scratch/probe-diagnostic-get.body"
  printf '403' > "$scratch/probe.http-code"
  if versity_denial_oracle "$scratch/probe"; then exit 1; fi
  printf '404' > "$scratch/probe.http-code"
  printf '7' > "$scratch/probe-diagnostic-get.exit"
  if versity_denial_oracle "$scratch/probe"; then exit 1; fi
  printf '0' > "$scratch/probe-diagnostic-get.exit"
  printf '500' > "$scratch/probe-diagnostic-get.http-code"
  if versity_denial_oracle "$scratch/probe"; then exit 1; fi
  printf '404' > "$scratch/probe-diagnostic-get.http-code"
  : > "$scratch/probe-diagnostic-get.body"
  if versity_denial_oracle "$scratch/probe" 2>/dev/null; then exit 1; fi
  printf '<Envelope><Error><Code>XAdminUserNotFound</Code></Error></Envelope>' > "$scratch/probe-diagnostic-get.body"
  if versity_denial_oracle "$scratch/probe"; then exit 1; fi
  exit 0
fi

case "${1-}" in --local) ;; *) echo 'usage: test-operator-multins.sh --local NEW_EVIDENCE_DIR' >&2; exit 1 ;; esac
logs=${2:?new absolute evidence directory required}
case "$logs" in /*) ;; *) echo 'absolute evidence directory required' >&2; exit 1 ;; esac
[ ! -e "$logs" ] || { echo 'evidence directory already exists' >&2; exit 1; }
for tool in kind kubectl docker jq yq curl; do command -v "$tool" >/dev/null; done
curl --help all | grep -q -- --aws-sigv4
[ -z "$(git status --porcelain)" ] || { echo 'exact committed checkout required' >&2; exit 1; }
head=$(git rev-parse HEAD)
mkdir "$logs"
private=$(mktemp -d "${TMPDIR:-/tmp}/rhiza-multins-private.XXXXXX")
chmod 700 "$private"
nonce=$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')
cluster="rhiza-multins-$nonce"
context="kind-$cluster"
control=rhiza
image="rhiza-multins:$head-$nonce"
gateway=ghcr.io/versity/versitygw@sha256:30292fc2eeacc67a36993b01f7a7a5e3361a19cced0e80c1d71cfa2a4b0a2499
owned=0 built=0 pids=
mark_phase() { phase=$1; printf '%s\n' "$phase" > "$logs/phase.txt"; }
phase=initializing
k() { kubectl --kubeconfig "$private/kubeconfig" --context "$context" --request-timeout=30s "$@"; }
cleanup() {
  original_exit=$?
  cleanup_failed=0
  trap - EXIT HUP INT TERM
  set +e
  for pid in $pids; do
    if [ "$(ps -o ppid= -p "$pid" | tr -d ' ')" = "$$" ]; then kill "$pid" 2>/dev/null; fi
    wait "$pid" 2>/dev/null
  done
  if [ "$owned" = 1 ]; then
    for ns in rhiza app-a app-b outside; do
      k -n "$ns" get pods,deployments,rhizaclusters -o json > "$logs/$ns-final.json" 2> "$logs/$ns-final.stderr"
      case "$ns" in app-a|app-b) k -n "$ns" logs deployment/versity --all-containers=true --tail=200 > "$logs/$ns-gateway.log" 2> "$logs/$ns-gateway.stderr" ;; esac
    done
    k -n rhiza logs deployment/rhiza-operator --tail=400 > "$logs/operator.log" 2>&1
    kind delete cluster --name "$cluster" > "$logs/delete.log" 2>&1 || cleanup_failed=1
    kind get clusters > "$logs/clusters-after.txt" 2>&1 || cleanup_failed=1
    if grep -Fx "$cluster" "$logs/clusters-after.txt" >/dev/null; then cleanup_failed=1; fi
    docker ps -a --filter "label=io.x-k8s.kind.cluster=$cluster" --format '{{.ID}}' > "$logs/kind-containers-after.txt" 2>&1 || cleanup_failed=1
    [ ! -s "$logs/kind-containers-after.txt" ] || cleanup_failed=1
  fi
  if [ "$built" = 1 ]; then
    docker image rm "$image" > "$logs/image-cleanup.log" 2>&1 || cleanup_failed=1
    if docker image inspect "$image" >/dev/null 2>&1; then cleanup_failed=1; fi
  fi
  # This private directory was created by this invocation; no user source/data.
  case "$private" in
    "${TMPDIR:-/tmp}"/rhiza-multins-private.*) rm -rf "$private" || cleanup_failed=1 ;;
    *) echo 'invalid owned private path; retained' >&2; cleanup_failed=1 ;;
  esac
  [ ! -e "$private" ] || cleanup_failed=1
  result=$(cleanup_result "$original_exit" "$cleanup_failed")
  if ! printf 'original_exit=%s\ncleanup_failed=%s\nexit=%s\nhead=%s\ncluster=%s\nphase=%s\n' "$original_exit" "$cleanup_failed" "$result" "$head" "$cluster" "$phase" > "$logs/result.txt"; then
    cleanup_failed=1
    result=$(cleanup_result "$original_exit" "$cleanup_failed")
    printf 'FAIL cleanup result recording: original_exit=%s cleanup_failed=%s exit=%s\n' "$original_exit" "$cleanup_failed" "$result" >&2
  fi
  exit "$result"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
kind get clusters > "$logs/clusters-before.txt"
if grep -Fx "$cluster" "$logs/clusters-before.txt" >/dev/null; then exit 1; fi
printf 'head=%s\ngateway=%s\ndriver_pid=%s\ncluster=%s\nimage=%s\nscope=single-node Kind functional qualification; not chaos, physical-node resilience, performance or cloud parity\n' "$head" "$gateway" "$$" "$cluster" "$image" > "$logs/source.txt"
built=1
mark_phase image-build
docker build -f Dockerfile.operator -t "$image" . > "$logs/build.log" 2>&1
owned=1
mark_phase kind-create
kind create cluster --name "$cluster" --kubeconfig "$private/kubeconfig" --wait 120s > "$logs/create.log" 2>&1
kind load docker-image --name "$cluster" "$image" > "$logs/load.log" 2>&1
mark_phase install
k apply --validate=strict -f deploy/operator/cluster-crd.yaml -f deploy/operator/crd.yaml > "$logs/crds.log"
k wait --for=condition=Established --timeout=90s crd/rhizaclusters.rhiza.mrchypark.dev crd/rhizarecoveries.rhiza.mrchypark.dev >> "$logs/crds.log"
for ns in rhiza app-a app-b outside; do k create namespace "$ns"; done
k apply -f deploy/operator-managed/watch-rbac.yaml

# Use the public managed installation, with one tested candidate operator.
. scripts/ha-managed-bootstrap-fixture.sh
kubectl kustomize deploy/operator-managed | yq -o=json -I=0 '.' > "$private/install.jsonl"
managed_fixture_render_install "$private/install.jsonl" rhiza "$image" false |
  jq '(.items[]|select(.kind=="Deployment")|.spec.template.spec.containers[]|select(.name=="operator")|.args)=["--namespace=rhiza","--watch-namespaces=app-a,app-b","--poll-interval=1s"]' > "$logs/operator-install.json"
k apply --validate=strict -f "$logs/operator-install.json"
for ns in app-a app-b; do
  yq -o=json -I=0 '.' deploy/operator-managed/target-namespace.example.yaml | jq -s --arg ns "$ns" '
    map(select(.kind!="Namespace") | .metadata.namespace=$ns |
      if .kind=="RoleBinding" and .metadata.name=="rhiza-managed-host" then .subjects[0].namespace=$ns else . end)
    | {apiVersion:"v1",kind:"List",items:.}' > "$logs/$ns-rbac.json"
  k apply --validate=strict -f "$logs/$ns-rbac.json"
done

forward() {
  forward_ns=$1 forward_service=$2 forward_remote=$3 forward_log=$4
  kubectl --kubeconfig "$private/kubeconfig" --context "$context" -n "$forward_ns" port-forward --address 127.0.0.1 "service/$forward_service" "0:$forward_remote" > "$forward_log" 2>&1 &
  forward_pid=$!
  pids="$pids $forward_pid"
  printf '%s\t%s\t%s\n' "$forward_pid" "$forward_ns" "$forward_service" >> "$logs/port-forwards.tsv"
  n=0
  until grep -q '^Forwarding from 127.0.0.1:' "$forward_log"; do
    kill -0 "$forward_pid"
    n=$((n+1)); [ "$n" -lt 60 ]; sleep 1
  done
  forward_port=$(sed -n 's/^Forwarding from 127.0.0.1:\([0-9]*\) ->.*/\1/p' "$forward_log" | head -n 1)
  [ -n "$forward_port" ]
}

for tenant in a b; do
  mark_phase "profile-$tenant"
  ns="app-$tenant" bucket="rhiza-multins-$tenant-$nonce"
  access="rhiza-$tenant-$nonce" secret="rhiza-$tenant-secret-$nonce"
  admin=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
  printf 'aws-sigv4 = "aws:amz:us-east-1:s3"\nuser = "%s:%s"\n' "$access" "$secret" > "$private/$tenant-s3.curl"
  printf 'header = "Authorization: Bearer %s"\n' "$admin" > "$private/$tenant-http.curl"
  k -n "$ns" create secret generic gateway-auth --from-literal="access=$access" --from-literal="secret=$secret"
  jq -n --arg image "$gateway" '{apiVersion:"v1",kind:"List",items:[
    {apiVersion:"apps/v1",kind:"Deployment",metadata:{name:"versity"},spec:{replicas:1,selector:{matchLabels:{app:"versity"}},template:{metadata:{labels:{app:"versity"}},spec:{automountServiceAccountToken:false,securityContext:{runAsUser:65532,runAsGroup:65532,fsGroup:65532},containers:[{name:"gateway",image:$image,args:["--port",":9000","--health","/_/health","posix","/data"],env:[{name:"ROOT_ACCESS_KEY",valueFrom:{secretKeyRef:{name:"gateway-auth",key:"access"}}},{name:"ROOT_SECRET_KEY",valueFrom:{secretKeyRef:{name:"gateway-auth",key:"secret"}}}],ports:[{containerPort:9000}],volumeMounts:[{name:"data",mountPath:"/data"}]}],volumes:[{name:"data",emptyDir:{}}]}}}},
    {apiVersion:"v1",kind:"Service",metadata:{name:"versity"},spec:{selector:{app:"versity"},ports:[{port:9000,targetPort:9000}]}}
  ]}' | k -n "$ns" apply -f -
  k -n "$ns" rollout status deployment/versity --timeout=120s
  forward "$ns" versity 9000 "$logs/$tenant-gateway-forward.log"
  printf '%s' "$forward_port" > "$private/$tenant-gateway-port"
  bucket_probe="$logs/storage-create-$tenant"
  if curl -q --silent --show-error --fail-with-body --noproxy '*' --max-time 15 --config "$private/$tenant-s3.curl" --request PUT --dump-header "$bucket_probe.headers" --output "$bucket_probe.body" --write-out '%{http_code}' "http://127.0.0.1:$forward_port/$bucket" > "$bucket_probe.http-code" 2> "$bucket_probe.stderr"; then bucket_exit=0; else bucket_exit=$?; fi
  printf '%s\n' "$bucket_exit" > "$bucket_probe.exit"
  [ "$bucket_exit" -eq 0 ] || exit "$bucket_exit"
  http_status_oracle 200 "$bucket_exit" "$bucket_probe.http-code"
  jq -n --arg image "$image" --arg token "$admin" --arg ns "$ns" --arg bucket "$bucket" --arg access "$access" --arg secret "$secret" --arg tenant "$tenant" --arg nonce "$nonce" '{ApplicationProtocol:"rhiza-managed-request-append-only/v1",InitImage:$image,WriterImage:$image,Service:"rhiza-sql",Policy:{failureGraceSeconds:30,cooldownSeconds:60,maxRecoveriesPerDay:1},PeerPort:9090,EvidenceFormat:"rhiza-managed-request-append-only/v1",ProfileSecretName:("runtime-"+$tenant),Storage:{enable_reconfiguration:true,admin_token:$token,objstore_provider:"s3",objstore_endpoint:("versity."+$ns+".svc.cluster.local:9000"),objstore_bucket:$bucket,objstore_prefix:("cluster-"+$nonce),objstore_region:"us-east-1",objstore_insecure:true,objstore_access_key:$access,objstore_secret_key:$secret,objstore_durability:"before-ack"}}' > "$private/$tenant-runtime.json"
  key=runtime.json
  [ "$tenant" != b ] || key=profile.json
  k -n "$ns" create secret generic "runtime-$tenant" --from-file="$key=$private/$tenant-runtime.json" --dry-run=client -o json | jq '.immutable=true' | k -n "$ns" apply -f -
done

# Preserve the actual response before asserting it, including a successful own-credential control.
for auth_case in own cross; do
  for tenant in a b; do
    other=b; [ "$tenant" != b ] || other=a
    port=$(cat "$private/$tenant-gateway-port")
    mark_phase "storage-auth-$tenant-$auth_case"
    case "$auth_case" in own) auth_tenant=$tenant expected_code=200 ;; cross) auth_tenant=$other expected_code=404 ;; esac
    probe="$logs/storage-auth-$tenant-$auth_case"
    if curl -q --silent --show-error --noproxy '*' --max-time 15 --dump-header "$probe.headers" --output "$probe.response" --write-out '%{http_code}' --config "$private/$auth_tenant-s3.curl" --head "http://127.0.0.1:$port/rhiza-multins-$tenant-$nonce" > "$probe.http-code" 2> "$probe.stderr"; then probe_exit=0; else probe_exit=$?; fi
    printf '%s\n' "$probe_exit" > "$probe.exit"
    printf '%s %s expected=%s actual=%s curl_exit=%s\n' "$tenant" "$auth_case" "$expected_code" "$(cat "$probe.http-code")" "$probe_exit" >> "$logs/cross-storage-auth.txt"
    head_ok=0
    if http_status_oracle "$expected_code" "$probe_exit" "$probe.http-code"; then head_ok=1; fi
    if [ "$auth_case" = cross ] || [ "$head_ok" -eq 0 ]; then
      # The pinned gateway reports unknown credentials as 404/XAdminUserNotFound.
      # Corroborate HEAD with one read-only GET; a plain missing bucket cannot pass.
      if curl -q --silent --show-error --noproxy '*' --max-time 15 --dump-header "$probe-diagnostic-get.headers" --output "$probe-diagnostic-get.body" --write-out '%{http_code}' --config "$private/$auth_tenant-s3.curl" "http://127.0.0.1:$port/rhiza-multins-$tenant-$nonce?list-type=2" > "$probe-diagnostic-get.http-code" 2> "$probe-diagnostic-get.stderr"; then diagnostic_exit=0; else diagnostic_exit=$?; fi
      printf '%s\n' "$diagnostic_exit" > "$probe-diagnostic-get.exit"
    fi
    [ "$probe_exit" -eq 0 ] || exit "$probe_exit"
    [ "$head_ok" -eq 1 ]
    if [ "$auth_case" = cross ]; then versity_denial_oracle "$probe"; fi
  done
done

make_cluster() {
  jq -n --arg image "$image" --arg name "$1" --arg profile "$2" --arg key "$3" '{apiVersion:"rhiza.mrchypark.dev/v1alpha2",kind:"RhizaCluster",metadata:{name:$name},spec:{logicalID:("multins-"+$name),genesisIntent:"Create",applicationProtocol:"rhiza-managed-request-append-only/v1",runtimeProfileRef:{name:$profile,key:$key},replicas:3,workload:{podTemplate:{spec:{containers:[{name:"sql",image:$image,command:["/usr/local/bin/rhiza-ha-init"],args:["serve-managed-sql","--runtime-profile","/etc/rhiza/managed/runtime.json","--identity-file","/var/lib/rhiza/identity.json","--handoff-file","/var/lib/rhiza/bootstrap.json","--listen","0.0.0.0:8080"],ports:[{name:"http",containerPort:8080,protocol:"TCP"}],readinessProbe:{httpGet:{path:"/readyz",port:8080}}}]}}}}}'
}
# A bad cluster precedes the healthy same-name clusters and must not block them.
mark_phase clusters
make_cluster broken missing runtime.json | k -n app-a apply --validate=strict -f -
make_cluster cross-profile runtime-b profile.json | k -n app-a apply --validate=strict -f -
make_cluster cross-field runtime-a runtime.json | jq '.spec.runtimeProfileRef.namespace="app-b"' > "$logs/cross-namespace-reference.json"
if k -n app-a apply --validate=strict -f "$logs/cross-namespace-reference.json" > "$logs/cross-namespace-reference.stdout" 2> "$logs/cross-namespace-reference.stderr"; then exit 1; fi
grep -F 'runtimeProfileRef.namespace' "$logs/cross-namespace-reference.stderr" >/dev/null
make_cluster database runtime-a runtime.json | k -n app-a apply --validate=strict -f -
make_cluster database runtime-b profile.json | k -n app-b apply --validate=strict -f -
make_cluster database missing runtime.json | k -n outside apply --validate=strict -f -
for mutation in name key remove; do
  mark_phase "admission-$mutation"
  case "$mutation" in
    name) patch='[{"op":"replace","path":"/spec/runtimeProfileRef/name","value":"different-profile"}]' ;;
    key) patch='[{"op":"replace","path":"/spec/runtimeProfileRef/key","value":"different.json"}]' ;;
    remove) patch='[{"op":"remove","path":"/spec/runtimeProfileRef"}]' ;;
  esac
  if k -n app-a patch rhizacluster database --dry-run=server --type=json -p "$patch" > "$logs/ref-$mutation.stdout" 2> "$logs/ref-$mutation.stderr"; then ref_exit=0; else ref_exit=$?; fi
  printf '%s\n' "$ref_exit" > "$logs/ref-$mutation.exit"
  [ "$ref_exit" -eq 1 ]
  grep -F 'runtimeProfileRef is creation-only and immutable' "$logs/ref-$mutation.stderr" >/dev/null
done
if k -n app-a patch rhizacluster database --dry-run=server --type=json -p '[{"op":"remove","path":"/spec/runtimeProfileRef/key"}]' -o json > "$logs/ref-default-key.json" 2> "$logs/ref-default-key.stderr"; then ref_exit=0; else ref_exit=$?; fi
printf '%s\n' "$ref_exit" > "$logs/ref-default-key.exit"
[ "$ref_exit" -eq 0 ] && [ ! -s "$logs/ref-default-key.stderr" ]
jq -e '.spec.runtimeProfileRef.key=="runtime.json"' "$logs/ref-default-key.json" >/dev/null
for tenant in a b; do
  mark_phase "ready-$tenant"
  ns="app-$tenant"
  uid=$(k -n "$ns" get rhizacluster database -o jsonpath='{.metadata.uid}')
  selector="rhiza.mrchypark.dev/cluster-uid=$uid"
  n=0
  until k -n "$ns" get pods -l "$selector" -o json > "$logs/$tenant-pods.json" && jq -e '.items|length==3 and all(.[]; any(.status.conditions[]?; .type=="Ready" and .status=="True"))' "$logs/$tenant-pods.json" >/dev/null; do
    n=$((n+1)); [ "$n" -lt 240 ]; sleep 1
  done
  k -n "$ns" get rhizacluster database -o json > "$logs/$tenant-cluster.json"
  jq -e '.status.genesis!=null and .status.bootstrapPlan!=null' "$logs/$tenant-cluster.json" >/dev/null
  jq -e --slurpfile profile "$private/$tenant-runtime.json" '(.status|tostring) as $status | ($status|contains($profile[0].Storage.objstore_secret_key)|not) and ($status|contains($profile[0].Storage.admin_token)|not)' "$logs/$tenant-cluster.json" >/dev/null
  jq -n --arg uid "$uid" '{apiVersion:"v1",kind:"Service",metadata:{name:"client"},spec:{selector:{"rhiza.mrchypark.dev/cluster-uid":$uid},ports:[{port:8080,targetPort:8080}]}}' | k -n "$ns" apply -f -
  forward "$ns" client 8080 "$logs/$tenant-client-forward.log"
  printf '%s' "$forward_port" > "$private/$tenant-client-port"
done
jq -e 'all(.items[]; any(.spec.volumes[]; .secret.secretName=="runtime-b" and .secret.items==[{key:"profile.json",path:"runtime.json"}]))' "$logs/b-pods.json" >/dev/null
k -n app-a get rhizacluster broken cross-profile -o json > "$logs/blocked-clusters.json"
jq -e 'all(.items[]; (.status.genesis//null)==null)' "$logs/blocked-clusters.json" >/dev/null
k -n app-a get deployments -o json > "$logs/app-a-deployments.json"
jq -e 'all(.items[]; all(.metadata.ownerReferences[]?; .name!="broken" and .name!="cross-profile"))' "$logs/app-a-deployments.json" >/dev/null

post() {
  tenant=$1 route=$2 payload=$3 output=$4
  port=$(cat "$private/$tenant-client-port")
  printf '%s\n' "$payload" > "$private/$tenant-request"
  if curl -q --silent --show-error --fail-with-body --noproxy '*' --max-time 30 --config "$private/$tenant-http.curl" --header 'Content-Type: application/json' --data-binary "@$private/$tenant-request" --dump-header "$output.headers" --output "$output" --write-out '%{http_code}' "http://127.0.0.1:$port/$route" > "$output.http-code" 2> "$output.stderr"; then post_exit=0; else post_exit=$?; fi
  printf '%s\n' "$post_exit" > "$output.exit"
  [ "$post_exit" -eq 0 ] || return "$post_exit"
  http_status_oracle 200 "$post_exit" "$output.http-code"
}
tenant_workload() (
  tenant=$1
  post "$tenant" execute '{"request_id":"create","sql":"CREATE TABLE isolation (id INTEGER PRIMARY KEY, value TEXT)"}' "$logs/$tenant-create.json"
  ack_oracle "$logs/$tenant-create.json"
  i=1
  while [ "$i" -le 10 ]; do
    post "$tenant" execute "{\"request_id\":\"write-$i\",\"sql\":\"INSERT INTO isolation VALUES ($i, 'tenant-$tenant')\"}" "$logs/$tenant-write-$i.json"
    ack_oracle "$logs/$tenant-write-$i.json"
    i=$((i+1))
  done
  post "$tenant" query '{"sql":"SELECT DISTINCT value FROM isolation","consistency":"linearizable"}' "$logs/$tenant-read.json"
  read_oracle "tenant-$tenant" "$logs/$tenant-read.json"
  post "$tenant" query '{"sql":"SELECT count(*) FROM isolation","consistency":"linearizable"}' "$logs/$tenant-count.json"
  jq -e '.rows==[[10]]' "$logs/$tenant-count.json" >/dev/null
)
mark_phase workloads
tenant_workload a & work_a=$!
tenant_workload b & work_b=$!
pids="$pids $work_a $work_b"
wait "$work_a"
wait "$work_b"

# A mutable Secret is not authority to move an initialized cluster's storage or peers.
binding_view() { jq -S '{genesis:.status.genesis,binding:.status.authority.binding,bootstrap:.status.bootstrapPlan,application:.status.applicationInit.plan}' "$1"; }
k -n app-b get rhizacluster database -o json > "$logs/profile-binding-before.json"
binding_view "$logs/profile-binding-before.json" > "$logs/profile-binding-before.view"
for change in bucket protocol peer-port; do
  mark_phase "profile-drift-$change"
  case "$change" in
    bucket) filter='.Storage.objstore_bucket="unrelated-test-bucket"' ;;
    protocol) filter='.ApplicationProtocol="rhiza-managed-request-graph-append-only/v1" | .EvidenceFormat=.ApplicationProtocol' ;;
    peer-port) filter='.PeerPort=9091' ;;
  esac
  jq "$filter" "$private/b-runtime.json" > "$private/changed-profile.json"
  jq -n --rawfile profile "$private/changed-profile.json" '{data:{"profile.json":($profile|@base64)}}' > "$private/profile-patch.json"
  k -n app-b patch secret runtime-b --type=merge --patch-file "$private/profile-patch.json"
  k -n rhiza rollout restart deployment/rhiza-operator
  k -n rhiza rollout status deployment/rhiza-operator --timeout=120s
  n=0
  until k -n rhiza logs deployment/rhiza-operator > "$logs/reject-$change.log" && profile_reject_oracle "$change" "$logs/reject-$change.log"; do
    n=$((n+1)); [ "$n" -lt 60 ]; sleep 1
  done
  k -n app-b get rhizacluster database -o json > "$logs/profile-binding-after-$change.json"
  binding_view "$logs/profile-binding-after-$change.json" > "$logs/profile-binding-after-$change.view"
  cmp "$logs/profile-binding-before.view" "$logs/profile-binding-after-$change.view"
done
jq -n --rawfile profile "$private/b-runtime.json" '{data:{"profile.json":($profile|@base64)}}' > "$private/profile-patch.json"
k -n app-b patch secret runtime-b --type=merge --patch-file "$private/profile-patch.json"
k -n rhiza rollout restart deployment/rhiza-operator
k -n rhiza rollout status deployment/rhiza-operator --timeout=120s

k -n outside get rhizacluster database -o json > "$logs/outside-before-wildcard.json"
jq -e '(.status.genesis//null)==null' "$logs/outside-before-wildcard.json" >/dev/null
k -n rhiza logs deployment/rhiza-operator > "$logs/selected-namespace-operator.log"
if grep -F 'initializer cluster outside/database failed:' "$logs/selected-namespace-operator.log"; then exit 1; fi
operator_account=system:serviceaccount:rhiza:rhiza-operator
mark_phase rbac
rbac_oracle "$logs/rbac-operator-outside" no k auth can-i get secrets -n outside --as "$operator_account"
for tenant in a b; do
  host="system:serviceaccount:app-$tenant:rhiza-managed-host"
  other=b; [ "$tenant" != b ] || other=a
  rbac_oracle "$logs/rbac-host-$tenant-secret" no k auth can-i get secrets -n "app-$tenant" --as "$host"
  rbac_oracle "$logs/rbac-host-$tenant-cross-status" no k auth can-i update rhizaclusters/status -n "app-$other" --as "$host"
done

# The default is the control namespace, not a hidden all-namespace scan.
mark_phase watch-default
for ns in app-a app-b; do k -n "$ns" delete rolebinding rhiza-operator; done
make_cluster default-blocked missing runtime.json | k -n rhiza apply --validate=strict -f -
k -n rhiza patch deployment rhiza-operator --type=json -p '[{"op":"replace","path":"/spec/template/spec/containers/0/args","value":["--namespace=rhiza","--poll-interval=1s"]}]'
k -n rhiza rollout status deployment/rhiza-operator --timeout=120s
n=0
until k -n rhiza logs deployment/rhiza-operator > "$logs/default-namespace-operator.log" && grep -F 'initializer cluster rhiza/default-blocked failed:' "$logs/default-namespace-operator.log" >/dev/null; do
  n=$((n+1)); [ "$n" -lt 60 ]; sleep 1
done
if grep -E 'initializer cluster (app-a/broken|outside/database) failed:' "$logs/default-namespace-operator.log"; then exit 1; fi
for ns in app-a app-b outside; do
  rbac_oracle "$logs/rbac-default-$ns" no k auth can-i get secrets -n "$ns" --as "$operator_account"
done

# All-namespace mode is an explicit broader grant. Missing profiles stay blocked.
mark_phase watch-all
k apply -f deploy/operator-managed/watch-all.example.yaml
k -n rhiza patch deployment rhiza-operator --type=json -p '[{"op":"replace","path":"/spec/template/spec/containers/0/args","value":["--namespace=rhiza","--watch-namespaces=*","--poll-interval=1s"]}]'
k -n rhiza rollout status deployment/rhiza-operator --timeout=120s
rbac_oracle "$logs/rbac-all-namespace-list-authorized" yes k auth can-i list rhizaclusters --all-namespaces --as "$operator_account"
n=0
until k -n rhiza logs deployment/rhiza-operator > "$logs/all-namespace-operator.log" && grep -F 'initializer cluster outside/database failed:' "$logs/all-namespace-operator.log" >/dev/null; do
  n=$((n+1)); [ "$n" -lt 60 ]; sleep 1
done
for tenant in a b; do
  post "$tenant" query '{"sql":"SELECT DISTINCT value FROM isolation","consistency":"linearizable"}' "$logs/$tenant-wildcard-read.json"
  read_oracle "tenant-$tenant" "$logs/$tenant-wildcard-read.json"
done
k -n rhiza get leases -o json > "$logs/control-leases.json"
jq -e 'any(.items[]; .metadata.name=="rhiza-operator")' "$logs/control-leases.json" >/dev/null
for ns in app-a app-b; do
  k -n "$ns" get leases -o json > "$logs/$ns-leases.json"
  jq -e '.items==[]' "$logs/$ns-leases.json" >/dev/null
done
mark_phase source-recheck
[ "$(git rev-parse HEAD)" = "$head" ] && [ -z "$(git status --porcelain)" ]
printf 'PASS: one operator; two namespaces and same CR name; independent bucket/auth/profile key; six Ready voters; parallel committed writes and exact linearizable reads; bad profile isolation; initialized bucket/protocol/peer-port drift rejected; scoped RBAC; wildcard reconciliation; control-namespace Lease\n' > "$logs/qualification.txt"
