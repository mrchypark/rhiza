#!/bin/sh
# CI-only SQL durability qualification; clients use ClusterIP, never port-forward.
set -eu
cd "$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
. scripts/ha-shared-prefix-oracles.sh
. scripts/ha-managed-bootstrap-fixture.sh
. scripts/ha-managed-scale-qualification.sh
. scripts/ha-managed-podchaos.sh
if [ "$#" -eq 7 ]; then
  case "$1" in
    --diagnose-sql|--diagnose-readback|--diagnose-quiescence)
      [ "$GITHUB_ACTIONS" = true ] || exit 2
      diag_mode=$1 diag_logs=$2 diag_private=$3 diag_namespace=$4 diag_context=$5 diag_source=$6 diag_nsuid=$7
      case "$diag_private" in "$RUNNER_TEMP"/rhiza-prefix-private.*) ;; *) exit 2 ;; esac
      case "$diag_context" in kind-rhiza-prefix-*) ;; *) exit 2 ;; esac
      [ "$diag_namespace" = rhiza ] && [ "$diag_logs" = "$diag_source/failure-diagnostic" ] || exit 2
      [ "$(prefix_diag_k get namespace "$diag_namespace" -o jsonpath='{.metadata.uid}')" = "$diag_nsuid" ] || exit 1
      diag_rc=0
      case "$diag_mode" in
        --diagnose-sql) if prefix_diag_sql; then :; else diag_rc=$?; fi ;;
        --diagnose-readback) if prefix_diag_verify; then :; else diag_rc=$?; fi ;;
        --diagnose-quiescence) if prefix_diag_quiescent; then :; else diag_rc=$?; fi ;;
      esac
      exit "$diag_rc"
      ;;
  esac
fi
{ [ "$#" = 2 ] || { [ "$#" = 4 ] && [ "$3" = --durability ]; }; } && [ "$1" = --ci ] || { echo 'usage: test-shared-prefix-ha.sh --ci NEW_ABSOLUTE_EVIDENCE_DIR [--durability before-ack|async]' >&2; exit 2; }
durability=$(prefix_durability_mode "${4-before-ack}") || { echo 'invalid durability; expected before-ack or async' >&2; exit 2; }
[ "$GITHUB_ACTIONS" = true ] || { echo 'actual qualification is GitHub Actions only' >&2; exit 2; }
logs=$2
case "$logs" in /*) ;; *) exit 2 ;; esac
[ ! -e "$logs" ] && [ -z "$(git status --porcelain)" ]
for tool in kind kubectl docker jq yq curl helm sha256sum go timeout; do command -v "$tool" >/dev/null; done
# Real dependencies must arrive from their owners; do not substitute a mock.
[ -f scripts/ha-managed-load-src/go.mod ] || { echo 'PENDING real ha-managed-load dependency' >&2; exit 2; }
head=$(git rev-parse HEAD)
[ "$head" = "$GITHUB_SHA" ]
mkdir -p "$logs"
private=$(mktemp -d "$RUNNER_TEMP/rhiza-prefix-private.XXXXXX")
chmod 700 "$private"
nonce=$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')
cluster="rhiza-prefix-$nonce" namespace=rhiza control=rhiza-prefix-chaos
release="prefix-chaos-$nonce" image="rhiza-prefix:$head-$nonce" client_image="rhiza-prefix-client:$head-$nonce"
node_image=kindest/node:v1.35.8@sha256:07b2536e30b803ed61d1677a79df6115f798ce64c80f9e22f6ed45afd09323c0
floci_image=floci/floci:2.3.0@sha256:e0b292df4dc9559b7b1bf4f51bdda4bb8e269276236438cd03cae661260ea8a9
owned=0 built=0 client_built=0 client_created=0 pids='' fault_name='' phase=preparation observer_pid='' nsuid=''
k() { kubectl --kubeconfig "$private/kubeconfig" --context "kind-$cluster" --request-timeout=20s "$@"; }
mark() { phase=$1; printf '%s\t%s\t%s\n' "$(date +%s.%N)" "$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)" "$phase" >> "$logs/timeline.tsv"; }
stop_pid() {
  stop=$1
  if kill -0 "$stop" 2>/dev/null; then
    [ "$(ps -o ppid= -p "$stop" | tr -d ' ')" = "$$" ] || return 1
    kill "$stop" 2>/dev/null || return 1
  fi
  wait "$stop" 2>/dev/null || :
  ! kill -0 "$stop" 2>/dev/null
}
cleanup() {
  original=$? failed=0 diagnostic_failed=0
  trap - EXIT HUP INT TERM
  # Preserve the first exit while bounded cleanup runs; outer KILL remains the hard cap.
  trap ':' HUP INT TERM
  set +e
  printf '%s\n' "$original" > "$logs/original.exit"
  date -u +%Y-%m-%dT%H:%M:%S.%NZ > "$logs/cleanup-start.time"
  if [ -n "$observer_pid" ]; then
    touch "$logs/$measure-observer.stop"
    wait "$observer_pid" || failed=1
    if kill -0 "$observer_pid" 2>/dev/null; then stop_pid "$observer_pid" || failed=1; fi
    pids=$(printf '%s\n' "$pids" | awk -v pid="$observer_pid" '{for(i=1;i<=NF;i++) if($i!=pid) print $i}')
  fi
  for pid in $pids; do stop_pid "$pid" || failed=1; done
  if [ "$owned" = 1 ]; then
    # Observation only, after clients/observer stop and before deleting any target.
    # Independent exits NEVER replace original.exit or turn a baseline failure green.
    mkdir -p "$logs/failure-diagnostic"
    quiescent_rc=0
    if [ "$client_created" = 1 ]; then
      timeout --signal=TERM --kill-after=3s 15s sh "$0" --diagnose-quiescence "$logs/failure-diagnostic" "$private" "$namespace" "kind-$cluster" "$logs" "$nsuid" > "$logs/failure-diagnostic/quiescence-process.log" 2>&1
      quiescent_rc=$?
      printf '%s\n' "$quiescent_rc" > "$logs/failure-diagnostic/quiescence.exit"
      [ "$quiescent_rc" -eq 0 ] || diagnostic_failed=1
    fi
    date -u +%Y-%m-%dT%H:%M:%S.%NZ > "$logs/failure-diagnostic/sql-start.time"
    diagnostic_rc=not-attempted
    if [ -n "$nsuid" ] && [ "$quiescent_rc" -eq 0 ]; then
      timeout --signal=TERM --kill-after=3s 60s sh "$0" --diagnose-sql "$logs/failure-diagnostic" "$private" "$namespace" "kind-$cluster" "$logs" "$nsuid" > "$logs/failure-diagnostic/sql-process.log" 2>&1
      diagnostic_rc=$?
    else printf 'namespace unavailable or helper termination unverified; SQL logs not collected\n' > "$logs/failure-diagnostic/sql-unavailable.txt"; fi
    printf '%s\n' "$diagnostic_rc" > "$logs/failure-diagnostic/sql.exit"
    case "$diagnostic_rc" in 0|not-attempted) ;; *) diagnostic_failed=1 ;; esac
    date -u +%Y-%m-%dT%H:%M:%S.%NZ > "$logs/failure-diagnostic/sql-end.time"
    if [ "$original" -ne 0 ] && [ "$client_created" = 1 ] && [ "$quiescent_rc" -eq 0 ]; then
      date -u +%Y-%m-%dT%H:%M:%S.%NZ > "$logs/failure-diagnostic/readback-start.time"
      timeout --signal=TERM --kill-after=3s 90s sh "$0" --diagnose-readback "$logs/failure-diagnostic" "$private" "$namespace" "kind-$cluster" "$logs" "$nsuid" > "$logs/failure-diagnostic/readback-process.log" 2>&1
      diagnostic_rc=$?
      printf '%s\n' "$diagnostic_rc" > "$logs/failure-diagnostic/readback.exit"
      [ "$diagnostic_rc" -eq 0 ] || diagnostic_failed=1
      date -u +%Y-%m-%dT%H:%M:%S.%NZ > "$logs/failure-diagnostic/readback-end.time"
    else
      printf 'no verify attempted: original_exit=%s client_created=%s quiescent_exit=%s\n' "$original" "$client_created" "$quiescent_rc" > "$logs/failure-diagnostic/readback-skipped.txt"
    fi
    if [ -n "$fault_name" ]; then
      k -n "$namespace" get podchaos "$fault_name" -o json > "$logs/fault-at-cleanup.json" 2>&1
      k -n "$namespace" delete podchaos "$fault_name" --wait=true --timeout=45s > "$logs/fault-cleanup.log" 2>&1 || failed=1
    fi
    k -n "$namespace" get pods,deployments,rhizaclusters,endpoints,podchaos -o json > "$logs/final-state.json" 2> "$logs/final-state.stderr"
    k -n "$namespace" get events -o json > "$logs/final-events.json" 2>&1
    k -n "$namespace" logs deployment/rhiza-operator --tail=200 --limit-bytes=65536 > "$logs/operator-final.log" 2>&1
    k -n "$namespace" logs deployment/floci --tail=100 --limit-bytes=32768 > "$logs/floci-final.log" 2>&1
    k -n "$control" logs deployment/chaos-controller-manager --tail=100 --limit-bytes=32768 > "$logs/chaos-final.log" 2>&1
    # Data ledgers are bounded by four fixed phases, two clients and a fixed worker count.
    if [ "$client_created" = 1 ]; then
      timeout 45s kubectl --kubeconfig "$private/kubeconfig" --context "kind-$cluster" -n "$namespace" cp client:/results "$logs/client-results" > "$logs/client-copy.log" 2>&1 || failed=1
    fi
    kind delete cluster --name "$cluster" > "$logs/delete.log" 2>&1 || failed=1
    kind get clusters > "$logs/clusters-after.txt" 2>&1 || failed=1
    if grep -Fx "$cluster" "$logs/clusters-after.txt" >/dev/null; then failed=1; fi
    docker ps -a --filter "label=io.x-k8s.kind.cluster=$cluster" --format '{{.ID}}' > "$logs/containers-after.txt" 2>&1 || failed=1
    [ ! -s "$logs/containers-after.txt" ] || failed=1
    if [ -f "$logs/owned-node-volumes.txt" ]; then
      while IFS= read -r volume; do
        [ -n "$volume" ] || continue
        # Preserve pre-existing/shared volumes even if Kind mounted one.
        if grep -Fx "$volume" "$logs/volumes-before.txt" >/dev/null; then continue; fi
        docker ps -a --filter "volume=$volume" --format '{{.ID}}' > "$logs/volume-$volume-users.txt" 2>&1 || { failed=1; continue; }
        [ ! -s "$logs/volume-$volume-users.txt" ] || { failed=1; continue; }
        if docker volume inspect "$volume" >/dev/null 2>&1; then docker volume rm "$volume" >> "$logs/volume-cleanup.log" 2>&1 || failed=1; fi
      done < "$logs/owned-node-volumes.txt"
      docker volume ls -q > "$logs/volumes-after.txt" 2>&1 || failed=1
      while IFS= read -r volume; do
        if ! grep -Fx "$volume" "$logs/volumes-before.txt" >/dev/null && grep -Fx "$volume" "$logs/volumes-after.txt" >/dev/null; then failed=1; fi
      done < "$logs/owned-node-volumes.txt"
    fi
  fi
  for pair in "$client_built:$client_image" "$built:$image"; do
    case "$pair" in 1:*) ref=$(printf '%s' "$pair" | cut -c3-); docker image rm "$ref" >> "$logs/image-cleanup.log" 2>&1 || failed=1
      if docker image inspect "$ref" >/dev/null 2>&1; then failed=1; fi ;; esac
  done
  case "$private" in "$RUNNER_TEMP"/rhiza-prefix-private.*) rm -rf "$private" || failed=1 ;; *) failed=1 ;; esac
  [ ! -e "$private" ] || failed=1
  result=$(prefix_exit "$original" "$failed")
  printf 'original_exit=%s\ncleanup_failed=%s\ndiagnostic_failed=%s\nexit=%s\nhead=%s\nphase=%s\ncluster=%s\n' "$original" "$failed" "$diagnostic_failed" "$result" "$head" "$phase" "$cluster" > "$logs/result.txt"
  date -u +%Y-%m-%dT%H:%M:%S.%NZ > "$logs/cleanup-end.time"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
printf 'head=%s\ncluster=%s\nnode=%s\nfloci=%s\ndriver_pid=%s\nbuild_tags=rhiza_local_testhooks\nimage_scope=test-only instrumented candidate, NOT published v0.29 image\nprotocol=SQL managed append-only\ndurability_mode=%s\nload=4 workers per cluster, admission ceiling64 logical ops/s per cluster, seed42, 50percent writes, 5s request timeout, 180s each phase\nmeasurement=fixed offered-load latency/success observation, NOT maximum throughput benchmark\nobserver=max3 A Pods per cycle, minimum1s pause, all phases, actual start/end/errors retained\nobserver_difference=fault additionally brackets two survivor GETs with AllInjected evidence; observational overhead is not zero\n' "$head" "$cluster" "$node_image" "$floci_image" "$$" "$durability" > "$logs/source.txt"
jq -n --arg mode "$durability" --arg sha "$head" '{durability_mode:$mode,source_sha:$sha,application_protocol:"rhiza-managed-request-append-only/v1"}' > "$logs/mode.json"
go version >> "$logs/source.txt"
printf 'scenario_names=single faults targeted at pre-apply fast/non-fast preference\nrole_limit=pre-apply snapshots are not atomic injection-time roles or per-write executor proof; post-injection preference may rotate\nprobe_difference=bounded parallel3-GET pre-apply and2-GET post-injection samples are additional to uniform periodic observer; canaries are separate from helper latency samples\nsuccess_scope=baseline and B errors zero; A fault/scale errors observed; workflow0 does NOT establish uninterrupted Service\n' >> "$logs/source.txt"
kind get clusters > "$logs/clusters-before.txt"
docker volume ls -q > "$logs/volumes-before.txt"
if grep -Fx "$cluster" "$logs/clusters-before.txt" >/dev/null; then exit 1; fi

mark image-build
# Test hooks must NEVER enter a normal/release image: transform only a private Dockerfile.
prefix_test_dockerfile Dockerfile.operator > "$logs/operator-test.Dockerfile"
grep -F 'go build -tags=rhiza_local_testhooks' "$logs/operator-test.Dockerfile" >/dev/null
grep -Fx 'ENV RHIZA_TEST_HA_ROLE=1' "$logs/operator-test.Dockerfile" >/dev/null
built=1
docker build -f "$logs/operator-test.Dockerfile" -t "$image" . > "$logs/operator-build.log" 2>&1
docker image inspect "$image" | jq -e '.[0] | {Id,Os,Architecture,roleOptIn:((.Config.Env|index("RHIZA_TEST_HA_ROLE=1"))!=null)} | select(.roleOptIn)' > "$logs/operator-test-image.json"
mkdir "$private/client-build"
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -C scripts/ha-managed-load-src -mod=readonly -o "$private/client-build/ha-managed-load" . > "$logs/client-build.log" 2>&1
printf 'FROM curlimages/curl:8.12.1@sha256:94e9e444bcba979c2ea12e27ae39bee4cd10bc7041a472c4727a558e213744e6\nCOPY --chmod=0555 ha-managed-load /usr/local/bin/ha-managed-load\n' > "$private/client-build/Dockerfile"
cp "$private/client-build/Dockerfile" "$logs/client.Dockerfile"
client_built=1
docker build -t "$client_image" "$private/client-build" >> "$logs/client-build.log" 2>&1
sha256sum "$logs/operator-test.Dockerfile" "$logs/client.Dockerfile" > "$logs/dockerfiles.sha256"
mark kind-create
owned=1
kind create cluster --name "$cluster" --image "$node_image" --kubeconfig "$private/kubeconfig" --wait 120s > "$logs/create.log" 2>&1
docker inspect "$cluster-control-plane" | jq -e --arg cluster "$cluster" '.[0] | select(.Config.Labels["io.x-k8s.kind.cluster"]==$cluster) | [.Mounts[]|select(.Type=="volume")|.Name]' > "$logs/owned-node-volumes.json"
jq -r '.[]' "$logs/owned-node-volumes.json" > "$logs/owned-node-volumes.txt"
kind load docker-image --name "$cluster" "$image" "$client_image" > "$logs/load.log" 2>&1
k create namespace "$namespace"
nsuid=$(k get namespace "$namespace" -o jsonpath='{.metadata.uid}')
k apply --validate=strict -f deploy/operator/cluster-crd.yaml -f deploy/operator/crd.yaml > "$logs/crds.log"
k wait --for=condition=Established --timeout=90s crd/rhizaclusters.rhiza.mrchypark.dev crd/rhizarecoveries.rhiza.mrchypark.dev >> "$logs/crds.log"
kubectl kustomize deploy/operator-managed | yq -o=json -I=0 '.' > "$private/install.jsonl"
managed_fixture_render_install "$private/install.jsonl" "$namespace" "$image" false |
  jq '(.items[]|select(.kind=="Deployment")|.spec.template.spec.containers[]|select(.name=="operator")|.args)=["--namespace=rhiza","--poll-interval=1s"]' > "$logs/operator-install.json"
k apply --validate=strict -f "$logs/operator-install.json"
k -n "$namespace" rollout status deployment/rhiza-operator --timeout=120s

mark floci
# Same actual S3 adapter/emulator endpoint and bucket for both profiles; no cloud fallback.
jq -n --arg image "$floci_image" '{apiVersion:"v1",kind:"List",items:[
 {apiVersion:"v1",kind:"Service",metadata:{name:"floci"},spec:{selector:{app:"floci"},ports:[{port:4566,targetPort:4566}]}},
 {apiVersion:"apps/v1",kind:"Deployment",metadata:{name:"floci"},spec:{replicas:1,selector:{matchLabels:{app:"floci"}},template:{metadata:{labels:{app:"floci"}},spec:{enableServiceLinks:false,automountServiceAccountToken:false,containers:[{name:"floci",image:$image,readinessProbe:{tcpSocket:{port:4566},periodSeconds:1}}]}}}}
]}' | k -n "$namespace" create -f -
k -n "$namespace" rollout status deployment/floci --timeout=120s
forward() {
  forward_tag=$1 forward_target=$2 forward_remote=$3
  kubectl --kubeconfig "$private/kubeconfig" --context "kind-$cluster" -n "$namespace" port-forward --address 127.0.0.1 "$forward_target" "0:$forward_remote" > "$logs/$forward_tag-forward.log" 2>&1 &
  forward_pid=$!; pids="$pids $forward_pid"
  printf '%s\t%s\t%s\n' "$forward_pid" "$forward_target" "$forward_tag" >> "$logs/owned-forwards.tsv"
  deadline=$(( $(date +%s) + 30 ))
  until grep -q '^Forwarding from 127.0.0.1:' "$logs/$forward_tag-forward.log"; do
    kill -0 "$forward_pid"; [ "$(date +%s)" -lt "$deadline" ]; sleep 1
  done
  forward_port=$(sed -n 's/^Forwarding from 127.0.0.1:\([0-9]*\) ->.*/\1/p' "$logs/$forward_tag-forward.log" | head -n 1)
  [ -n "$forward_port" ]
}
forward storage service/floci 4566
storage_port=$forward_port
printf 'aws-sigv4 = "aws:amz:us-east-1:s3"\nuser = "rhiza-local-test:rhiza-local-test"\n' > "$private/s3.curl"
admin=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
printf 'header = "Authorization: Bearer %s"\n' "$admin" > "$private/http.curl"
printf '%s' "$admin" > "$private/admin.token"
k -n "$namespace" create secret generic role-observer-auth --from-file="http.curl=$private/http.curl" --from-file="admin.token=$private/admin.token"
bucket="prefix-$nonce"
printf 'bucket=%s\ncluster_names=sql-a,sql-b\nprefix_roots=tenant-a,tenant-b\n' "$bucket" >> "$logs/source.txt"
curl -q -fsS --noproxy '*' --max-time 20 --config "$private/s3.curl" --request PUT "http://127.0.0.1:$storage_port/$bucket" > "$logs/create-bucket.response" 2> "$logs/create-bucket.stderr"
for tenant in a b; do
  jq -n --arg image "$image" --arg admin "$admin" --arg bucket "$bucket" --arg tenant "$tenant" --arg mode "$durability" '{ApplicationProtocol:"rhiza-managed-request-append-only/v1",InitImage:$image,PeerPort:9090,EvidenceFormat:"rhiza-managed-request-append-only/v1",ProfileSecretName:("runtime-"+$tenant),Storage:{enable_reconfiguration:true,admin_token:$admin,objstore_provider:"s3",objstore_endpoint:"floci.rhiza.svc.cluster.local:4566",objstore_bucket:$bucket,objstore_prefix:("tenant-"+$tenant),objstore_region:"us-east-1",objstore_insecure:true,objstore_access_key:"rhiza-local-test",objstore_secret_key:"rhiza-local-test",objstore_durability:$mode}}' > "$private/$tenant-runtime.json"
  k -n "$namespace" create secret generic "runtime-$tenant" --from-file="runtime.json=$private/$tenant-runtime.json"
  jq -n --arg image "$image" --arg t "$tenant" '{apiVersion:"rhiza.mrchypark.dev/v1alpha2",kind:"RhizaCluster",metadata:{name:("sql-"+$t)},spec:{logicalID:("prefix-"+$t),genesisIntent:"Create",applicationProtocol:"rhiza-managed-request-append-only/v1",runtimeProfileRef:{name:("runtime-"+$t)},voterCount:3,replicas:3,workload:{podTemplate:{spec:{containers:[{name:"sql",image:$image}]}}}}}' > "$logs/$tenant-request.json"
  k -n "$namespace" create --validate=strict -f "$logs/$tenant-request.json"
  tenant_uid=$(k -n "$namespace" get rhizacluster "sql-$tenant" -o jsonpath='{.metadata.uid}')
  printf '%s\n' "$tenant_uid" > "$logs/$tenant.uid"
  jq -n --arg t "$tenant" --arg uid "$tenant_uid" '{apiVersion:"v1",kind:"Service",metadata:{name:("client-"+$t)},spec:{selector:{"rhiza.mrchypark.dev/cluster-uid":$uid},ports:[{port:8080,targetPort:8080}]}}' | k -n "$namespace" create -f -
done

observe() {
  obs_t=$1 obs_tag=$2 obs_count=$3 obs_sequence=$4
  date -u +%Y-%m-%dT%H:%M:%S.%NZ > "$logs/$obs_tag-observe-before.time"
  obs_uid=$(cat "$logs/$obs_t.uid")
  k -n "$namespace" get rhizacluster "sql-$obs_t" -o json > "$logs/$obs_tag-cr.json" || return 1
  k -n "$namespace" get pods -l "rhiza.mrchypark.dev/cluster-uid=$obs_uid" -o json > "$logs/$obs_tag-pods.json" || return 1
  k -n "$namespace" get deployments -l "rhiza.mrchypark.dev/cluster-uid=$obs_uid" -o json > "$logs/$obs_tag-deployments.json" || return 1
  k -n "$namespace" get endpoints "client-$obs_t" -o json > "$logs/$obs_tag-endpoints.json" || return 1
  [ "$(k get namespace "$namespace" -o jsonpath='{.metadata.uid}')" = "$nsuid" ] || return 1
  jq -e --arg uid "$obs_uid" '.metadata.uid==$uid' "$logs/$obs_tag-cr.json" >/dev/null || return 1
  k -n "$namespace" get secret "runtime-$obs_t" -o json > "$private/$obs_t-observed-profile.json" || return 1
  prefix_profile_mode "$private/$obs_t-observed-profile.json" > "$logs/$obs_tag-profile-mode.json" || return 1
  prefix_mode_oracle "$logs/$obs_tag-cr.json" "$logs/$obs_tag-profile-mode.json" "$logs/mode.json" "$durability" || return 1
  prefix_binding "$logs/$obs_tag-cr.json" "$durability" > "$logs/$obs_tag-binding.json" || return 1
  if [ -f "$logs/$obs_t-qualified-binding.json" ]; then cmp "$logs/$obs_t-qualified-binding.json" "$logs/$obs_tag-binding.json" || return 1; fi
  managed_functional_external_roster_oracle "$logs/$obs_tag-cr.json" "$logs/$obs_tag-pods.json" "$logs/$obs_tag-deployments.json" "$logs/$obs_tag-endpoints.json" "$obs_count" "$logs/$obs_tag-roster.json" "$obs_sequence" || return 1
  date -u +%Y-%m-%dT%H:%M:%S.%NZ > "$logs/$obs_tag-observe-qualified.time"
}
wait_roster() {
  wr_t=$1 wr_tag=$2 wr_n=$3 wr_seq=$4 wr_deadline=$(( $(date +%s) + 180 )) wr_i=0
  while :; do
    wr_i=$((wr_i+1))
    if observe "$wr_t" "$wr_tag-$wr_i" "$wr_n" "$wr_seq"; then
      cp "$logs/$wr_tag-$wr_i-cr.json" "$logs/$wr_tag-cr.json"
      cp "$logs/$wr_tag-$wr_i-pods.json" "$logs/$wr_tag-pods.json"
      cp "$logs/$wr_tag-$wr_i-roster.json" "$logs/$wr_tag-roster.json"
      return 0
    fi
    [ "$(date +%s)" -lt "$wr_deadline" ]; sleep 2
  done
}
mark bootstrap
for tenant in a b; do
  wait_roster "$tenant" "$tenant-bootstrap" 3 bootstrap
  prefix_binding "$logs/$tenant-bootstrap-cr.json" "$durability" > "$logs/$tenant-qualified-binding.json"
done
cmp "$logs/a-qualified-binding.json" "$logs/b-qualified-binding.json" && exit 1

mark client
jq -n --arg image "$client_image" '{apiVersion:"v1",kind:"Pod",metadata:{name:"client"},spec:{restartPolicy:"Never",activeDeadlineSeconds:2100,automountServiceAccountToken:false,securityContext:{runAsUser:65532,runAsGroup:65532,fsGroup:65532},containers:[{name:"client",image:$image,imagePullPolicy:"Never",command:["sh","-c","sleep 2100"],env:[{name:"GITHUB_ACTIONS",value:"true"}],volumeMounts:[{name:"results",mountPath:"/results"},{name:"auth",mountPath:"/auth",readOnly:true}]}],volumes:[{name:"results",emptyDir:{}},{name:"auth",secret:{secretName:"role-observer-auth",defaultMode:288}}]}}' | k -n "$namespace" create -f -
client_created=1
k -n "$namespace" wait --for=condition=Ready pod/client --timeout=90s
k -n "$namespace" exec client -- mkdir -p /results/a /results/b
load_exec() { timeout 180s kubectl --kubeconfig "$private/kubeconfig" --context "kind-$cluster" --request-timeout=0 -n "$namespace" exec client -- /usr/local/bin/ha-managed-load "$@" --token-file /auth/admin.token; }
for tenant in a b; do load_exec init --urls "http://client-$tenant:8080" --run-id "tenant-$tenant" --output "/results/$tenant/init" > "$logs/$tenant-init.log" 2>&1; done
wait_file() {
  file=$1 file_deadline=$(( $(date +%s) + 65 ))
  until k -n "$namespace" exec client -- test -f "$file"; do [ "$(date +%s)" -lt "$file_deadline" ]; sleep 1; done
}
role_observer() {
  observer_phase=$1 observer_cycle=0
  while [ ! -f "$logs/$observer_phase-observer.stop" ]; do
    observer_cycle=$((observer_cycle+1))
    observer_prefix="$logs/$observer_phase-observer-$observer_cycle"
    date -u +%FT%TZ > "$observer_prefix-start.time"
    if kubectl --kubeconfig "$private/kubeconfig" --context "kind-$cluster" --request-timeout=5s -n "$namespace" get pods -l "rhiza.mrchypark.dev/cluster-uid=$(cat "$logs/a.uid")" -o json > "$observer_prefix-pods.json" 2> "$observer_prefix-pods.stderr"; then
      jq -r '.items|sort_by(.metadata.uid)|.[0:3][]|select(.status.podIP!=null)|[.metadata.uid,.status.podIP]|@tsv' "$observer_prefix-pods.json" > "$observer_prefix-map.tsv"
      while IFS="$(printf '\t')" read -r observer_uid observer_ip; do
        if kubectl --kubeconfig "$private/kubeconfig" --context "kind-$cluster" --request-timeout=5s -n "$namespace" exec client -- curl -q --silent --show-error --max-time 2 --config /auth/http.curl --write-out '\nhttp_status=%{http_code}\n' "http://$observer_ip:8080/debug/ha-role" > "$observer_prefix-$observer_uid.raw" 2> "$observer_prefix-$observer_uid.stderr"; then observer_rc=0; else observer_rc=$?; fi
        printf '%s\n' "$observer_rc" > "$observer_prefix-$observer_uid.exit"
      done < "$observer_prefix-map.tsv"
    else
      printf '%s\n' "$?" > "$observer_prefix-pods.exit"
    fi
    date -u +%FT%TZ > "$observer_prefix-end.time"
    sleep 1
  done
}
phase_start() {
  measure=$1
  mark "$measure-prepare"
  for tenant in a b; do
    kubectl --kubeconfig "$private/kubeconfig" --context "kind-$cluster" --request-timeout=0 -n "$namespace" exec client -- /usr/local/bin/ha-managed-load run --urls "http://client-$tenant:8080" --run-id "tenant-$tenant" --phase "$measure" --duration 180s --concurrency 4 --rate-per-second 64 --seed 42 --write-percent 50 --timeout 5s --token-file /auth/admin.token --start-file "/results/$measure.start" --output "/results/$tenant/$measure" > "$logs/$tenant-$measure-process.log" 2>&1 &
    load_pid=$!; pids="$pids $load_pid"; printf '%s\n' "$load_pid" > "$logs/$tenant-$measure.pid"
  done
  for tenant in a b; do wait_file "/results/$tenant/$measure/ready.json"; done
  k -n "$namespace" exec client -- touch "/results/$measure.start"
  for tenant in a b; do wait_file "/results/$tenant/$measure/started.json"; done
  role_observer "$measure" > "$logs/$measure-observer-process.log" 2>&1 &
  observer_pid=$!; pids="$pids $observer_pid"
  mark "$measure-started"
}
phase_finish() {
  for tenant in a b; do
    load_pid=$(cat "$logs/$tenant-$measure.pid")
    if wait "$load_pid"; then load_rc=0; else load_rc=$?; fi
    printf '%s\n' "$load_rc" > "$logs/$tenant-$measure.exit"
    [ "$load_rc" -eq 0 ]
    k -n "$namespace" exec client -- test -f "/results/$tenant/$measure/finished.json"
    k -n "$namespace" exec client -- test -s "/results/$tenant/$measure/acks.jsonl"
    k -n "$namespace" exec client -- cat "/results/$tenant/$measure/summary.json" > "$logs/$tenant-$measure-summary.json"
    summary_policy=observe-errors
    if [ "$tenant" = b ] || [ "$measure" = baseline ]; then summary_policy=zero-errors; fi
    prefix_load_summary "$logs/$tenant-$measure-summary.json" "http://client-$tenant:8080" "$measure" "$summary_policy"
    pids=$(printf '%s\n' "$pids" | awk -v pid="$load_pid" '{for(i=1;i<=NF;i++) if($i!=pid) print $i}')
  done
  touch "$logs/$measure-observer.stop"
  if wait "$observer_pid"; then observer_rc=0; else observer_rc=$?; fi
  printf '%s\n' "$observer_rc" > "$logs/$measure-observer.exit"
  [ "$observer_rc" -eq 0 ]
  pids=$(printf '%s\n' "$pids" | awk -v pid="$observer_pid" '{for(i=1;i<=NF;i++) if($i!=pid) print $i}')
  observer_pid=''
  mark "$measure-finished"
}
http_sql() {
  sql_t=$1 sql_tag=$2 sql_route=$3 sql_body=$4
  if k -n "$namespace" exec client -- curl -q --silent --show-error --fail-with-body --max-time 15 --config /auth/http.curl --header 'Content-Type: application/json' --data-binary "$sql_body" "http://client-$sql_t:8080/$sql_route" > "$logs/$sql_tag.json" 2> "$logs/$sql_tag.stderr"; then sql_rc=0; else sql_rc=$?; fi
  printf '%s\n' "$sql_rc" > "$logs/$sql_tag.exit"
  [ "$sql_rc" -eq 0 ]
  jq -e '(.error_code // "")==""' "$logs/$sql_tag.json" >/dev/null
}
for tenant in a b; do
  http_sql "$tenant" "$tenant-collision-create" execute '{"request_id":"identical-create","sql":"CREATE TABLE prefix_collision (id INTEGER PRIMARY KEY,value TEXT)"}'
  managed_initial_ack_oracle "$logs/$tenant-collision-create.json" create_ack
  http_sql "$tenant" "$tenant-collision-insert" execute "$(jq -cn --arg value "tenant-$tenant" '{request_id:"identical-request-id",sql:("INSERT INTO prefix_collision VALUES (1,\u0027"+$value+"\u0027)")}')"
  managed_initial_ack_oracle "$logs/$tenant-collision-insert.json" insert_ack
done
canary_pair() {
  canary_tag=$1 canary_id=$2
  for canary_t in a b; do
    http_sql "$canary_t" "$canary_t-$canary_tag-canary-write" execute "$(jq -cn --arg id "$canary_id" --arg value "tenant-$canary_t" --arg request "$canary_tag" '{request_id:("canary-"+$request),sql:("INSERT INTO prefix_collision VALUES ("+$id+",\u0027"+$value+"\u0027)")}')"
    managed_initial_ack_oracle "$logs/$canary_t-$canary_tag-canary-write.json" insert_ack
    http_sql "$canary_t" "$canary_t-$canary_tag-canary-read" query "$(jq -cn --arg id "$canary_id" '{sql:("SELECT id,value FROM prefix_collision WHERE id="+$id),consistency:"linearizable"}')"
    jq -e --argjson id "$canary_id" --arg value "tenant-$canary_t" '.rows==[[$id,$value]]' "$logs/$canary_t-$canary_tag-canary-read.json" >/dev/null
  done
}

mark chaos-install
# Same pinned Kind/containerd PodChaos profile as test-ha-managed-bootstrap.sh.
controllers='["awschaos-records","azurechaos-records","blockchaos-records","dnschaos-records","gcpchaos-records","httpchaos-records","iochaos-records","jvmchaos-records","kernelchaos-records","networkchaos-records","physicalmachinechaos-records","podchaos-records","stresschaos-records","timechaos-records","podchaos-initFinalizers","podchaos-desiredphase","podchaos-condition","podchaos-cleanFinalizers"]'
k create namespace "$control"
docker exec "$cluster-control-plane" test -S /run/containerd/containerd.sock
helm template "$release" chaos-mesh --repo https://charts.chaos-mesh.org --version 2.8.7 --include-crds --namespace "$control" \
  --set clusterScoped=false --set controllerManager.targetNamespace="$namespace" \
  --set controllerManager.enableFilterNamespace=false --set controllerManager.replicaCount=1 \
  --set-json "controllerManager.enabledControllers=$controllers" --set-json 'controllerManager.enabledWebhooks=["podchaos"]' \
  --set dashboard.create=false --set dnsServer.create=false --set enableProfiling=false --set bpfki.create=false \
  --set chaosDaemon.runtime=containerd --set chaosDaemon.socketPath=/run/containerd/containerd.sock \
  --set chaosDaemon.privileged=false --set-json 'chaosDaemon.capabilities={"drop":["ALL"]}' > "$private/chaos-chart.yaml"
yq -o=json -I=0 '
  select(.kind != null) |
  select(.metadata.labels."app.kubernetes.io/component" != "chaos-dashboard" and .metadata.labels."app.kubernetes.io/component" != "dns-server") |
  (select(.kind == "DaemonSet" and .metadata.name == "chaos-daemon") | .spec.template.spec.hostPID) = false |
  (select(.kind == "DaemonSet" and .metadata.name == "chaos-daemon") | .spec.template.spec.containers[0].securityContext) = {"privileged":false,"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}} |
  (select(.kind == "DaemonSet" and .metadata.name == "chaos-daemon") | .spec.template.spec.containers[0].volumeMounts) |= map(select(.name != "sys-path" and .name != "lib-modules")) |
  (select(.kind == "DaemonSet" and .metadata.name == "chaos-daemon") | .spec.template.spec.volumes) |= map(select(.name != "sys-path" and .name != "lib-modules"))
' "$private/chaos-chart.yaml" > "$logs/chaos-install.jsonl"
sha256sum "$logs/chaos-install.jsonl" > "$logs/chaos-manifest.sha256"
k create -f "$logs/chaos-install.jsonl" > "$logs/chaos-install.log"
k wait --for=condition=Established crd/podchaos.chaos-mesh.org --timeout=90s
k -n "$control" rollout status deployment/chaos-controller-manager --timeout=180s
k -n "$control" rollout status daemonset/chaos-daemon --timeout=180s
chaos_k() { k -n "$namespace" "$@"; }
chaos_scope_guard() { [ "$(k get namespace "$namespace" -o jsonpath='{.metadata.uid}')" = "$nsuid" ]; }
role_snapshot() {
  role_tag=$1 role_pods=$2
  : > "$logs/$role_tag.jsonl"
  jq -er '.items[]|select(.status.podIP!=null)|[.metadata.name,.metadata.uid,.status.podIP]|@tsv' "$role_pods" > "$logs/$role_tag-map.tsv"
  : > "$logs/$role_tag-jobs.tsv"
  # Parallel bounded GETs avoid serial port-forward setup spanning many epochs.
  # This still proves only observations before apply, never an atomic role at kill.
  while IFS="$(printf '\t')" read -r role_pod role_uid role_ip; do
    date -u +%Y-%m-%dT%H:%M:%S.%NZ > "$logs/$role_tag-$role_pod-before.time"
    kubectl --kubeconfig "$private/kubeconfig" --context "kind-$cluster" --request-timeout=5s -n "$namespace" exec client -- curl -q --silent --show-error --fail-with-body --noproxy '*' --max-time 3 --config /auth/http.curl "http://$role_ip:8080/debug/ha-role" > "$logs/$role_tag-$role_pod.json" 2> "$logs/$role_tag-$role_pod.stderr" &
    role_pid=$!; pids="$pids $role_pid"
    printf '%s\t%s\t%s\n' "$role_pid" "$role_pod" "$role_uid" >> "$logs/$role_tag-jobs.tsv"
  done < "$logs/$role_tag-map.tsv"
  role_failed=0
  while IFS="$(printf '\t')" read -r role_pid role_pod role_uid; do
    if wait "$role_pid"; then role_rc=0; else role_rc=$?; fi
    date -u +%Y-%m-%dT%H:%M:%S.%NZ > "$logs/$role_tag-$role_pod-after.time"
    printf '%s\n' "$role_rc" > "$logs/$role_tag-$role_pod.exit"
    pids=$(printf '%s\n' "$pids" | awk -v pid="$role_pid" '{for(i=1;i<=NF;i++) if($i!=pid) print $i}')
    if [ "$role_rc" -ne 0 ]; then role_failed=1; continue; fi
    if ! jq -e --arg node "$(managed_functional_node_id "$role_uid")" '.node_id==$node and .config_id>0 and .next_slot==(.tip+1) and (.proposer_order|length)==3' "$logs/$role_tag-$role_pod.json" >/dev/null; then role_failed=1; continue; fi
    jq -c . "$logs/$role_tag-$role_pod.json" >> "$logs/$role_tag.jsonl"
  done < "$logs/$role_tag-jobs.tsv"
  [ "$role_failed" -eq 0 ]
}
role_snapshot role-contract-preflight "$logs/a-bootstrap-pods.json"
phase_start baseline
phase_finish
for role in non-fast fast; do
  # Fresh healthy windows; no target reselection/retry may hide a failed role witness.
  wait_roster a "$role-healthy" 3 bootstrap
  wait_roster b "$role-control" 3 bootstrap
  phase_start "$role"
  mark "$role-before-injection"
  k -n "$namespace" get pods -l "rhiza.mrchypark.dev/cluster-uid=$(cat "$logs/a.uid")" -o json > "$logs/$role-preapply-pods.json"
  jq -e --slurpfile healthy "$logs/$role-healthy-pods.json" '
    (.items|length)==3 and all(.items[];
      . as $pod | .metadata.deletionTimestamp==null and any(.status.conditions[];.type=="Ready" and .status=="True") and
      any($healthy[0].items[];.metadata.uid==$pod.metadata.uid and .status.containerStatuses==$pod.status.containerStatuses))
  ' "$logs/$role-preapply-pods.json" >/dev/null
  # Capture runtime identity BEFORE selecting once from the final near-apply sample.
  docker exec "$cluster-control-plane" crictl --runtime-endpoint unix:///run/containerd/containerd.sock ps -a -o json > "$private/$role-cri-before.json"
  role_snapshot "$role-selection" "$logs/$role-healthy-pods.json"
  jq -s -e '.[0] as $first | length==3 and (map(.node_id)|unique|length)==3 and all(.[];.config_id==$first.config_id)' "$logs/$role-selection.jsonl" >/dev/null
  target_node=$(jq -sr --arg role "$role" '.[0].proposer_order[if $role=="fast" then 0 else 1 end]' "$logs/$role-selection.jsonl")
  target_pod='' target_uid=''
  while IFS="$(printf '\t')" read -r candidate_pod candidate_uid _candidate_ip; do
    if [ "$(managed_functional_node_id "$candidate_uid")" = "$target_node" ]; then target_pod=$candidate_pod target_uid=$candidate_uid; fi
  done < "$logs/$role-selection-map.tsv"
  [ -n "$target_pod" ] && [ -n "$target_uid" ]
  jq --arg uid "$target_uid" '.items[]|select(.metadata.uid==$uid)' "$logs/$role-preapply-pods.json" > "$logs/$role-target-before.json"
  jq -e --arg uid "$target_uid" '.metadata.uid==$uid and any(.status.containerStatuses[];.name=="sql" and .ready)' "$logs/$role-target-before.json" >/dev/null
  old_id=$(jq -er '.status.containerStatuses[]|select(.name=="sql")|.containerID|sub("^containerd://";"")' "$logs/$role-target-before.json")
  jq --arg uid "$target_uid" '{containers:[.containers[]|select(.labels["io.kubernetes.pod.uid"]==$uid)]}' "$private/$role-cri-before.json" > "$logs/$role-cri-before.json"
  jq -e --arg id "$old_id" 'any(.containers[];.id==$id and .state=="CONTAINER_RUNNING")' "$logs/$role-cri-before.json" >/dev/null
  fault_name=container-kill
  managed_chaos_request container-kill "$target_pod" > "$logs/$role-request.json"
  jq --arg uid "$target_uid" '.items|=map(select(.metadata.uid!=$uid))' "$logs/$role-healthy-pods.json" > "$logs/$role-survivors.json"
  # These are the two actual survivor responses from the SAME parallel GET set.
  # Preserve all three raw responses and their individual wall-clock intervals.
  jq -c --arg target "$target_node" 'select(.node_id!=$target)' "$logs/$role-selection.jsonl" > "$logs/$role-preapply.jsonl"
  roster=$(jq -sc '.[0].proposer_order' "$logs/$role-selection.jsonl")
  prefix_role_oracle "$logs/$role-preapply.jsonl" "$target_node" "$role" "$roster"
  mark "$role-preapply-preference-verified"
  mark "$role-apply-begin"
  chaos_k create -f "$logs/$role-request.json" -o json > "$logs/$role-create.json"
  mark "$role-apply-returned"
  wait_chaos_injected container-kill
  mark "$role-injected"
  chaos_k get podchaos/container-kill -o json > "$logs/$role-injected-before.json"
  prefix_fault_oracle "$logs/$role-injected-before.json" "$namespace" "$target_pod"
  k -n "$namespace" get pods -l "rhiza.mrchypark.dev/cluster-uid=$(cat "$logs/a.uid")" -o json > "$logs/$role-during-pods-before.json"
  jq -e --arg uid "$target_uid" --slurpfile before "$logs/$role-healthy-pods.json" '
    (.items|length)==3 and all(.items[]|select(.metadata.uid!=$uid);
      . as $pod | .metadata.deletionTimestamp==null and any(.status.conditions[];.type=="Ready" and .status=="True") and
      any($before[0].items[];.metadata.uid==$pod.metadata.uid and .status.containerStatuses==$pod.status.containerStatuses))
  ' "$logs/$role-during-pods-before.json" >/dev/null
  role_snapshot "$role-during" "$logs/$role-survivors.json"
  chaos_k get podchaos/container-kill -o json > "$logs/$role-injected-after.json"
  prefix_fault_oracle "$logs/$role-injected-after.json" "$namespace" "$target_pod"
  jq -e --slurpfile created "$logs/$role-create.json" --slurpfile before "$logs/$role-injected-before.json" '.metadata.uid==$created[0].metadata.uid and .metadata.uid==$before[0].metadata.uid' "$logs/$role-injected-after.json" >/dev/null
  prefix_role_after_oracle "$logs/$role-during.jsonl" "$target_node" "$roster" "$logs/$role-preapply.jsonl"
  mark "$role-post-injection-order-observed"
  k -n "$namespace" get pods -l "rhiza.mrchypark.dev/cluster-uid=$(cat "$logs/a.uid")" -o json > "$logs/$role-during-pods-after.json"
  jq -e --arg uid "$target_uid" --slurpfile before "$logs/$role-during-pods-before.json" '
    (.items|length)==3 and all(.items[]|select(.metadata.uid!=$uid);
      . as $pod | any(.status.conditions[];.type=="Ready" and .status=="True") and
      any($before[0].items[];.metadata.uid==$pod.metadata.uid and .status.containerStatuses==$pod.status.containerStatuses))
  ' "$logs/$role-during-pods-after.json" >/dev/null
  printf 'target_node=%s\ntarget_pod=%s\ntarget_uid=%s\nscenario=single fault targeted at pre-apply %s preference\nlimit=not atomic role proof at injection and not proof of each write executor; post-injection rank may change\n' "$target_node" "$target_pod" "$target_uid" "$role" > "$logs/$role-role-witness.txt"
  # 10s is the declared PodChaos duration, NOT an assertion of 10s process downtime.
  # BEGIN shared-prefix one-shot completion
  # Existing direct_chaos_fault treats container-kill as one shot. Observe its
  # process replacement, then remove the experiment; AllRecovered is not the
  # process-exit oracle for the already recorded single injection.
  oneshot_deadline=$(( $(date +%s) + 60 )) oneshot_tries=0
  while :; do
    k -n "$namespace" get pod "$target_pod" -o json > "$logs/$role-target-after.json"
    docker exec "$cluster-control-plane" crictl --runtime-endpoint unix:///run/containerd/containerd.sock ps -a -o json > "$private/$role-cri-after.json"
    jq --arg uid "$target_uid" '{containers:[.containers[]|select(.labels["io.kubernetes.pod.uid"]==$uid)]}' "$private/$role-cri-after.json" > "$logs/$role-cri-after.json"
    if prefix_oneshot_termination_oracle "$logs/$role-target-before.json" "$logs/$role-target-after.json" "$logs/$role-cri-before.json" "$logs/$role-cri-after.json" && [ "$(date +%s)" -le "$oneshot_deadline" ]; then break; fi
    oneshot_tries=$((oneshot_tries+1))
    [ "$oneshot_tries" -lt 60 ] && [ "$(date +%s)" -lt "$oneshot_deadline" ] || exit 1
    sleep 1
  done
  mark "$role-one-shot-termination-observed"
  chaos_k get podchaos/container-kill -o json > "$logs/$role-before-delete.json"
  jq -e --slurpfile created "$logs/$role-create.json" --slurpfile injected "$logs/$role-injected-before.json" '.metadata.uid==$created[0].metadata.uid and .metadata.uid==$injected[0].metadata.uid and .spec==$created[0].spec' "$logs/$role-before-delete.json" >/dev/null
  chaos_k delete podchaos/container-kill --wait=true --timeout=45s > "$logs/$role-delete.log"
  chaos_k get podchaos/container-kill --ignore-not-found -o json > "$logs/$role-absent.json"
  [ ! -s "$logs/$role-absent.json" ]
  fault_name=''
  mark "$role-recovered-observed"
  # END shared-prefix one-shot completion
  wait_roster a "$role-restored" 3 bootstrap
  wait_roster b "$role-control-restored" 3 bootstrap
  canary_id=2; [ "$role" != fast ] || canary_id=3
  canary_pair "$role-restored" "$canary_id"
  mark "$role-healthy-restored"
  phase_finish
done

phase_start scale
for count in 4 5 4 3; do
  seq=add; [ "$count" -ge 5 ] || { [ "$count" = 4 ] && [ ! -f "$logs/scale-five" ]; } || seq=leave
  [ "$count" != 5 ] || touch "$logs/scale-five"
  for tenant in a b; do k -n "$namespace" exec client -- test ! -f "/results/$tenant/scale/finished.json"; done
  mark "scale-$count-$seq-request"
  k -n "$namespace" get rhizacluster sql-a -o json > "$logs/scale-$count-$seq-before.json"
  jq --argjson count "$count" '[{op:"test",path:"/metadata/uid",value:.metadata.uid},{op:"test",path:"/metadata/resourceVersion",value:.metadata.resourceVersion},{op:"replace",path:"/spec/replicas",value:$count}]' "$logs/scale-$count-$seq-before.json" > "$logs/scale-$count-$seq-patch.json"
  k -n "$namespace" patch rhizacluster sql-a --type=json --patch-file "$logs/scale-$count-$seq-patch.json" -o json > "$logs/scale-$count-$seq-patched.json"
  mark "scale-$count-$seq-proposal-applied"
  wait_roster a "scale-$count-$seq" "$count" "$seq"
  wait_roster b "scale-$count-$seq-control" 3 bootstrap
  mark "scale-$count-$seq-certified"
done
for tenant in a b; do k -n "$namespace" exec client -- test ! -f "/results/$tenant/scale/finished.json"; done
phase_finish
canary_pair scale-restored 4
mark final-readback
for tenant in a b; do
  load_exec verify --urls "http://client-$tenant:8080" --acks "/results/$tenant/init/acks.jsonl,/results/$tenant/baseline/acks.jsonl,/results/$tenant/non-fast/acks.jsonl,/results/$tenant/fast/acks.jsonl,/results/$tenant/scale/acks.jsonl" --operations "/results/$tenant/init/operations.jsonl,/results/$tenant/baseline/operations.jsonl,/results/$tenant/non-fast/operations.jsonl,/results/$tenant/fast/operations.jsonl,/results/$tenant/scale/operations.jsonl" --timeout 5s --output "/results/$tenant/verify" > "$logs/$tenant-verify.log" 2>&1
  http_sql "$tenant" "$tenant-collision-final" query '{"sql":"SELECT id,value FROM prefix_collision ORDER BY id","consistency":"linearizable"}'
  jq -e --arg expected "tenant-$tenant" '.rows==[[1,$expected],[2,$expected],[3,$expected],[4,$expected]]' "$logs/$tenant-collision-final.json" >/dev/null
  http_sql "$tenant" "$tenant-no-foreign-run" query "$(jq -cn --arg run "tenant-$tenant" '{sql:("SELECT count(*) FROM ha_managed_load WHERE run_id <> \u0027"+$run+"\u0027"),consistency:"linearizable"}')"
  jq -e '.rows==[[0]]' "$logs/$tenant-no-foreign-run.json" >/dev/null
done
mark provider-keys
# Actual bucket listings, including every continuation page; never replace with config-only proof.
page=0 token=''
: > "$logs/keys.jsonl"
while :; do
  page=$((page+1)); [ "$page" -le 100 ]
  query='list-type=2'
  [ -z "$token" ] || query="$query&continuation-token=$(printf '%s' "$token" | jq -sRr @uri)"
  curl -q -fsS --noproxy '*' --max-time 20 --config "$private/s3.curl" "http://127.0.0.1:$storage_port/$bucket?$query" > "$logs/provider-page-$page.xml" 2> "$logs/provider-page-$page.stderr"
  yq -p=xml -o=json '.' "$logs/provider-page-$page.xml" > "$logs/provider-page-$page.json"
  jq -c '.ListBucketResult.Contents // [] | if type=="array" then . else [.] end | .[] | .Key' "$logs/provider-page-$page.json" >> "$logs/keys.jsonl"
  truncated=$(jq -r '.ListBucketResult.IsTruncated' "$logs/provider-page-$page.json")
  case "$truncated" in false) break ;; true) token=$(jq -er '.ListBucketResult.NextContinuationToken|select(length>0)' "$logs/provider-page-$page.json") ;; *) exit 1 ;; esac
done
jq -s . "$logs/keys.jsonl" > "$logs/provider-keys.json"
a_path=$(prefix_final_path "$logs/a-bootstrap-cr.json" "$logs/a-key-binding.json" tenant-a "$durability")
b_path=$(prefix_final_path "$logs/b-bootstrap-cr.json" "$logs/b-key-binding.json" tenant-b "$durability")
prefix_keys_oracle "$logs/provider-keys.json" "$a_path" "$b_path"
printf '%s\n%s\n' "$a_path" "$b_path" > "$logs/provider-expected-paths.txt"
mark complete
[ "$(git rev-parse HEAD)" = "$head" ] && [ -z "$(git status --porcelain)" ]
printf 'PASS functional isolation/ACK readback/pre-apply preference-targeted single faults/scale; baseline and B errors zero, A fault/scale errors observed; NOT uninterrupted Service or atomic injection-role proof; inspect window-level raw errors/p99/recovery times separately\n' > "$logs/qualification.txt"
