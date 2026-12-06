#!/bin/sh
set -eu
cd "$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
. scripts/ha-shared-prefix-oracles.sh
grep -F 'managedOperationUnavailable(w, "execute", err)' cmd/rhiza-ha-init/serve.go >/dev/null
grep -F 'managedOperationUnavailable(w, "query", err)' cmd/rhiza-ha-init/serve.go >/dev/null
# These are intentional source literals, not shell-expanded request values.
# shellcheck disable=SC2016
grep -F -- '--acks "/results/$tenant/init/acks.jsonl,' scripts/test-shared-prefix-ha.sh >/dev/null
# shellcheck disable=SC2016
grep -F -- '--operations "/results/$tenant/init/operations.jsonl,' scripts/test-shared-prefix-ha.sh >/dev/null
scratch=$(mktemp -d)
trap 'rm -f "$scratch"/*; rmdir "$scratch"' EXIT HUP INT TERM
prefix_test_dockerfile Dockerfile.operator > "$scratch/Dockerfile"
[ "$(grep -c 'go build -tags=rhiza_local_testhooks -o' "$scratch/Dockerfile")" = 2 ]
[ "$(grep -c '^ENV RHIZA_TEST_HA_ROLE=1$' "$scratch/Dockerfile")" = 1 ]
# URLs is the helper's actual JSON string, not an invented endpoint array.
jq -n '{config:{urls:"http://client-a:8080",phase:"baseline",duration_ns:180000000000,concurrency:4,seed:42,write_percent:50,rate_per_second:64},read:{attempts:10,success:10,errors:0,http_errors:0,unknown:0},write:{attempts:11,success:11,errors:0,http_errors:0,unknown:0}}' > "$scratch/summary"
prefix_load_summary "$scratch/summary" http://client-a:8080 baseline zero-errors
for filter in '.config.urls=["http://client-a:8080"]' '.config.urls="http://client-b:8080"' '.config.phase="fast"' '.config.rate_per_second=0' '.read.success=0' '.write.attempts=12'; do
  jq "$filter" "$scratch/summary" > "$scratch/bad"
  if prefix_load_summary "$scratch/bad" http://client-a:8080 baseline zero-errors; then exit 1; fi
done
jq '.config.phase="fast" | .read.attempts=12 | .read.errors=2 | .read.http_errors=2' "$scratch/summary" > "$scratch/fault-summary"
prefix_load_summary "$scratch/fault-summary" http://client-a:8080 fast observe-errors
if prefix_load_summary "$scratch/fault-summary" http://client-a:8080 fast zero-errors; then exit 1; fi
printf '["a/key","b/key"]\n' > "$scratch/keys"
prefix_keys_oracle "$scratch/keys" a/ b/
for bad in '[]' '["a/key"]' '["a/key","b/key","wrong/key"]' '["a/key","b/key","a/key"]'; do
  printf '%s\n' "$bad" > "$scratch/keys"
  if prefix_keys_oracle "$scratch/keys" a/ b/; then exit 1; fi
done
printf '%s\n' '{"node_id":"n2","config_id":1,"tip":7,"next_slot":8,"proposer_order":["n1","n2","n3"]}' \
  '{"node_id":"n3","config_id":1,"tip":7,"next_slot":8,"proposer_order":["n1","n2","n3"]}' > "$scratch/roles"
prefix_role_oracle "$scratch/roles" n1 fast '["n1","n2","n3"]'
jq -c 'if .node_id=="n2" then .node_id="n1" else . end' "$scratch/roles" > "$scratch/nonfast"
prefix_role_oracle "$scratch/nonfast" n2 non-fast '["n1","n2","n3"]'
if prefix_role_oracle "$scratch/roles" n1 non-fast '["n1","n2","n3"]'; then exit 1; fi
jq -c '.tip+=16 | .next_slot+=16 | .proposer_order=["n2","n3","n1"]' "$scratch/roles" > "$scratch/rotated"
# The obsolete post-kill rank oracle rejects this normal schedule rotation.
if prefix_role_oracle "$scratch/rotated" n1 fast '["n1","n2","n3"]'; then exit 1; fi
prefix_role_after_oracle "$scratch/rotated" n1 '["n1","n2","n3"]' "$scratch/roles"
jq -c '.tip+=16 | .next_slot+=16 | .proposer_order=["n2","n3","n1"]' "$scratch/nonfast" > "$scratch/rotated-nonfast"
prefix_role_after_oracle "$scratch/rotated-nonfast" n2 '["n1","n2","n3"]' "$scratch/nonfast"
for filter in '.[1].config_id=2' '.[0].tip=6|.[0].next_slot=7' '.[0].proposer_order=["n2","n3","other"]' '.[1].node_id="n2"'; do
  jq -sc "$filter | .[]" "$scratch/rotated" > "$scratch/bad"
  if prefix_role_after_oracle "$scratch/bad" n1 '["n1","n2","n3"]' "$scratch/roles"; then exit 1; fi
done
for filter in '.[1].next_slot=0' '.[1].config_id=2' '.[1].node_id="n2"' '.[0].proposer_order=["n2","n1","n3"]' '.[0].next_slot=9'; do
  jq -sc "$filter | .[]" "$scratch/roles" > "$scratch/bad"
  if prefix_role_oracle "$scratch/bad" n1 fast '["n1","n2","n3"]'; then exit 1; fi
done
jq -n '{spec:{action:"container-kill",mode:"one",duration:"10s",containerNames:["sql"],selector:{namespaces:["rhiza"],pods:{rhiza:["pod"]}}},status:{conditions:[{type:"AllInjected",status:"True"}],experiment:{containerRecords:[{id:"rhiza/pod/sql",phase:"Injected",injectedCount:1,recoveredCount:0}]}}}' > "$scratch/fault"
prefix_fault_oracle "$scratch/fault" rhiza pod
for filter in '.spec.duration="20s"' '.spec.selector.pods.rhiza+=["other"]' '.status.experiment.containerRecords[0].recoveredCount=1' '.status.conditions[0].status="False"'; do
  jq "$filter" "$scratch/fault" > "$scratch/bad"
  if prefix_fault_oracle "$scratch/bad" rhiza pod; then exit 1; fi
done
# Execute the actual driver's completion block against a one-shot API fixture.
# AllInjected remains true/AllRecovered false while the old process is dead and
# its replacement is Ready. No Kubernetes or container command is executed.
awk '/# BEGIN shared-prefix one-shot completion/ {copy=1; next} /# END shared-prefix one-shot completion/ {copy=0} copy {print; found=1} END {exit !found}' scripts/test-shared-prefix-ha.sh > "$scratch/oneshot-driver.sh"
jq -n '{metadata:{name:"pod",uid:"uid"},status:{conditions:[{type:"Ready",status:"True"}],containerStatuses:[{name:"sql",ready:true,containerID:"containerd://old",state:{running:{startedAt:"2026-12-07T00:00:00Z"}}}]}}' > "$scratch/oneshot-target-before.json"
jq '.status.containerStatuses[0] |= (.containerID="containerd://new" | .state.running.startedAt="2026-12-07T00:00:12Z" | .lastState.terminated={containerID:"containerd://old",exitCode:137,finishedAt:"2026-12-07T00:00:10Z"})' "$scratch/oneshot-target-before.json" > "$scratch/oneshot-pod-valid.json"
jq -n '{containers:[{id:"old",state:"CONTAINER_RUNNING",labels:{"io.kubernetes.pod.uid":"uid","io.kubernetes.container.name":"sql"}}]}' > "$scratch/oneshot-cri-before.json"
jq '.containers[0].state="CONTAINER_EXITED" | .containers += [(.containers[0] | .id="new" | .state="CONTAINER_RUNNING")]' "$scratch/oneshot-cri-before.json" > "$scratch/oneshot-cri-valid.json"
jq '.metadata={uid:"chaos-uid"} | .status.conditions += [{type:"AllRecovered",status:"False"}] | .status.experiment.desiredPhase="Run"' "$scratch/fault" > "$scratch/oneshot-create.json"
cp "$scratch/oneshot-create.json" "$scratch/oneshot-injected-before.json"
for oneshot_case in valid no-termination no-new-ready experiment-remains; do
  cp "$scratch/oneshot-pod-valid.json" "$scratch/oneshot-pod.json"
  cp "$scratch/oneshot-cri-valid.json" "$scratch/oneshot-cri.json"
  rm -f "$scratch/oneshot-deleted"
  case "$oneshot_case" in
    no-termination) jq 'del(.status.containerStatuses[0].lastState.terminated)' "$scratch/oneshot-pod-valid.json" > "$scratch/oneshot-pod.json"; cp "$scratch/oneshot-cri-before.json" "$scratch/oneshot-cri.json" ;;
    no-new-ready) jq '.status.containerStatuses[0].ready=false | .status.conditions[0].status="False"' "$scratch/oneshot-pod-valid.json" > "$scratch/oneshot-pod.json" ;;
  esac
  # Separate sh preserves actual errexit semantics despite the outer if.
  if sh -eu -c '
    . scripts/ha-shared-prefix-oracles.sh
    logs=$1 oneshot_case=$2 role=oneshot target_pod=pod target_uid=uid old_id=old namespace=rhiza cluster=owned
    private=$(mktemp -d "$logs/oneshot-private.XXXXXX")
    trap '\''rm -f "$private"/*; rmdir "$private"; test ! -d "$private"'\'' EXIT HUP INT TERM
    fault_name=container-kill
    k() { case "$*" in *"get pod "*) cat "$logs/oneshot-pod.json" ;; *wait*) : ;; *) return 90 ;; esac; }
    docker() { cat "$logs/oneshot-cri.json"; }
    chaos_k() {
      case "$*" in
        wait*) echo "AllRecovered=False for completed one-shot" >&2; return 1 ;;
        delete*) touch "$logs/oneshot-deleted" ;;
        *--ignore-not-found*) test -f "$logs/oneshot-deleted"; if [ "$oneshot_case" = experiment-remains ]; then cat "$logs/oneshot-create.json"; fi ;;
        get*) cat "$logs/oneshot-create.json" ;;
        *) return 91 ;;
      esac
    }
    mark() { printf "%s\n" "$1"; }
    sleep() { :; }
    . "$logs/oneshot-driver.sh"
    test -f "$logs/oneshot-deleted"
    test ! -s "$logs/oneshot-absent.json"
  ' fixture "$scratch" "$oneshot_case" > "$scratch/oneshot-public.log" 2>&1; then oneshot_exit=0; else oneshot_exit=$?; fi
  case "$oneshot_case" in
    valid) [ "$oneshot_exit" = 0 ] || { cat "$scratch/oneshot-public.log" >&2; echo 'FAIL completed one-shot rejected while AllRecovered is false' >&2; exit 1; } ;;
    experiment-remains) [ "$oneshot_exit" -ne 0 ] && test -f "$scratch/oneshot-deleted" || { echo 'FAIL remaining experiment accepted' >&2; exit 1; } ;;
    *) [ "$oneshot_exit" -ne 0 ] || { echo 'FAIL incomplete one-shot termination accepted' >&2; exit 1; }; test ! -f "$scratch/oneshot-deleted" ;;
  esac
done
for oneshot_bad in wrong-uid wrong-terminated-id old-still-running new-cri-missing deleting; do
  cp "$scratch/oneshot-pod-valid.json" "$scratch/oneshot-pod.json"
  cp "$scratch/oneshot-cri-valid.json" "$scratch/oneshot-cri.json"
  case "$oneshot_bad" in
    wrong-uid) jq '.metadata.uid="other"' "$scratch/oneshot-pod-valid.json" > "$scratch/oneshot-pod.json" ;;
    wrong-terminated-id) jq '.status.containerStatuses[0].lastState.terminated.containerID="containerd://other"' "$scratch/oneshot-pod-valid.json" > "$scratch/oneshot-pod.json" ;;
    old-still-running) jq '.containers[0].state="CONTAINER_RUNNING"' "$scratch/oneshot-cri-valid.json" > "$scratch/oneshot-cri.json" ;;
    new-cri-missing) jq '.containers|=map(select(.id=="old"))' "$scratch/oneshot-cri-valid.json" > "$scratch/oneshot-cri.json" ;;
    deleting) jq '.metadata.deletionTimestamp="2026-12-07T00:00:13Z"' "$scratch/oneshot-pod-valid.json" > "$scratch/oneshot-pod.json" ;;
  esac
  if prefix_oneshot_termination_oracle "$scratch/oneshot-target-before.json" "$scratch/oneshot-pod.json" "$scratch/oneshot-cri-before.json" "$scratch/oneshot-cri.json"; then
    echo 'FAIL invalid one-shot process identity accepted' >&2; exit 1
  fi
done
jq -n '{metadata:{uid:"uid"},status:{authority:{owner:{uid:"uid"},generation:0,binding:{deploymentUID:"dep",storageID:"store"}},applicationInit:{plan:{clusterUID:"uid",generation:0,deploymentUID:"dep",storageID:"store",assignmentID:"init",physicalBinding:("a"*64),bootstrapPlanDigest:("b"*64)}},bootstrapPlan:{clusterID:"cluster",physicalBinding:("a"*64),durability:"before-ack"}}}' > "$scratch/cr"
path=$(prefix_final_path "$scratch/cr" "$scratch/binding" tenant-a)
[ "$path" = tenant-a/clusters/756964/generations/0/assignments/696e6974/cluster/ ]
for filter in '.status.authority.generation=1' '.status.applicationInit.plan.clusterUID="other"' '.status.authority.binding.storageID="other"' '.status.bootstrapPlan.physicalBinding="other"' '.status.bootstrapPlan.durability="async"' '.status.applicationInit.plan.bootstrapPlanDigest=""' 'del(.status.applicationInit.plan.physicalBinding,.status.bootstrapPlan.physicalBinding)'; do
  jq "$filter" "$scratch/cr" > "$scratch/bad"
  if prefix_binding "$scratch/bad" >/dev/null 2>&1; then exit 1; fi
done
[ "$(prefix_exit 42 1)" = 42 ]
[ "$(prefix_exit 0 1)" = 1 ]
[ "$(prefix_exit 0 0)" = 0 ]
[ "$(prefix_exit 1 0)" = 1 ]
# Exact mode agreement across selected input, actual Secret profile, live plan,
# and original source metadata. No server, provider or cluster is started.
[ "$(prefix_durability_mode)" = before-ack ]
printf 'ok package (no tests to run)\n' > "$scratch/test-list"
if prefix_async_test_selection "$scratch/test-list"; then exit 1; fi
printf 'TestManagedSQLDurabilityACKBeforePublication\nok package\n' > "$scratch/test-list"
prefix_async_test_selection "$scratch/test-list"
printf 'TestManagedSQLDurabilityACKBeforePublication\n' >> "$scratch/test-list"
if prefix_async_test_selection "$scratch/test-list"; then exit 1; fi
# Malformed Secret JSON must fail without exposing parser input in public output.
parse_marker=FAKE_PRIVATE_PROFILE_PARSE_MARKER
jq -n --arg body "{\"Storage\":{\"admin_token\":\"$parse_marker\",\"objstore_secret_key\":\"$parse_marker\"}} trailing" '{metadata:{name:"runtime-a"},data:{"runtime.json":($body|@base64)}}' > "$scratch/broken-secret"
if prefix_profile_mode "$scratch/broken-secret" > "$scratch/public-profile-mode.json" 2> "$scratch/public-profile-parse.stderr"; then
  echo 'FAIL malformed profile was accepted' >&2; exit 1
else profile_parse_exit=$?; fi
[ "$profile_parse_exit" -ne 0 ]
if grep -Fq "$parse_marker" "$scratch/public-profile-mode.json" "$scratch/public-profile-parse.stderr"; then
  echo 'FAIL profile parser disclosed private input in public output' >&2; exit 1
fi
test ! -s "$scratch/public-profile-mode.json"
grep -Fx 'MANAGED_PROFILE_MODE_PARSE_FAILURE' "$scratch/public-profile-parse.stderr" >/dev/null
# Valid JSON is not permission to publish arbitrary selected field values.
schema_marker=FAKE_PRIVATE_SCHEMA_MARKER
jq -n '{ApplicationProtocol:"rhiza-managed-request-append-only/v1",Storage:{objstore_durability:"before-ack"}} | {metadata:{name:"runtime-a"},data:{"runtime.json":(tojson|@base64)}}' > "$scratch/schema-valid"
for schema_case in protocol-object protocol-string protocol-null durability-object durability-string durability-null storage-null storage-array storage-string name-object name-string name-null multi-invalid-first multi-invalid-last trailing-invalid-json; do
  # $marker is a jq variable supplied by --arg, not a shell expansion.
  # shellcheck disable=SC2016
  case "$schema_case" in
    protocol-object) schema_filter='.ApplicationProtocol={admin_token:$marker}' ;;
    protocol-string) schema_filter='.ApplicationProtocol=$marker' ;;
    protocol-null) schema_filter='.ApplicationProtocol=null' ;;
    durability-object) schema_filter='.Storage.objstore_durability={admin_token:$marker}' ;;
    durability-string) schema_filter='.Storage.objstore_durability=$marker' ;;
    durability-null) schema_filter='.Storage.objstore_durability=null' ;;
    storage-null) schema_filter='.Storage=null' ;;
    storage-array) schema_filter='.Storage=[$marker]' ;;
    storage-string) schema_filter='.Storage=$marker' ;;
    *) schema_filter='.ApplicationProtocol={admin_token:$marker}' ;;
  esac
  jq --arg marker "$schema_marker" ".data[\"runtime.json\"] |= (@base64d | fromjson | $schema_filter | tojson | @base64)" "$scratch/schema-valid" > "$scratch/schema-bad"
  case "$schema_case" in
    name-object) jq --arg marker "$schema_marker" '.metadata.name={admin_token:$marker}' "$scratch/schema-valid" > "$scratch/schema-bad" ;;
    name-string) jq --arg marker "$schema_marker" '.metadata.name=$marker' "$scratch/schema-valid" > "$scratch/schema-bad" ;;
    name-null) jq '.metadata.name=null' "$scratch/schema-valid" > "$scratch/schema-bad" ;;
    multi-invalid-first) jq -s '.[]' "$scratch/schema-bad" "$scratch/schema-valid" > "$scratch/schema-stream"; cp "$scratch/schema-stream" "$scratch/schema-bad" ;;
    multi-invalid-last) jq -s '.[]' "$scratch/schema-valid" "$scratch/schema-bad" > "$scratch/schema-stream"; cp "$scratch/schema-stream" "$scratch/schema-bad" ;;
    trailing-invalid-json) cp "$scratch/schema-valid" "$scratch/schema-bad"; printf '\n{"private":"%s"\n' "$schema_marker" >> "$scratch/schema-bad" ;;
  esac
  if prefix_profile_mode "$scratch/schema-bad" > "$scratch/schema-public.json" 2> "$scratch/schema-public.stderr"; then
    echo 'FAIL invalid profile schema was accepted' >&2; exit 1
  else schema_exit=$?; fi
  [ "$schema_exit" -ne 0 ]
  if grep -Fq "$schema_marker" "$scratch/schema-public.json" "$scratch/schema-public.stderr"; then
    echo 'FAIL profile schema disclosed private input in public output' >&2; exit 1
  fi
  test ! -s "$scratch/schema-public.json"
  [ "$(cat "$scratch/schema-public.stderr")" = MANAGED_PROFILE_MODE_PARSE_FAILURE ]
done
for mode in before-ack async; do
  [ "$(prefix_durability_mode "$mode")" = "$mode" ]
  jq --arg mode "$mode" '.spec={applicationProtocol:"rhiza-managed-request-append-only/v1",runtimeProfileRef:{name:"runtime-a"}} | .status.bootstrapPlan.durability=$mode' "$scratch/cr" > "$scratch/mode-cr"
  prefix_binding "$scratch/mode-cr" "$mode" > "$scratch/mode-binding"
  jq -e --arg mode "$mode" '.durability==$mode' "$scratch/mode-binding" >/dev/null
  jq -n --arg mode "$mode" '{ApplicationProtocol:"rhiza-managed-request-append-only/v1",Storage:{admin_token:"do-not-publish",objstore_durability:$mode}} | {metadata:{name:"runtime-a"},data:{"runtime.json":(tojson|@base64)}}' > "$scratch/secret"
  prefix_profile_mode "$scratch/secret" > "$scratch/profile-mode"
  jq '.metadata.name="runtime-b"' "$scratch/secret" > "$scratch/secret-b"
  prefix_profile_mode "$scratch/secret-b" > "$scratch/profile-mode-b"
  jq -e --arg mode "$mode" '.profileSecret=="runtime-b" and .applicationProtocol=="rhiza-managed-request-append-only/v1" and .durability==$mode' "$scratch/profile-mode-b" >/dev/null
  if grep -F do-not-publish "$scratch/profile-mode"; then exit 1; fi
  jq -n --arg mode "$mode" '{durability_mode:$mode,source_sha:("e"*40),application_protocol:"rhiza-managed-request-append-only/v1"}' > "$scratch/source-mode"
  prefix_mode_oracle "$scratch/mode-cr" "$scratch/profile-mode" "$scratch/source-mode" "$mode"
  for mismatch in profile plan source; do
    cp "$scratch/profile-mode" "$scratch/other-profile"
    cp "$scratch/mode-cr" "$scratch/other-cr"
    cp "$scratch/source-mode" "$scratch/other-source"
    other=async; [ "$mode" != async ] || other=before-ack
    case "$mismatch" in
      profile) jq --arg mode "$other" '.durability=$mode' "$scratch/profile-mode" > "$scratch/other-profile" ;;
      plan) jq --arg mode "$other" '.status.bootstrapPlan.durability=$mode' "$scratch/mode-cr" > "$scratch/other-cr" ;;
      source) jq --arg mode "$other" '.durability_mode=$mode' "$scratch/source-mode" > "$scratch/other-source" ;;
    esac
    if prefix_mode_oracle "$scratch/other-cr" "$scratch/other-profile" "$scratch/other-source" "$mode"; then exit 1; fi
  done
done
for invalid in '' invalid BeforeAck 'before-ack async'; do
  if prefix_durability_mode "$invalid"; then exit 1; else test "$?" = 2; fi
  if prefix_binding "$scratch/cr" "$invalid" >/dev/null 2>&1; then exit 1; fi
  if GITHUB_ACTIONS=false sh scripts/test-shared-prefix-ha.sh --ci "$scratch/not-created" --durability "$invalid" > "$scratch/invalid.log" 2>&1; then exit 1; else test "$?" = 2; fi
  grep -F 'invalid durability' "$scratch/invalid.log" >/dev/null
  test ! -e "$scratch/not-created"
done
# Offline diagnostic orchestration: fake API only, never a product server/cluster.
(
  set -eu
  diag_test=$(mktemp -d "/tmp/rhiza-prefix-diagnostic-selftest.XXXXXX")
  trap 'rm -rf "$diag_test"; test ! -e "$diag_test"' EXIT HUP INT TERM
  diag_private="$diag_test/private" diag_logs="$diag_test/evidence" diag_source="$diag_test/source"
  mkdir -p "$diag_private" "$diag_logs" "$diag_source"
  printf 'private-test-admin\n' > "$diag_private/admin.token"
  printf 'cluster-a\n' > "$diag_source/a.uid"
  printf 'cluster-b\n' > "$diag_source/b.uid"
  for t in a b; do
    restart=0; [ "$t" != a ] || restart=1
    jq -n --arg t "$t" --argjson restart "$restart" '{
      metadata:{name:("pod-"+$t),uid:("pod-"+$t+"-uid"),labels:{"rhiza.mrchypark.dev/cluster-uid":("cluster-"+$t)}},
      spec:{nodeName:"owned-kind-node",containers:[{name:"sql",env:[{name:"PRIVATE_ENV",value:"must-not-dump-env"}]}],initContainers:[{name:"identity"}]},
      status:{containerStatuses:[{name:"sql",containerID:("containerd://"+$t+"-new"),restartCount:$restart,lastState:{terminated:{containerID:("containerd://"+$t+"-old")}}}],initContainerStatuses:[{name:"identity",containerID:("containerd://"+$t+"-init"),restartCount:0}]}}' > "$diag_test/$t-pod.json"
  done
  mock_identity_changed=no mock_no_ledgers=no mock_load_running=no
  prefix_diag_k() {
    printf '%s\n' "$*" >> "$diag_test/calls"
    case "$*" in
      'get pods -l rhiza.mrchypark.dev/cluster-uid=cluster-a -o json') jq '{items:[.]}' "$diag_test/a-pod.json" ;;
      'get pods -l rhiza.mrchypark.dev/cluster-uid=cluster-b -o json') jq '{items:[.]}' "$diag_test/b-pod.json" ;;
      'get pod pod-a -o json'|'get pod pod-b -o json')
        mock_t=a; [ "$3" != pod-b ] || mock_t=b
        mock_count=0; [ ! -f "$diag_test/$mock_t-get.count" ] || mock_count=$(cat "$diag_test/$mock_t-get.count")
        mock_count=$((mock_count+1)); printf '%s\n' "$mock_count" > "$diag_test/$mock_t-get.count"
        if [ "$mock_identity_changed" = yes ] && [ $((mock_count % 2)) -eq 0 ]; then jq '.metadata.uid="changed-uid"' "$diag_test/$mock_t-pod.json"; else cat "$diag_test/$mock_t-pod.json"; fi ;;
      logs*)
        printf '2026-12-06T12:49:02Z managed SQL unavailable operation=execute code=sql_not_submitted stage=pending recovery_required=false\nprivate-test-admin\n' ;;
      'exec client -- sh -c '*)
        case "$*" in *'/proc/'*) [ "$mock_load_running" = no ]; return $? ;; esac
        if [ "$mock_no_ledgers" = yes ]; then printf 'init\tno\tno\tno\nbaseline\tno\tno\tno\n'
        elif [ "$mock_no_ledgers" = partial ]; then printf 'init\tyes\tyes\tno\nbaseline\tno\tno\tno\n'; else
          printf 'init\tyes\tyes\tyes\nbaseline\tyes\tyes\tyes\nnon-fast\tno\tno\tno\nfast\tno\tno\tno\nscale\tno\tno\tno\n'
        fi ;;
      'exec client -- /usr/local/bin/ha-managed-load verify '*)
        case "$*" in *http://client-b:8080*) return 7 ;; esac ;;
      'exec client -- cat /results/a/failure-diagnostic-verify/summary.json')
        printf '%s\n' '{"ack_ids":5,"verified_ack_ids":5,"submitted_ids":8,"verified_submitted_ids":8,"unverified_submitted_ids":0,"unknown_present_not_ack":1,"unknown_absent_unresolved":2,"mismatches":0,"batch_size_limit":64}' ;;
      'exec client -- cat /results/b/failure-diagnostic-verify/summary.json')
        printf '%s\n' '{"ack_ids":5,"verified_ack_ids":1,"submitted_ids":8,"verified_submitted_ids":2,"unverified_submitted_ids":6,"unknown_present_not_ack":0,"unknown_absent_unresolved":0,"mismatches":1,"batch_size_limit":64}' ;;
      *) return 99 ;;
    esac
  }
  prefix_diag_quiescent
  mock_load_running=yes
  if prefix_diag_quiescent; then exit 1; fi
  # Exercise the actual cleanup dispatch with offline callbacks, including a live helper.
  # shellcheck disable=SC2016
  cleanup_diagnostics=$(sed -n '/^    mkdir -p "\$logs\/failure-diagnostic"$/,/^    if \[ -n "\$fault_name" \]; then$/p' scripts/test-shared-prefix-ha.sh | sed '$d')
  test -n "$cleanup_diagnostics"
  # Called indirectly by the extracted production block.
  # shellcheck disable=SC2329
  timeout() {
    printf '%s\n' "$6" >> "$diag_test/cleanup-calls"
    case "$6" in
      --diagnose-quiescence) return "$mock_quiescence_rc" ;;
      --diagnose-sql|--diagnose-readback) return 0 ;;
      *) return 99 ;;
    esac
  }
  for mock_quiescence_rc in 1 0; do
    # Inputs consumed by the extracted production block, not interpolated here.
    # shellcheck disable=SC2034
    logs="$diag_test/cleanup-$mock_quiescence_rc" private="$diag_private" namespace=rhiza cluster=rhiza-prefix-offline nsuid=owned-namespace-uid
    # shellcheck disable=SC2034
    original=1 client_created=1 diagnostic_failed=0
    : > "$diag_test/cleanup-calls"
    set +e # The cleanup caller deliberately disables errexit to preserve original.exit.
    eval "$cleanup_diagnostics"
    set -e
    printf 'cleanup callback quiescence_exit=%s\n' "$mock_quiescence_rc"
    cat "$diag_test/cleanup-calls"
    grep -Fx -- --diagnose-sql "$diag_test/cleanup-calls" >/dev/null || { echo 'FAIL readonly SQL logs skipped' >&2; exit 1; }
    test "$(cat "$logs/failure-diagnostic/sql.exit")" = 0
    test "$original" = 1
    if [ "$mock_quiescence_rc" = 1 ]; then
      if grep -Fx -- --diagnose-readback "$diag_test/cleanup-calls"; then exit 1; fi
      test -s "$logs/failure-diagnostic/readback-skipped.txt"
      test "$diagnostic_failed" = 1
    else
      grep -Fx -- --diagnose-readback "$diag_test/cleanup-calls" >/dev/null
      test "$diagnostic_failed" = 0
    fi
  done
  # shellcheck disable=SC2034
  logs="$diag_test/cleanup-no-namespace" nsuid='' mock_quiescence_rc=1
  : > "$diag_test/cleanup-calls"
  set +e
  eval "$cleanup_diagnostics"
  set -e
  if grep -E -- '--diagnose-(sql|readback)' "$diag_test/cleanup-calls"; then exit 1; fi
  test -s "$logs/failure-diagnostic/sql-unavailable.txt"
  unset -f timeout
  mock_load_running=no
  prefix_diag_sql
  test -s "$diag_logs/sql/pod-a-uid-sql-current.log"
  test -s "$diag_logs/sql/pod-a-uid-sql-previous.log"
  test ! -e "$diag_logs/sql/pod-b-uid-sql-previous.log"
  test -s "$diag_logs/sql/pod-a-uid-identity-current.log"
  jq -e '.identityStable and .before.uid=="pod-a-uid" and .before.containers[0].previousContainerID=="containerd://a-old"' "$diag_logs/sql/pod-a-uid-identity.json" >/dev/null
  grep -F 'code=sql_not_submitted stage=pending' "$diag_logs/sql/allowlist-classifications.log" >/dev/null
  if grep -R -E 'private-test-admin|must-not-dump-env' "$diag_logs"; then exit 1; fi
  if prefix_diag_verify; then exit 1; else diagnostic_test_exit=$?; fi
  [ "$diagnostic_test_exit" -eq 1 ]
  [ "$(cat "$diag_logs/readback/a.exit")" = 0 ]
  [ "$(cat "$diag_logs/readback/b.exit")" = 7 ]
  jq -e '.unverified_submitted_ids==6' "$diag_logs/readback/b-observation.json" >/dev/null
  jq -e '.unknown_absent_unresolved==2' "$diag_logs/readback/a-observation.json" >/dev/null
  grep -F -- '--acks /results/a/init/acks.jsonl,/results/a/baseline/acks.jsonl --operations /results/a/init/operations.jsonl,/results/a/baseline/operations.jsonl' "$diag_test/calls" >/dev/null
  if grep -E '/ha-managed-load (init|run)' "$diag_test/calls"; then exit 1; fi
  mock_identity_changed=yes
  diag_logs="$diag_test/changed"; mkdir -p "$diag_logs/sql"
  if prefix_diag_pod pod-a pod-a-uid; then exit 1; fi
  jq -e '.identityStable==false' "$diag_logs/sql/pod-a-uid-identity.json" >/dev/null
  mock_no_ledgers=yes
  diag_logs="$diag_test/no-ledgers"
  prefix_diag_verify
  test -s "$diag_logs/readback/a-skipped.txt"
  test ! -e "$diag_logs/readback/a.exit"
  mock_no_ledgers=partial
  diag_logs="$diag_test/open-ledger"
  prefix_diag_verify
  test -s "$diag_logs/readback/a-skipped.txt"
  test ! -e "$diag_logs/readback/a.exit"
)
printf 'PASS shared-prefix binding/key/role/fault/exit oracles; no cluster execution\n'
