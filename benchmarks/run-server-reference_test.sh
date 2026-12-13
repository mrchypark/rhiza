#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# Sourcing is deliberately limited to the runner's real small helpers: no build,
# server, Docker or benchmark invocation occurs in this test.
source "$here/run-server-reference.sh"
(
	store_mode=disk
	base_http_port=8000
	metric_nodes=(n0 n1 n2)
	curl() {
		case "$fault:${!#}" in
			wrong:*:8001/*) printf '{"code":"not_found"}\n404' ;;
			enabled:*:8000/*) printf '{"http_requests":0}\n200' ;;
			missing:*:8002/*) return 7 ;;
			*) printf '{"code":"object_store_disabled"}\n404' ;;
		esac
	}
	for fault in wrong enabled missing; do
		if object_stats >/dev/null; then echo "accepted unverified disk-only voter: $fault" >&2; exit 1; fi
	done
	fault=none
	[[ $(object_stats) == '{}' ]]
)
(
	base_http_port=8000
	failed_node=none
	metric_nodes=(n0 n1 n2)
	curl() {
		case "$fault:$2" in
			first:*:8000/*|middle:*:8001/*|last:*:8002/*) return 22 ;;
			empty:*:8000/*) return 0 ;;
			twice:*:8001/*) echo '{"http_requests":1,"uploads":2}' ;;
			fields:*:8001/*) echo '{"http_requests":1}'; return ;;
			bad:*:8001/*) echo '{"http_requests":1,"uploads":null}'; return ;;
		esac
		echo '{"http_requests":1,"uploads":2}'
	}
	reject_partial() {
		local out
		if out=$(object_stats "$@" 2>/dev/null) || [[ -n $out ]]; then
			echo "accepted incomplete object metrics: $fault $out" >&2
			exit 1
		fi
	}
	for fault in first middle last empty twice fields bad; do reject_partial; done
	fault=none
	full=$(object_stats)
	jq -e '. == {http_requests:3,uploads:6}' <<<"$full" >/dev/null
	reject_partial '{"http_requests":1}'
	metric_nodes=(n0 n0 n2)
	reject_partial
	metric_nodes=(n0 n2)
	reject_partial
	failed_node=n1
	object_stats "$full" | jq -e '. == {http_requests:2,uploads:4}' >/dev/null
)
scratch=$(mktemp -d "${TMPDIR:-/tmp}/rhiza-server-oracle-test.XXXXXX")
scratch=$(cd "$scratch" && pwd -P)
bench_pid=
cleanup_test() {
	stop_benchmark_child
	if [[ ${test_status:-1} == 0 ]]; then rm -rf -- "$scratch"; else printf 'preserved failure evidence: %s\n' "$scratch" >&2; fi
}
trap 'test_status=$?; trap - EXIT; cleanup_test; exit "$test_status"' EXIT

# Unique INTEGER PRIMARY KEY rows: [0,4) is valid; shifted [1,5) has only 3
# in-range rows despite total cardinality 4. Extra negative/out-of-range rows fail.
verify_benchmark_rows 4 <<< '{"rows":[[4,4]]}'
for rows in '[[4,3]]' '[[5,4]]' '[[3,3]]' '[[4]]' '[["4",4]]'; do
	if verify_benchmark_rows 4 <<< "{\"rows\":$rows}"; then printf 'invalid exact set accepted: %s\n' "$rows" >&2; exit 1; fi
done

verify_graph_benchmark_rows 4 <<< '{"rows":[[2],[0],[3],[1]]}'
for rows in '[[0],[1],[1],[3]]' '[[1],[2],[3],[4]]' '[[0],[1],[2]]' '[[0],[1],[2],[3],[4]]'; do
	if verify_graph_benchmark_rows 4 <<< "{\"rows\":$rows}"; then printf 'invalid Graph ID set accepted: %s\n' "$rows" >&2; exit 1; fi
done
verify_graph_benchmark_receipt <<< '{"state":"committed","receipt":{"status":"committed","applied":true,"slot":1,"retry_through_slot":2}}'
for receipt in '{"state":"unknown_or_expired"}' '{"state":"committed","receipt":{"status":"rejected"}}' '{"state":"committed","receipt":{"status":"committed","applied":false,"slot":1,"retry_through_slot":2}}' '{"state":"committed","receipt":{"status":"committed","applied":true,"slot":2,"retry_through_slot":1}}'; do
	if verify_graph_benchmark_receipt <<< "$receipt"; then printf 'invalid Graph receipt accepted: %s\n' "$receipt" >&2; exit 1; fi
done

# Normal wait preserves the child's exit and clears the handle before cleanup.
(exit 0) & bench_pid=$!
wait_benchmark_child
[[ -z $bench_pid ]]
(exit 19) & bench_pid=$!
status=0
wait_benchmark_child || status=$?
[[ $status == 19 && -z $bench_pid ]]

# A failed RSS sampler must abort an otherwise still-running owned client.
sleep 60 & bench_pid=$!
rss_pid=
(exit 23) & rss_pid=$!
status=0
wait_benchmark_child || status=$?
[[ $status == 23 && -z $rss_pid && -n $bench_pid ]]
stop_benchmark_child
[[ -z $bench_pid ]]

# Exercise the actual shared wait helper, including a real non-child wait
# error. Bash deliberately cannot distinguish explicit exit 137 from SIGKILL.
for raw in 0 137 139; do
	(exit "$raw") & failed_pid=$!
	status=0
	wait_fault_child 2>"$scratch/wait-$raw.err" || status=$?
	[[ $fault_exit_status == "$raw" && -z $failed_pid ]]
	if [[ $raw == 137 ]]; then [[ $status == 0 ]];
	elif [[ $raw == 0 ]]; then [[ $status == 1 ]];
	else [[ $status == "$raw" ]]; fi
done
failed_pid=$$
status=0
wait_fault_child 2>"$scratch/wait-error.err" || status=$?
[[ $status == 127 && $fault_exit_status == 127 && -z $failed_pid ]]

# A controlled fault command failure occurs while the exact owned client is
# alive. EXIT cleanup must kill/wait that child and preserve the original 47.
status=0
(
	source "$here/run-server-reference.sh"
	trap 'status=$?; trap - EXIT; stop_benchmark_child; builtin kill -KILL "$failed_pid" 2>/dev/null || true; wait "$failed_pid" 2>/dev/null || true; printf "cleared=%s\n" "$bench_pid" > "$scratch/cleanup"; exit "$status"' EXIT
	sleep 60 & bench_pid=$!
	printf '%s\n' "$bench_pid" > "$scratch/client.pid"
	sleep 60 & failed_pid=$!
	control_url=http://127.0.0.1:1/owned
	curl() { return 47; }
	inject_benchmark_fault
) >"$scratch/fault.out" 2>"$scratch/fault.err" || status=$?
[[ $status == 47 ]]
grep -qx 'cleared=' "$scratch/cleanup"
owned_pid=$(<"$scratch/client.pid")
if kill -0 "$owned_pid" 2>/dev/null; then printf 'owned child survived cleanup\n' >&2; exit 1; fi

# An unrelated PID and an already waited child must fail before the coordinator.
# The mocked curl cannot signal the negative target even if the guard regresses;
# the real owned benchmark child still has to be cleaned with original exit 1.
for ownership in unowned stale; do
	status=0
	(
		source "$here/run-server-reference.sh"
		failed_pid=$$
		if [[ $ownership == stale ]]; then (exit 0) & failed_pid=$!; wait "$failed_pid"; fi
		sleep 60 & bench_pid=$!
		printf '%s\n' "$bench_pid" > "$scratch/$ownership-client.pid"
		trap 'status=$?; trap - EXIT; stop_benchmark_child; printf "cleared=%s\n" "$bench_pid" > "$scratch/$ownership-cleanup"; exit "$status"' EXIT
		curl() { printf 'unexpected coordinator call\n' >> "$scratch/$ownership-calls"; return 99; }
		inject_benchmark_fault
	) >"$scratch/$ownership.out" 2>"$scratch/$ownership.err" || status=$?
	[[ $status == 1 && ! -e $scratch/$ownership-calls ]]
	grep -q 'not a current owned running child' "$scratch/$ownership.err"
	grep -qx 'cleared=' "$scratch/$ownership-cleanup"
	owned_pid=$(<"$scratch/$ownership-client.pid")
	if kill -0 "$owned_pid" 2>/dev/null; then printf 'negative-case client survived cleanup\n' >&2; exit 1; fi
done
# Exercise the complete runner wiring with only tiny shell stand-ins. The fake
# go command copies these fixtures; it never invokes a compiler.
mkdir -p "$scratch/bin" "$scratch/base-server"
cat > "$scratch/bin/go" <<'MOCK'
#!/usr/bin/env bash
set -eu
printf '%s|%s\n' "$PWD" "$*" >> "$MOCK_HOME/builds"
while [[ $1 != -o ]]; do shift; done
output=$2
case $output in
*/rhiza-bench) cp "$MOCK_HOME/bench" "$output" ;;
*/rhiza) cp "$MOCK_HOME/node" "$output" ;;
*) exit 91 ;;
esac
MOCK
cat > "$scratch/bin/git" <<'MOCK'
#!/usr/bin/env bash
case "$*" in *rev-parse*) printf '%040d\n' 1 ;; *grep*) exit 0 ;; *) exit 92 ;; esac
MOCK
cat > "$scratch/bin/docker" <<'MOCK'
#!/usr/bin/env bash
if [[ $1 == run && " $* " == *' -d '* ]]; then printf '%064d\n' 1; fi
if [[ $1 == rm && $MOCK_MODE == kv-resource-rm-fail ]]; then exit 41; fi
if [[ $1 == ps ]]; then
 if [[ $MOCK_MODE == kv-resource-ps-fail ]]; then exit 42; fi
 if [[ $MOCK_MODE == kv-resource-still-present ]]; then printf '%064d\n' 1; fi
fi
exit 0
MOCK
cat > "$scratch/node" <<'MOCK'
#!/usr/bin/env bash
printf '%s\n' "$$" >> "$MOCK_HOME/nodes"
if [[ $MOCK_MODE == kv-resource-* ]]; then
 mkdir -p "$MOCK_HOME/proc/$$"
 printf '%s (fake) S' "$$" > "$MOCK_HOME/proc/$$/stat"
 for _ in {1..18}; do printf ' 0' >> "$MOCK_HOME/proc/$$/stat"; done
 printf ' 123\n' >> "$MOCK_HOME/proc/$$/stat"
 printf 'Pid: %s\nVmRSS: 10 kB\nVmHWM: 20 kB\nRssAnon: 7 kB\nRssFile: 3 kB\nRssShmem: 0 kB\n' "$$" > "$MOCK_HOME/proc/$$/status"
fi
exec sleep 60
MOCK
cat > "$scratch/bench" <<'MOCK'
#!/usr/bin/env bash
set -eu
printf '%s\n' "$$" > "$MOCK_HOME/bench.pid"
printf '%s\n' "$*" > "$MOCK_HOME/bench.args"
if [[ $MOCK_MODE == kv-resource-* ]]; then sleep 0.2; fi
control=
pid=
while [[ $# -gt 0 ]]; do
 case $1 in -fault-control-file) control=$2; shift ;; -fault-pid) pid=$2; shift ;; esac
 shift
done
if [[ -n $control ]]; then
 printf '%s\n' "$pid" > "$MOCK_HOME/fault.pid"
 printf 'http://127.0.0.1:1234/0123456789abcdef0123456789abcdef' > "$control"
 while [[ ! -f $MOCK_HOME/release ]]; do sleep 0.01; done
fi
window=null
if [[ -n $control ]]; then
 if [[ $MOCK_MODE == after-last || $MOCK_MODE == no-witness ]]; then
  window='{"attempted":true,"signal_succeeded":true,"overlap":false,"witnesses":0,"reason":"no_completed_interval_spans_signal"}'
 else
  if [[ $MOCK_MODE == bypass-no-correlation ]]; then
   window='{"attempted":true,"signal_succeeded":true,"overlap":true,"witnesses":1,"rerouted_witnesses":0,"reason":"qualified"}'
  else
   window='{"attempted":true,"signal_succeeded":true,"overlap":true,"witnesses":1,"rerouted_witnesses":1,"reason":"qualified"}'
  fi
 fi
fi
if [[ $MOCK_MODE == client-error ]]; then
 printf '{"partial":"client evidence"}\n'
 exit 42
fi
if [[ $MOCK_MODE == ingress-no-bypass ]]; then
 printf '{"requests":4,"successes":2,"errors":2,"max_ms":1,"receipt_oracle":"sql-insert-id-v1","fault_window":%s}\n' "$window"
 exit 0
fi
if [[ $MOCK_MODE == slow-good ]]; then
 printf '{"requests":4,"successes":3,"errors":1,"error_kinds":{"transport":1,"http_0":1},"slow_proxy_committed":1,"slow_proxy_timeout_witness":1}\n'
 exit 0
fi
if [[ $MOCK_MODE == slow-extra-* ]]; then
 case "$MOCK_MODE" in
  slow-extra-receipt) kinds='"transport":1,"http_0":1,"receipt":1,"http_200":1' ;;
  slow-extra-http) kinds='"transport":1,"http_0":1,"http_503":1' ;;
  slow-extra-transport) kinds='"transport":2,"http_0":2' ;;
 esac
 printf '{"requests":4,"successes":2,"errors":2,"error_kinds":{%s},"slow_proxy_committed":1,"slow_proxy_timeout_witness":1}\n' "$kinds"
 exit 0
fi
printf '{"requests":4,"successes":4,"errors":0,"max_ms":1,"receipt_oracle":"sql-insert-id-v1","fault_window":%s,"ingress_reroutes":1,"ingress_reroute_after_signal":true}\n' "$window"
MOCK
cat > "$scratch/bin/curl" <<'MOCK'
#!/usr/bin/env bash
set -eu
for url in "$@"; do :; done
case $url in
*/ready)
 if [[ $MOCK_MODE == kv-resource-* ]]; then
  for _ in {1..100}; do
   if [[ -d $MOCK_HOME/proc && $(find "$MOCK_HOME/proc" -name status | wc -l) -eq 3 ]]; then exit 0; fi
   sleep 0.01
  done
  exit 1
 fi ;;
*/metrics/object-store) printf '{"http_requests":0}\n' ;;
*/recovery/status) printf '{"archive_tip":2}\n' ;;
*/fault)
 case $MOCK_MODE in before-first) exit 22 ;; signal-failure) exit 47 ;; esac
 kill -KILL "$(cat "$MOCK_HOME/fault.pid")"
 touch "$MOCK_HOME/release"
 printf '{"attempted":true,"signal_succeeded":true}\n' ;;
*/sql/query)
 if [[ $MOCK_MODE == shifted ]]; then printf '{"rows":[[4,3]]}\n'; else printf '{"rows":[[4,4]]}\n'; fi ;;
*/graph/query)
 if [[ $MOCK_MODE == graph-duplicate ]]; then printf '{"rows":[[0],[1],[1],[3]]}\n'; else printf '{"rows":[[0],[1],[2],[3]]}\n'; fi ;;
*/kv/get)
 if [[ $MOCK_MODE == kv-bad-value ]]; then printf '{"found":true,"value":"eA=="}\n'; else printf '{"found":true,"value":"dg=="}\n'; fi ;;
*/request/status)
 if [[ $MOCK_MODE == kv-resource-* ]]; then sleep 0.15; fi
 if [[ $MOCK_MODE == graph-bad-receipt || $MOCK_MODE == kv-bad-receipt ]]; then printf '{"state":"unknown_or_expired"}\n'; else printf '{"state":"committed","receipt":{"status":"committed","applied":true,"slot":1,"retry_through_slot":2}}\n'; fi ;;
esac
MOCK
cat > "$scratch/bin/cat" <<'MOCK'
#!/usr/bin/env bash
case ${1:-} in
/proc/*/stat) printf '1 (mock node) S 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 123\n' ;;
*) exec /bin/cat "$@" ;;
esac
MOCK
cat > "$scratch/wait-env" <<'MOCK'
# Simulate the three alternate visible statuses only after reaping the exact
# mock target. The helper-only tests above exercise genuine wait statuses.
wait() {
 if [[ ${MOCK_MODE:-} == wait-* && ${1:-} == "$(cat "$MOCK_HOME/fault.pid")" ]]; then
  builtin wait "$1" || true
  case $MOCK_MODE in wait-normal) return 0 ;; wait-crash) return 139 ;; wait-error) return 127 ;; esac
 fi
 builtin wait "$@"
}
MOCK
chmod +x "$scratch/bin/"* "$scratch/node" "$scratch/bench"
cat > "$scratch/bin/date" <<'MOCK'
#!/bin/sh
if [ "${1:-}" = +%s%N ]; then printf '1234567890123456789\n'; else exec /bin/date "$@"; fi
MOCK
chmod +x "$scratch/bin/date"
for mode in kv-resource-good kv-resource-rm-fail kv-resource-ps-fail kv-resource-still-present kv-good kv-bad-value kv-bad-receipt graph-good graph-duplicate graph-bad-receipt normal bypass bypass-no-correlation ingress-no-bypass client-error shifted before-first after-last no-witness signal-failure wait-normal wait-crash wait-error slow-good slow-extra-receipt slow-extra-http slow-extra-transport; do
 mkdir "$scratch/$mode"
 # Each run's stand-ins and process evidence remain in its own scratch scope.
 cp "$scratch/node" "$scratch/bench" "$scratch/$mode/"
 fault=n0
 bypass=none
 expect_ingress_failure=0
 slow_ingress=0
 profile=sql
 resource=0
 if [[ $mode == kv-resource-* ]]; then resource=1; fi
 if [[ $mode == graph-* ]]; then fault=none; profile=graph; fi
 if [[ $mode == kv-* ]]; then fault=none; profile=kv; fi
 if [[ $mode == bypass || $mode == bypass-no-correlation ]]; then fault=n1; bypass=n2; fi
 if [[ $mode == ingress-no-bypass ]]; then fault=n1; expect_ingress_failure=1; fi
 if [[ $mode == slow-* ]]; then fault=none; slow_ingress=1; expect_ingress_failure=1; fi
 [[ $mode != shifted ]] || fault=none
 status=0
 BASH_ENV="$scratch/wait-env" MOCK_HOME="$scratch/$mode" MOCK_MODE="$mode" PATH="$scratch/bin:$PATH" TMPDIR="$scratch/$mode" RHIZA_HA_RESOURCE="$resource" RHIZA_RSS_PROC_ROOT="$scratch/$mode/proc" \
 RHIZA_SERVER_BENCH_REQUESTS=4 RHIZA_SERVER_BENCH_CONCURRENCY=2 RHIZA_SERVER_BENCH_PROFILE="$profile" RHIZA_SERVER_BENCH_FAULT_AFTER=0 RHIZA_SERVER_BENCH_FAILED_NODE="$fault" RHIZA_SERVER_BENCH_BYPASS_NODE="$bypass" RHIZA_SERVER_BENCH_EXPECT_INGRESS_FAILURE="$expect_ingress_failure" RHIZA_SERVER_BENCH_SLOW_INGRESS="$slow_ingress" \
 bash "$here/run-server-reference.sh" "$scratch/base-server" "$scratch/$mode/result.json" >"$scratch/$mode/stdout" 2>"$scratch/$mode/stderr" || status=$?
 if [[ $mode == graph-good ]]; then
  [[ $status == 0 ]]
  jq -e '.profile == "graph" and .receipt_oracle == "graph-all-committed-and-id-set-v1"' "$scratch/$mode/result.json" >/dev/null
 elif [[ $mode == kv-good || $mode == kv-resource-good ]]; then
  [[ $status == 0 ]]
  jq -e '.profile == "kv" and .receipt_oracle == "kv-all-committed-and-value-v1" and .verification.verified_keys == 4' "$scratch/$mode/result.json" >/dev/null
  if [[ $mode == kv-resource-good ]]; then
   jq -e 'all(.resources.phases[]; .rss_at_sampled_peak == {anon_bytes:21504,file_bytes:9216,shmem_bytes:0})' "$scratch/$mode/result.json" >/dev/null
   jq -e '.publication.reported_archive_tip == 2 and (.resources.phases|length == 2) and all(.resources.phases[]; .first_cluster_rss_bytes == 30720 and .last_cluster_rss_bytes == 30720 and .sampled_cluster_rss_peak_bytes == 30720)' "$scratch/$mode/result.json" >/dev/null
   grep -qx 0 "$scratch/$mode/result-cleanup.exit"
  fi
 elif [[ $mode == kv-resource-* ]]; then
  [[ $status == 1 ]]
  grep -qx 1 "$scratch/$mode/result-cleanup.exit"
 elif [[ $mode == normal || $mode == bypass ]]; then
  [[ $status == 0 ]]
  jq -e '.fault_overlap.overlap == true and .fault_exit_status == 137 and .receipt_oracle == "sql-insert-id-v1" and (.client_sha256 | length == 64)' "$scratch/$mode/result.json" >/dev/null
  grep -qx 'fault_exit_status=137' "$scratch/$mode/result-fault-metadata.txt"
  if [[ $mode == bypass ]]; then
   jq -e '.failure_mode == "ingress-sigkill-benchmark-client-reroute" and .bypass_node == "n2"' "$scratch/$mode/result.json" >/dev/null
   grep -q -- '-fallback-url http://127.0.0.1:18102' "$scratch/$mode/bench.args"
  fi
 else
  [[ $status != 0 ]]
  if [[ $mode == wait-* ]]; then
   case $mode in wait-normal) raw=0; want=1 ;; wait-crash) raw=139; want=139 ;; wait-error) raw=127; want=127 ;; esac
   [[ $status == "$want" ]]
   grep -qx "fault_exit_status=$raw" "$scratch/$mode/result-fault-metadata.txt"
   jq -e --argjson raw "$raw" '.qualification == "not_qualified" and .fault_exit_status == $raw' "$scratch/$mode/result.json" >/dev/null
  elif [[ $mode == client-error ]]; then
   [[ $status == 42 ]]
   grep -qx 42 "$scratch/$mode/result-client.exit"
   jq -e '.partial == "client evidence"' "$scratch/$mode/result-client.raw" >/dev/null
  elif [[ $mode == ingress-no-bypass ]]; then
   [[ $status == 1 ]]
   grep -qx 0 "$scratch/$mode/result-client.exit"
   jq -e '.qualification == "expected_ingress_failure" and .errors == 2 and .fault_window.overlap == true' "$scratch/$mode/result.json" >/dev/null
  elif [[ $mode == slow-good ]]; then
   [[ $status == 1 ]]
   jq -e '.qualification == "expected_ingress_failure" and .errors == 1' "$scratch/$mode/result.json" >/dev/null
  elif [[ $mode == slow-extra-* ]]; then
   [[ $status == 1 ]]
   jq -e 'has("qualification") | not' "$scratch/$mode/result.json" >/dev/null
  elif [[ $mode == graph-* || $mode == kv-* ]]; then [[ $status == 1 ]];
  elif [[ $mode == signal-failure ]]; then [[ $status == 47 ]];
  elif [[ $mode == bypass-no-correlation ]]; then grep -q 'no successful same-request fault witness' "$scratch/$mode/stderr"
  elif [[ $mode != shifted ]]; then grep -Eq 'fault (coordinator failed|interval not qualified)' "$scratch/$mode/stderr"; fi
 fi
 if [[ $mode == graph-* ]]; then
  grep -q -- '-path /graph/execute' "$scratch/$mode/bench.args"
 elif [[ $mode == kv-* ]]; then
  grep -q -- '-path /kv/put' "$scratch/$mode/bench.args"
 else
  grep -q -- '-verify-insert-receipt' "$scratch/$mode/bench.args"
 fi
 if [[ $mode != shifted && $mode != slow-* && $mode != graph-* && $mode != kv-* ]]; then grep -q -- '-fault-start-time 123' "$scratch/$mode/bench.args"; fi
 grep -Fq "$scratch/base-server|build -o" "$scratch/$mode/builds"
 grep -Fq "$(cd "$here/.." && pwd)|build -o" "$scratch/$mode/builds"
 while IFS= read -r pid; do
  if kill -0 "$pid" 2>/dev/null; then printf 'mock owned process survived: %s\n' "$pid" >&2; exit 1; fi
 done < <(cat "$scratch/$mode/nodes" "$scratch/$mode/bench.pid")
done

# Runtime failure log filtering: healthy runs reject deferred sync errors,
# while active SIGKILL fault runs tolerate expected peer-sync deadline/cancel
# deferral toward the killed voter without hiding real errors.
cat >"$scratch/fault-node.log" <<'EOF'
2026/12/07 06:15:50 failed to sufficiently increase receive buffer size (was: 1024 kiB, wanted: 7168 kiB, got: 2048 kiB). See https://github.com/quic-go/quic-go/wiki/UDP-Buffer-Sizes for details.
2026/12/07 06:16:49 operation sync deferred: error_class=deadline error_code_known=false
EOF
[[ $(count_runtime_failure_lines "$scratch/fault-node.log" none) == 1 ]]
[[ $(count_runtime_failure_lines "$scratch/fault-node.log" n1) == 0 ]]
printf '2026/12/07 06:16:50 unexpected runtime error\n' >>"$scratch/fault-node.log"
[[ $(count_runtime_failure_lines "$scratch/fault-node.log" n1) == 1 ]]

printf 'server oracle helpers + mocked runner cases PASS\n'
