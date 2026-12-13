#!/usr/bin/env bash

set -euo pipefail

curl() { command curl --connect-timeout 2 --max-time 30 "$@"; }

record_service_child() {
	[[ ${RHIZA_SERVICE_READ_EXPERIMENT:-0} == 1 ]] || return 0
	local child=$1 role=$2 status=$3 state=gone
	if kill -0 "$child" 2>/dev/null; then state=alive; fi
	printf '%s\t%s\t%s\t%s\n' "$child" "$role" "$status" "$state" >> "$run_dir/children.tsv"
}

# The PID remains an owned, unwaited child until wait clears it. Only a running
# shell job may be signalled; never signal a stale PID after an explicit wait.
stop_benchmark_child() {
	[[ -n ${bench_pid:-} ]] || return 0
	if jobs -pr | grep -qx "$bench_pid"; then
		kill -KILL "$bench_pid" 2>/dev/null || true
	fi
	local status=0
	wait "$bench_pid" 2>/dev/null || status=$?
	record_service_child "$bench_pid" driver "$status"
	if [[ -n ${output_file:-} ]]; then printf '%s\n' "$status" > "${output_file%.json}-client.exit"; fi
	bench_pid=
}

wait_benchmark_child() {
	local status=0
	if [[ -n ${rss_pid:-} ]]; then
		while jobs -pr | grep -qx "$bench_pid"; do
			if ! jobs -pr | grep -qx "$rss_pid"; then
				wait "$rss_pid" || status=$?
				rss_pid=
				[[ $status != 0 ]] || status=1
				return "$status"
			fi
			sleep 0.1
		done
	fi
	wait "$bench_pid" || status=$?
	record_service_child "$bench_pid" driver "$status"
	bench_pid=
	if [[ -n ${output_file:-} ]]; then printf '%s\n' "$status" > "${output_file%.json}-client.exit"; fi
	return "$status"
}

wait_fault_child() {
	local status=0
	wait "$failed_pid" || status=$?
	fault_exit_status=$status
	failed_pid= # never signal an explicitly waited handle during failure cleanup
	if [[ $status != 137 ]]; then
		printf 'fault child exit not qualified: observed=%s expected=137\n' "$status" >&2
		[[ $status != 0 ]] || return 1
		return "$status"
	fi
}

verify_benchmark_rows() {
	# INTEGER PRIMARY KEY uniqueness plus N total and N in [0,N) proves the set.
	jq -e --argjson requests "$1" '.rows == [[$requests, $requests]]' >/dev/null
}

verify_graph_benchmark_rows() {
	jq -e --argjson requests "$1" '[.rows[][0]] | sort == [range(0; $requests)]' >/dev/null
}

verify_graph_benchmark_receipt() {
	jq -e '.state == "committed" and .receipt.status == "committed" and .receipt.applied == true and (.receipt.error_code // "") == "" and .receipt.slot > 0 and .receipt.retry_through_slot >= .receipt.slot' >/dev/null
}

inject_benchmark_fault() {
	if ! jobs -pr | grep -qx "$failed_pid"; then
		printf 'fault target is not a current owned running child; refusing injection\n' >&2
		return 1
	fi
	# The client already pinned the birth identity with a pidfd before requests.
	# A single call records/signals/checks in its monotonic clock domain.
	local status=0
	curl -fsS --max-time 2 -X POST "$control_url/fault" || status=$?
	if [[ $status != 0 ]]; then
		printf 'fault coordinator failed; interruption not qualified\n' >&2
		return "$status"
	fi
}

count_runtime_failure_lines() {
	local log=$1 fault_mode=${2:-none}
	local matches
	matches=$(grep -Ei 'error|failed|timeout' "$log" | grep -Eiv 'failed to sufficiently increase receive buffer size' || true)
	if [[ $fault_mode != none ]]; then
		matches=$(printf '%s\n' "$matches" | grep -Eiv 'operation sync deferred: error_class=(deadline|canceled)\b' || true)
	fi
	printf '%s\n' "$matches" | grep -c . || true
}

verify_store_disabled() {
	local response
	response=$(curl -sS -w '\n%{http_code}' "$1/metrics/object-store") || return 1
	[[ ${response##*$'\n'} == 404 ]] &&
		jq -se 'length == 1 and .[0].code == "object_store_disabled"' <<<"${response%$'\n'*}" >/dev/null
}

object_stats() {
	local node index raw row
	local -a rows=()
	if [[ ${store_mode:-s3} == disk ]]; then
		for node in "${metric_nodes[@]}"; do
			index=${node#n}
			verify_store_disabled "http://127.0.0.1:$((base_http_port + index))" || return 1
		done
		# Empty, not a fabricated set of zero-valued provider counters.
		echo '{}'
		return
	fi
	for node in "${metric_nodes[@]}"; do
		index=${node#n}
		raw=$(curl -fsS "http://127.0.0.1:$((base_http_port + index))/metrics/object-store") || {
			printf 'object stats unavailable: %s\n' "$node" >&2
			return 1
		}
		row=$(jq -cse --arg node "$node" '
			if length == 1 and (.[0] | type == "object" and has("http_requests")
				and all(.[]; type == "number" and . >= 0 and . == floor))
			then {node:$node,stats:.[0]} else error("invalid object stats: " + $node) end' <<<"$raw") || return 1
		rows+=("$row")
	done
	printf '%s\n' "${rows[@]}" | jq -cse --arg failed "$failed_node" --argjson baseline "${1:-null}" '
		(($baseline // .[0].stats) | keys) as $fields
		| if map(.node) != (["n0","n1","n2"] - [$failed]) or any(.[]; (.stats|keys) != $fields)
		  then error("object stats voter or field mismatch") else . end
		| reduce .[] as $item ({}; reduce ($item.stats | to_entries[]) as $entry (. ; .[$entry.key] = ((.[$entry.key] // 0) + $entry.value)))'
}

# Unit mocks source only the same small helpers used by the actual runner.
if [[ ${BASH_SOURCE[0]} != "$0" ]]; then return 0; fi

if [[ $# -ne 2 ]]; then
	printf 'usage: %s SOURCE_DIR OUTPUT_FILE\n' "$0" >&2
	exit 2
fi

source_dir=$(cd "$1" && pwd)
client_source_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
client_revision=$(git -C "$client_source_dir" rev-parse HEAD)
output_file=$2
requests=${RHIZA_SERVER_BENCH_REQUESTS:-100000}
concurrency=${RHIZA_SERVER_BENCH_CONCURRENCY:-16}
failed_node=${RHIZA_SERVER_BENCH_FAILED_NODE:-none}
target_node=${RHIZA_SERVER_BENCH_TARGET_NODE:-n1}
bypass_node=${RHIZA_SERVER_BENCH_BYPASS_NODE:-none}
slow_ingress=${RHIZA_SERVER_BENCH_SLOW_INGRESS:-0}
expect_ingress_failure=${RHIZA_SERVER_BENCH_EXPECT_INGRESS_FAILURE:-0}
durability=${RHIZA_SERVER_BENCH_DURABILITY:-async}
store_mode=${RHIZA_SERVER_BENCH_STORE:-s3}
roster_driver=${RHIZA_BENCH_ROSTER_DRIVER:-}
if [[ $store_mode != s3 && $store_mode != disk ]]; then exit 2; fi
if [[ $store_mode == disk && -z $roster_driver ]]; then exit 2; fi
if [[ -n $roster_driver && ( ! -x $roster_driver || $durability != async || ${RHIZA_HA_RESOURCE:-0} != 1 ) ]]; then exit 2; fi
profile=${RHIZA_SERVER_BENCH_PROFILE:-sql}
fault_after=${RHIZA_SERVER_BENCH_FAULT_AFTER:-1}
max_fault_latency_ms=${RHIZA_SERVER_BENCH_MAX_FAULT_LATENCY_MS:-1500}
base_http_port=${RHIZA_SERVER_BENCH_HTTP_PORT:-18100}
base_peer_port=${RHIZA_SERVER_BENCH_PEER_PORT:-19100}
s3_port=${RHIZA_SERVER_BENCH_S3_PORT:-19000}
if [[ ! $requests =~ ^[1-9][0-9]*$ || ! $concurrency =~ ^[1-9][0-9]*$ || $concurrency -gt $requests ]]; then
	printf 'request count and concurrency must be positive, with concurrency <= requests\n' >&2
	exit 2
fi
if [[ $failed_node != none && $failed_node != n0 && $failed_node != n1 && $failed_node != n2 ]]; then
	printf 'RHIZA_SERVER_BENCH_FAILED_NODE must be none, n0, n1, or n2\n' >&2
	exit 2
fi
if [[ $target_node != n0 && $target_node != n1 && $target_node != n2 ]]; then
	printf 'RHIZA_SERVER_BENCH_TARGET_NODE must be n0, n1, or n2\n' >&2
	exit 2
fi
if [[ $durability != async && $durability != before-ack ]]; then
	printf 'RHIZA_SERVER_BENCH_DURABILITY must be async or before-ack\n' >&2
	exit 2
fi
if [[ $profile != sql && $profile != graph && $profile != kv ]]; then
	printf 'RHIZA_SERVER_BENCH_PROFILE must be sql, kv, or graph\n' >&2
	exit 2
fi
if [[ $profile != sql && ( $failed_node != none || $bypass_node != none || $slow_ingress != 0 ) ]]; then
	printf 'non-SQL benchmark supports healthy operation only\n' >&2
	exit 2
fi
if [[ $bypass_node != none && $bypass_node != n0 && $bypass_node != n1 && $bypass_node != n2 ]]; then
	printf 'RHIZA_SERVER_BENCH_BYPASS_NODE must be none, n0, n1, or n2\n' >&2
	exit 2
fi
if [[ $expect_ingress_failure != 0 && $expect_ingress_failure != 1 ]]; then
	printf 'RHIZA_SERVER_BENCH_EXPECT_INGRESS_FAILURE must be 0 or 1\n' >&2
	exit 2
fi
if [[ $slow_ingress != 0 && $slow_ingress != 1 ]]; then printf 'slow ingress must be 0 or 1\n' >&2; exit 2; fi
if [[ $slow_ingress == 1 && $failed_node != none ]]; then printf 'slow ingress cannot be combined with node kill\n' >&2; exit 2; fi
if [[ $expect_ingress_failure == 1 && (($failed_node != "$target_node" && $slow_ingress != 1) || $bypass_node != none) ]]; then
	printf 'expected ingress failure requires the target to fail and no bypass\n' >&2
	exit 2
fi
if [[ $failed_node == "$target_node" && ($bypass_node == "$target_node" || ($bypass_node == none && $expect_ingress_failure != 1)) ]]; then
	printf 'failed ingress requires a distinct bypass node\n' >&2
	exit 2
fi
if [[ $bypass_node != none && (($failed_node != "$target_node" && $slow_ingress != 1) || $bypass_node == "$target_node") ]]; then
	printf 'bypass mode requires the failed node to be the target and a distinct bypass node\n' >&2
	exit 2
fi
if [[ ! $fault_after =~ ^[0-9]+([.][0-9]+)?$ ]]; then
	printf 'RHIZA_SERVER_BENCH_FAULT_AFTER must be seconds expressed as a non-negative number\n' >&2
	exit 2
fi
if [[ ! $max_fault_latency_ms =~ ^[1-9][0-9]*([.][0-9]+)?$ ]]; then
	printf 'RHIZA_SERVER_BENCH_MAX_FAULT_LATENCY_MS must be a positive number\n' >&2
	exit 2
fi

run_dir=$(mktemp -d "${TMPDIR:-/tmp}/rhiza-server-bench.XXXXXX")
container="rhiza-bench-s3-$$"
container_started=0
container_id=
bench_pid=
rss_pid=
stop_rss_sampler() {
	[[ -n $rss_pid ]] || return 0
	touch "$run_dir/rss-stop"
	local sampler_status=0
	wait "$rss_pid" || sampler_status=$?
	rss_pid=
	return "$sampler_status"
}
cleanup() {
	set +e
	local cleanup_failed=0
	stop_benchmark_child
	stop_rss_sampler || cleanup_failed=1
	output_stem=$(basename "$output_file" .json)
	if [[ -n ${result_file:-} && -f $result_file ]]; then
		cp "$result_file" "$(dirname "$output_file")/$output_stem-client.raw"
	fi
	for log in "$run_dir"/node-*.log; do
		[[ -f $log ]] || continue
		cp "$log" "$(dirname "$output_file")/$output_stem-$(basename "$log")"
	done
	if [[ -f $run_dir/fault-metadata.txt ]]; then
		cp "$run_dir/fault-metadata.txt" "$(dirname "$output_file")/$output_stem-fault-metadata.txt"
	fi
	for pid_file in "$run_dir"/node-*.pid; do
		[[ -f $pid_file ]] || continue
		pid=$(<"$pid_file")
		if jobs -pr | grep -qx "$pid"; then kill "$pid" 2>/dev/null || true; fi
		if [[ ${RHIZA_HA_RESOURCE:-0} == 1 ]]; then
			for _ in {1..200}; do jobs -pr | grep -qx "$pid" || break; sleep 0.1; done
			if jobs -pr | grep -qx "$pid"; then kill -KILL "$pid" 2>/dev/null || true; cleanup_failed=1; fi
		fi
		child_status=0
		wait "$pid" 2>/dev/null || child_status=$?
		record_service_child "$pid" node "$child_status"
		if kill -0 "$pid" 2>/dev/null; then cleanup_failed=1; fi
	done
	if [[ ${RHIZA_SERVICE_READ_EXPERIMENT:-0} == 1 && -f $run_dir/children.tsv ]]; then
		cp "$run_dir/children.tsv" "${output_file%.json}-children-cleanup.tsv"
	fi
	# Only inspect the stopped surviving ingress, and only after the normal
	# request, receipt, read and fault gates have all succeeded.
	if [[ $exit_status == 0 && $cleanup_failed == 0 && -n ${RHIZA_WITNESS_READER:-} && $failed_node != none ]]; then
		RHIZA_WITNESS_WAL="$run_dir/node-$target_index/qlog" RHIZA_WITNESS_MEMBERS="$members" \
			RHIZA_WITNESS_FAILED="$failed_id" RHIZA_WITNESS_REQUEST="bench-$witness_id" \
			RHIZA_WITNESS_SLOT="$witness_slot" RHIZA_WITNESS_RESULT="$run_dir/witness.json" \
			"$RHIZA_WITNESS_READER" -test.run '^TestInspectBenchmarkWitness$' -test.v &&
			jq -e --slurpfile proof "$run_dir/witness.json" 'select(($proof|length)==1) | .witness=$proof[0]' "$output_file" > "$run_dir/qualified.json" &&
			mv "$run_dir/qualified.json" "$output_file" || cleanup_failed=1
	fi
	if [[ ${RHIZA_HA_RESOURCE:-0} == 1 ]]; then
		if [[ $container_started == 1 ]]; then
			docker rm -f "$container_id" >/dev/null 2>&1 || cleanup_failed=1
			remaining=$(docker ps -aq --no-trunc --filter "id=$container_id") || cleanup_failed=1
			[[ -z $remaining ]] || cleanup_failed=1
		fi
	else
		docker rm -f "$container" >/dev/null 2>&1 || true
	fi
	case "$run_dir" in
		"${TMPDIR:-/tmp}"/rhiza-server-bench.*) rm -rf -- "$run_dir" ;;
	esac
	[[ ! -e $run_dir ]] || cleanup_failed=1
	if [[ ${RHIZA_HA_RESOURCE:-0} == 1 ]]; then printf '%s\n' "$cleanup_failed" > "${output_file%.json}-cleanup.exit"; fi
	return "$cleanup_failed"
}
finish() {
	local exit_status=$? cleanup_status=0
	trap - EXIT
	cleanup || cleanup_status=$?
	if [[ $exit_status == 0 ]]; then exit_status=$cleanup_status; fi
	exit "$exit_status"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [[ -n ${RHIZA_SERVICE_SERVER_BIN:-} ]]; then
	cp -- "$RHIZA_SERVICE_SERVER_BIN" "$run_dir/rhiza"
elif [[ ${RHIZA_GRAPH_GROUP_WITNESS:-0} == 1 ]]; then
	[[ $profile == graph ]] || { echo 'group witness requires graph profile' >&2; exit 2; }
	# Instrument both revisions identically. The extra counter and test hooks
	# mean these timings are not identical to a production binary.
	if grep -Fq 'results, err := g.db.OrderedUpdateStopOnRejectionContext(ctx, callbacks)' "$source_dir/pkg/materializer/graph_enabled.go"; then
		awk '
			/results, err := g.db.OrderedUpdateStopOnRejectionContext\(ctx, callbacks\)/ {
				print; print "\t\tif err == nil { localtesthooks.Hit(\"graph-benchmark:ordered-group-committed\") }"; count++; next
			}
			{print}
			END {if (count != 1) exit 1}
		' "$source_dir/pkg/materializer/graph_enabled.go" > "$run_dir/graph_enabled.go"
		jq -n --arg dst "$source_dir/cmd/rhiza/graph_bench_hook.go" \
			--arg src "$client_source_dir/benchmarks/graph-group-hook.go.txt" \
			--arg graph_dst "$source_dir/pkg/materializer/graph_enabled.go" --arg graph_src "$run_dir/graph_enabled.go" \
			'{Replace: {($dst): $src, ($graph_dst): $graph_src}}' > "$run_dir/overlay.json"
	else
		jq -n --arg dst "$source_dir/cmd/rhiza/graph_bench_hook.go" \
			--arg src "$client_source_dir/benchmarks/graph-group-hook.go.txt" \
			'{Replace: {($dst): $src}}' > "$run_dir/overlay.json"
	fi
	(cd "$source_dir" && CGO_ENABLED=0 go build -tags rhiza_local_testhooks -overlay "$run_dir/overlay.json" -o "$run_dir/rhiza" ./cmd/rhiza)
else
	(cd "$source_dir" && CGO_ENABLED=0 go build -o "$run_dir/rhiza" ./cmd/rhiza)
fi
# Both server revisions use the exact same candidate client/oracle, not each
# revision's potentially different receipt parser or fault instrumentation.
client_build=()
if [[ -n ${RHIZA_WITNESS_READER:-} ]]; then
	[[ $profile == sql && $bypass_node == none && ${RHIZA_HA_RESOURCE:-0} == 1 && -x $RHIZA_WITNESS_READER ]] || exit 2
	# Instrument the common benchmark client only. Preserve the exact request
	# paired with the coordinator's last recorded monotonic interval.
	source_file="$client_source_dir/cmd/rhiza-bench/main.go"
	awk '
		/^type requestInterval struct {/ { print; print "requestID int"; a++; next }
		/^type faultWindow struct {/ { print; print "WitnessRequestID *int"; b++; next }
		/interval := &requestInterval[{][}]/ { print "interval := &requestInterval{requestID: id}"; c++; next }
		/result.Witnesses[+][+]/ { print "result.WitnessRequestID = &interval.requestID"; d++ }
		{print}
		END { if (a!=1 || b!=1 || c!=1 || d!=1) exit 1 }
	' "$source_file" > "$run_dir/client.go"
	jq -n --arg src "$source_file" --arg dst "$run_dir/client.go" '{Replace:{($src):$dst}}' > "$run_dir/client-overlay.json"
	client_build=(-overlay "$run_dir/client-overlay.json")
fi
(cd "$client_source_dir" && CGO_ENABLED=0 go build "${client_build[@]+"${client_build[@]}"}" -o "$run_dir/rhiza-bench" ./cmd/rhiza-bench)
if command -v sha256sum >/dev/null; then
	client_sha256=$(sha256sum "$run_dir/rhiza-bench" | awk '{print $1}')
else
	client_sha256=$(shasum -a 256 "$run_dir/rhiza-bench" | awk '{print $1}')
fi

store_env=()
if [[ $store_mode == s3 ]]; then
	mkdir -p "$run_dir/s3-data"
	container_id=$(docker run --rm -d --name "$container" -p "$s3_port:9000" --user "$(id -u):$(id -g)" \
		-v "$run_dir/s3-data:/data" \
		-e ROOT_ACCESS_KEY=rhiza-e2e -e ROOT_SECRET_KEY=rhiza-e2e-secret \
		ghcr.io/versity/versitygw@sha256:30292fc2eeacc67a36993b01f7a7a5e3361a19cced0e80c1d71cfa2a4b0a2499 \
		--port :9000 --health /_/health posix /data)
	container_started=1
	[[ $container_id =~ ^[0-9a-f]{64}$ ]] || { echo 'invalid created container identity' >&2; exit 1; }
	if [[ ${RHIZA_HA_RESOURCE:-0} == 1 ]]; then printf '%s\n' "$container_id" > "${output_file%.json}-container.id"; fi
	for _ in {1..100}; do
		curl -fsS "http://127.0.0.1:$s3_port/_/health" >/dev/null 2>&1 && break
		sleep 0.1
	done
	curl -fsS "http://127.0.0.1:$s3_port/_/health" >/dev/null
	docker run --rm --add-host host.docker.internal:host-gateway \
		-e AWS_ACCESS_KEY_ID=rhiza-e2e -e AWS_SECRET_ACCESS_KEY=rhiza-e2e-secret \
		-e AWS_DEFAULT_REGION=us-east-1 \
		amazon/aws-cli@sha256:83f8ffe939569070c5b66d22231862ab78718766d9d8e4c44ca84dd0be5569a5 \
		--endpoint-url "http://host.docker.internal:$s3_port" s3 mb s3://rhiza >/dev/null
	store_env=(
		RHIZA_OBJSTORE_PROVIDER=s3 RHIZA_OBJSTORE_ENDPOINT="127.0.0.1:$s3_port" RHIZA_OBJSTORE_BUCKET=rhiza
		RHIZA_OBJSTORE_PREFIX=server-bench RHIZA_OBJSTORE_REGION=us-east-1 RHIZA_OBJSTORE_INSECURE=true
		RHIZA_OBJSTORE_ACCESS_KEY=rhiza-e2e RHIZA_OBJSTORE_SECRET_KEY=rhiza-e2e-secret
	)
fi

# The membership record shape follows the revision under test: v2 publishes
# only the public key each node's private peer token derives for cluster
# "server-bench", while the pre-v2 record carries the token itself. This script
# also runs against the base worktree, so emit the shape that revision decodes.
legacy_membership=0
cluster_id=server-bench
node_ids=(n0 n1 n2)
clean_env=()
if [[ -n $roster_driver ]]; then
	# Never inherit object storage or Local-mode configuration for these lanes.
	clean_env=(-i PATH="$PATH" GOMAXPROCS="${GOMAXPROCS:-2}")
	RHIZA_BENCH_ROSTER_DIR="$run_dir" RHIZA_BENCH_HTTP="$base_http_port" RHIZA_BENCH_PEER="$base_peer_port" \
		"$roster_driver" -test.run '^TestPrepareAsyncRoster$'
	cluster_id=$(jq -er '.cluster' "$run_dir/roster.json")
	members=$(jq -ce '.members' "$run_dir/roster.json")
	for i in 0 1 2; do
		node_ids[i]=$(jq -er --argjson i "$i" '.[$i].node_id' <<<"$members")
	done
elif git -C "$source_dir" grep -q 'PublicKey \[32\]byte' -- pkg/quepaxa/types.go; then
	members=$(printf '[{"node_id":"n0","url":"http://127.0.0.1:%d","peer_url":"quic://127.0.0.1:%d","public_key":"LTZoxqDu2CGyrI5Wv0OEm29x8p8EJy5VVopcfsiay1Y="},{"node_id":"n1","url":"http://127.0.0.1:%d","peer_url":"quic://127.0.0.1:%d","public_key":"9vOZpf7yRO0hOBDSsvaRFR2I/+YDpy44SoH8Alns6DI="},{"node_id":"n2","url":"http://127.0.0.1:%d","peer_url":"quic://127.0.0.1:%d","public_key":"BA8M2Nuij6qw5VpdNB0R/toOoSI4WnvWN1stW8qh5NQ="}]' \
		"$base_http_port" "$base_peer_port" "$((base_http_port + 1))" "$((base_peer_port + 1))" "$((base_http_port + 2))" "$((base_peer_port + 2))")
else
	legacy_membership=1
	members=$(printf '[{"node_id":"n0","url":"http://127.0.0.1:%d","peer_url":"quic://127.0.0.1:%d","token":"n0-token"},{"node_id":"n1","url":"http://127.0.0.1:%d","peer_url":"quic://127.0.0.1:%d","token":"n1-token"},{"node_id":"n2","url":"http://127.0.0.1:%d","peer_url":"quic://127.0.0.1:%d","token":"n2-token"}]' \
		"$base_http_port" "$base_peer_port" "$((base_http_port + 1))" "$((base_peer_port + 1))" "$((base_http_port + 2))" "$((base_peer_port + 2))")
fi
for i in 0 1 2; do
	peer_token_env=()
	[[ $legacy_membership -eq 1 ]] || peer_token_env=(RHIZA_PEER_TOKEN="n$i-token")
	graph_metrics_env=()
	if [[ ${RHIZA_GRAPH_GROUP_WITNESS:-0} == 1 ]]; then
		graph_metrics_env=(RHIZA_GRAPH_METRICS_ADDR="127.0.0.1:$((base_http_port + 2000 + i))")
	fi
	env "${clean_env[@]+"${clean_env[@]}"}" RHIZA_CLUSTER_ID="$cluster_id" RHIZA_NODE_ID="${node_ids[i]}" \
		RHIZA_BIND_ADDR="127.0.0.1:$((base_http_port + i))" RHIZA_PEER_ADDR="127.0.0.1:$((base_peer_port + i))" \
		RHIZA_DATA_DIR="$run_dir/node-$i" RHIZA_CLUSTER_MEMBERS="$members" "${peer_token_env[@]+${peer_token_env[@]}}" "${graph_metrics_env[@]+${graph_metrics_env[@]}}" \
		"${store_env[@]+"${store_env[@]}"}" \
		RHIZA_OBJSTORE_DURABILITY="$durability" RHIZA_OBJSTORE_SYNC_INTERVAL="${RHIZA_SERVER_BENCH_SYNC_INTERVAL:-1h}" RHIZA_CHECKPOINT_INTERVAL=0 \
		"$run_dir/rhiza" >"$run_dir/node-$i.log" 2>&1 &
	printf '%s' "$!" >"$run_dir/node-$i.pid"
done
for i in 0 1 2; do
	port=$((base_http_port + i))
	for _ in {1..300}; do
		curl -fsS "http://127.0.0.1:$port/ready" >/dev/null 2>&1 && break
		sleep 0.1
	done
	if ! curl -fsS "http://127.0.0.1:$port/ready" >/dev/null; then
		sed -n '1,200p' "$run_dir/node-$i.log" >&2
		exit 1
	fi
	if [[ $store_mode == disk ]]; then verify_store_disabled "http://127.0.0.1:$port"; fi
done

target_index=${target_node#n}
target="http://127.0.0.1:$((base_http_port + target_index))"
verify_target=$target
bypass_args=()
if [[ $bypass_node != none ]]; then
	bypass_index=${bypass_node#n}
	verify_target="http://127.0.0.1:$((base_http_port + bypass_index))"
	bypass_args=(-fallback-url "$verify_target")
fi
if [[ $profile == sql ]]; then
	curl -fsS -H 'Content-Type: application/json' \
		-d '{"request_id":"schema","sql":"CREATE TABLE benchmark_writes (id INTEGER PRIMARY KEY)"}' \
		"$target/sql/execute" >/dev/null
fi
if [[ ${RHIZA_SERVICE_READ_EXPERIMENT:-0} == 1 ]]; then
	[[ -x ${RHIZA_SERVICE_READ_DRIVER:-} && -n ${RHIZA_READ_MODE:-} && -n ${RHIZA_READ_SCENARIO:-} ]] || { echo 'missing production read driver or scenario' >&2; exit 2; }
	curl -fsS -H 'Content-Type: application/json' \
		-d '{"request_id":"read-seed","sql":"INSERT INTO benchmark_writes(id) VALUES (42)"}' \
		"$target/sql/execute" > "$run_dir/read-seed.json"
	secondary="http://127.0.0.1:$((base_http_port + 2))"
	mkdir "$run_dir/read-fault"
	RHIZA_READ_PRIMARY="$target" RHIZA_READ_SECONDARY="$secondary" RHIZA_READ_THIRD="http://127.0.0.1:$base_http_port" RHIZA_READ_OUTPUT="$output_file" \
		RHIZA_READ_FAULT_DIR="$run_dir/read-fault" \
		"$RHIZA_SERVICE_READ_DRIVER" -test.run '^TestServiceReadDriver$' -test.v &
	bench_pid=$!
	if [[ $RHIZA_READ_SCENARIO == dead-ingress ]]; then
		for _ in {1..500}; do
			[[ -f $run_dir/read-fault/response-held ]] && break
			jobs -pr | grep -qx "$bench_pid" || break
			sleep 0.01
		done
		[[ -f $run_dir/read-fault/response-held ]] || { echo 'no held upstream response witness' >&2; exit 1; }
		pid=$(<"$run_dir/node-$target_index.pid")
		jobs -pr | grep -qx "$pid" || { echo 'target is not an owned running process' >&2; exit 1; }
		kill -KILL "$pid"
		code=0; wait "$pid" || code=$?
		record_service_child "$pid" node "$code"
		printf 'signal=SIGKILL\nnode=%s\npid=%s\nexit=%s\nstage=upstream_response_received_then_held\n' "$target_node" "$pid" "$code" > "${output_file%.json}-fault-metadata.txt"
		[[ $code == 137 ]] || { echo "unexpected fault exit $code" >&2; exit 1; }
		rm -- "$run_dir/node-$target_index.pid"
		if curl -fsS --max-time 2 "$target/ready" >/dev/null 2>&1; then echo 'dead ingress still responds' >&2; exit 1; fi
		: > "$run_dir/read-fault/released"
	fi
	wait_benchmark_child
	exit 0
fi
metric_nodes=(n0 n1 n2)
case "$failed_node" in
	n0) metric_nodes=(n1 n2) ;;
	n1) metric_nodes=(n0 n2) ;;
	n2) metric_nodes=(n0 n1) ;;
esac
object_before=$(object_stats)
group_stats() {
	local i
	for i in 0 1 2; do
		curl -fsS "http://127.0.0.1:$((base_http_port + 2000 + i))/"
	done | jq -sc 'reduce .[] as $item ({attempts:0,commits:0}; .attempts += $item.attempts | .commits += $item.commits)'
}
group_before=null
if [[ ${RHIZA_GRAPH_GROUP_WITNESS:-0} == 1 ]]; then
	group_before=$(group_stats)
fi
result_file="$run_dir/result.json"
control_args=()
if [[ $slow_ingress == 1 ]]; then control_args=(-timeout 500ms -slow-first-response 2s); fi
if [[ $failed_node != none ]]; then
	failed_index=${failed_node#n}
	failed_id=${node_ids[failed_index]}
	failed_pid=$(<"$run_dir/node-$failed_index.pid")
	if ! jobs -pr | grep -qx "$failed_pid"; then printf 'fault target is not a current owned running child; refusing binding\n' >&2; exit 1; fi
	# Linux fault lanes only; bind exact start-time ticks as well as the PID.
	process_stat=$(cat "/proc/$failed_pid/stat")
	read -ra process_fields <<< "${process_stat##*) }"
	[[ ${process_fields[19]:-} =~ ^[0-9]+$ ]] || { printf 'fault target start identity unavailable\n' >&2; exit 1; }
	control_args=(-fault-control-file "$run_dir/fault-control.url" -fault-pid "$failed_pid" -fault-start-time "${process_fields[19]}")
	if [[ -n ${RHIZA_WITNESS_READER:-} ]]; then control_args+=(-fault-next-send); fi
fi
if [[ $profile == graph ]]; then
	bench_path=/graph/execute
	bench_body='{"request_id":"bench-{{id}}","cypher":"CREATE (:BenchmarkNode {id: {{id}}})"}'
	bench_oracle=()
elif [[ $profile == kv ]]; then
	bench_path=/kv/put
	bench_body='{"request_id":"bench-{{id}}","key":"bench-{{id}}","value":"dg=="}'
	bench_oracle=()
else
	bench_path=/sql/execute
	bench_body='{"request_id":"bench-{{id}}","sql":"INSERT INTO benchmark_writes(id) VALUES ({{id}})"}'
	bench_oracle=(-verify-insert-receipt)
fi
if [[ ${RHIZA_HA_RESOURCE:-0} == 1 ]]; then
	[[ -d ${RHIZA_RSS_PROC_ROOT:-/proc} ]] || { echo 'resource sampling requires Linux procfs' >&2; exit 2; }
	metric_pids=()
	for node in "${metric_nodes[@]}"; do metric_pids+=("$(<"$run_dir/node-${node#n}.pid")"); done
	printf 'workload\n' > "$run_dir/rss-phase"
	sh "$client_source_dir/benchmarks/sample-voter-rss.sh" "${output_file%.json}-rss.ndjson" "$run_dir/rss-stop" "$run_dir/rss-phase" \
		"${metric_pids[@]}" &
	rss_pid=$!
	for _ in {1..100}; do
		[[ -s ${output_file%.json}-rss.ndjson ]] && break
		sleep 0.01
	done
	[[ -s ${output_file%.json}-rss.ndjson ]] || { echo 'RSS sampler produced no first sample' >&2; exit 1; }
fi
"$run_dir/rhiza-bench" -url "$target" -path "$bench_path" \
	-body "$bench_body" -n "$requests" -c "$concurrency" -commit-unknown-retries 3 \
	"${bench_oracle[@]+${bench_oracle[@]}}" "${bypass_args[@]+${bypass_args[@]}}" "${control_args[@]+${control_args[@]}}" >"$result_file" &
bench_pid=$!
overlap='null'
fault_exit_status=null
if [[ $failed_node != none ]]; then
	sleep "$fault_after"
	# Bounded control startup only. The SQL witness client arms once below.
	for _ in {1..100}; do
		[[ -s $run_dir/fault-control.url ]] && break
		kill -0 "$bench_pid" 2>/dev/null || break
		sleep 0.01
	done
	if [[ ! -s $run_dir/fault-control.url ]]; then
		printf 'fault overlap not qualified: client control unavailable\n' >&2
		exit 1
	fi
	control_url=$(<"$run_dir/fault-control.url")
	[[ $control_url =~ ^http://127\.0\.0\.1:[0-9]+/[a-f0-9]{32}$ ]] || { printf 'invalid owned fault control address\n' >&2; exit 1; }
	printf 'target=%s\npid=%s\nsignal=SIGKILL\nbefore=%s\n' "$failed_node" "$failed_pid" "$(date -u '+%Y-%m-%dT%H:%M:%SZ')" > "$run_dir/fault-metadata.txt"
	# Run in this shell, not command substitution: PID ownership/jobs stay local.
	inject_benchmark_fault > "$run_dir/fault-overlap.json"
	overlap=$(<"$run_dir/fault-overlap.json")
	jq -e '.attempted == true and .signal_succeeded == true' <<<"$overlap" >/dev/null
	printf 'overlap=%s\n' "$overlap" >> "$run_dir/fault-metadata.txt"
	printf 'after=%s\n' "$(date -u '+%Y-%m-%dT%H:%M:%SZ')" >> "$run_dir/fault-metadata.txt"
	wait_status=0
	wait_fault_child || wait_status=$?
	printf 'fault_exit_status=%s\n' "$fault_exit_status" >> "$run_dir/fault-metadata.txt"
	rm -- "$run_dir/node-$failed_index.pid"
	if [[ $wait_status != 0 ]]; then
		jq -nc --argjson status "$fault_exit_status" --argjson overlap "$overlap" \
			'{qualification:"not_qualified",reason:"fault_child_exit_status",fault_exit_status:$status,fault_overlap:$overlap}' | tee "$output_file"
		exit "$wait_status"
	fi
fi
wait_benchmark_child
if [[ ${RHIZA_HA_RESOURCE:-0} == 1 ]]; then
	printf 'verification-and-drain\n' > "$run_dir/rss-phase.next"
	mv "$run_dir/rss-phase.next" "$run_dir/rss-phase"
fi
result=$(<"$result_file")
object_after_workload=$(object_stats "$object_before")
group_after=null
group_delta=null
if [[ ${RHIZA_GRAPH_GROUP_WITNESS:-0} == 1 ]]; then
	group_after=$(group_stats)
	group_delta=$(jq -nc --argjson before "$group_before" --argjson after "$group_after" \
		'{attempts:($after.attempts - $before.attempts),commits:($after.commits - $before.commits)}')
	jq -nc --argjson before "$group_before" --argjson after "$group_after" --argjson delta "$group_delta" \
		'{scope:"sum across three voters; physical commits per voter, not unique cluster batches",before:$before,after:$after,delta:$delta}' \
		> "${output_file%.json}-group-metrics.json"
	if [[ ${RHIZA_GRAPH_GROUP_REQUIRE_COMMIT:-0} == 1 ]]; then
		jq -e '.commits > 0' <<<"$group_delta" >/dev/null || { echo 'no ordered group committed during measured workload' >&2; exit 1; }
	fi
fi
# Preserve the client result even when the subsequent correctness gate fails.
tee "$output_file" <<<"$result" >/dev/null
result_with_exit=$(jq --argjson status "$fault_exit_status" '. + {fault_exit_status:$status}' <<<"$result")
tee "$output_file" <<<"$result_with_exit" >/dev/null
if [[ $failed_node != none ]]; then
	overlap=$(jq -c '.fault_window' <<<"$result")
	if ! jq -e '.attempted == true and .signal_succeeded == true and .overlap == true and .witnesses > 0' <<<"$overlap" >/dev/null; then
		printf 'fault interval not qualified: %s\n' "$(jq -r '.reason // "missing_window"' <<<"$overlap")" >&2
		exit 1
	fi
fi
if [[ $expect_ingress_failure == 1 ]]; then
	if [[ $slow_ingress == 1 ]]; then
		jq -e --argjson requests "$requests" '.errors == 1 and .successes == ($requests - 1) and .error_kinds == {"transport":1,"http_0":1} and .slow_proxy_committed == 1 and .slow_proxy_timeout_witness == 1' <<<"$result" >/dev/null || exit 1
	elif ! jq -e '.errors > 0 and .fault_window.overlap == true' <<<"$result" >/dev/null; then
		printf 'expected ingress failure was not observed or did not overlap\n' >&2
		exit 1
	fi
	jq '. + {qualification:"expected_ingress_failure"}' <<<"$result" > "$output_file"
	printf 'expected ingress failure observed; run is not a success\n' >&2
	exit 1
fi
if [[ $profile == graph ]]; then
	count=$(curl -fsS -H 'Content-Type: application/json' \
		-d '{"cypher":"MATCH (n:BenchmarkNode) RETURN n.id","consistency":"linearizable"}' \
		"$verify_target/graph/query")
	# Receipt checks run outside the measurement interval, and confirm every
	# successful HTTP response corresponds to a committed mutation.
elif [[ $profile == kv ]]; then
	for ((i=0; i<requests; i++)); do
		curl -fsS -H 'Content-Type: application/json' -d "{\"key\":\"bench-$i\",\"consistency\":\"linearizable\"}" "$verify_target/kv/get" \
			| jq -e '.found == true and .value == "dg=="' >/dev/null
	done
	count=$(jq -nc --argjson requests "$requests" '{verified_keys:$requests,value:"dg==",consistency:"linearizable"}')
else
	count=$(curl -fsS -H 'Content-Type: application/json' \
		-d "{\"sql\":\"SELECT COUNT(*), COUNT(CASE WHEN id >= 0 AND id < $requests THEN 1 END) FROM benchmark_writes\",\"consistency\":\"linearizable\"}" \
		"$verify_target/sql/query")
fi
max_receipt_slot=0
witness_id=-1
witness_slot=0
if [[ -n ${RHIZA_WITNESS_READER:-} && $failed_node != none ]]; then
	witness_id=$(jq -er --argjson n "$requests" '.WitnessRequestID|select(type=="number" and .>=0 and .<$n and floor==.)' <<<"$overlap")
fi
if [[ $profile == graph || $profile == kv || ${RHIZA_HA_RESOURCE:-0} == 1 ]]; then
	for ((i=0; i<requests; i++)); do
		receipt=$(curl -fsS -H 'Content-Type: application/json' -d "{\"kind\":\"$profile\",\"request_id\":\"bench-$i\"}" "$verify_target/request/status")
		if [[ $profile == sql ]]; then
			jq -e '.state == "committed" and .receipt.status == "committed" and (.receipt.error_code // "") == "" and .receipt.slot > 0 and .receipt.retry_through_slot >= .receipt.slot' <<<"$receipt" >/dev/null
		else
			verify_graph_benchmark_receipt <<<"$receipt"
		fi
		slot=$(jq -r '.receipt.slot' <<<"$receipt")
		if (( i == witness_id )); then witness_slot=$slot; fi
		(( slot <= max_receipt_slot )) || max_receipt_slot=$slot
	done
fi
publication=null
if [[ $store_mode == disk ]]; then
	curl -fsS "$verify_target/recovery/status" | jq -e --argjson tip "$max_receipt_slot" \
		'.archive_tip == 0 and .quorum and $tip > 0 and .certified_tip >= $tip' >/dev/null
elif [[ ( $profile == graph && ${RHIZA_GRAPH_WAIT_PUBLICATION:-0} == 1 ) || ${RHIZA_HA_RESOURCE:-0} == 1 ]]; then
	# A status-reported archive tip is not a substitute for object readback.
	archive_tip=0
	for _ in {1..120}; do
		status=$(curl -fsS "$verify_target/recovery/status")
		archive_tip=$(jq -er '.archive_tip | select(type == "number")' <<<"$status")
		(( archive_tip < max_receipt_slot )) || break
		sleep 1
	done
	if (( archive_tip < max_receipt_slot )); then
		printf 'archive tip %s did not reach last receipt slot %s\n' "$archive_tip" "$max_receipt_slot" >&2
		exit 1
	fi
	publication=$(jq -nc --argjson receipt_tip "$max_receipt_slot" --argjson reported_archive_tip "$archive_tip" \
		'{receipt_tip:$receipt_tip,reported_archive_tip:$reported_archive_tip,verification:"voter-reported archive tip; object readback not performed"}')
fi
object_after=$(object_stats "$object_before")
object_metric_nodes=$(printf '%s\n' "${metric_nodes[@]}" | jq -R . | jq -sc .)
resource=null
if [[ ${RHIZA_HA_RESOURCE:-0} == 1 ]]; then
	reads=null
	parallel_reads=null
	if [[ -n ${RHIZA_POST_WRITE_READ_DRIVER:-} ]]; then
		[[ $profile == sql && $requests -gt 42 ]] || exit 2
		before_reads=$object_after
		for workers in 1 8; do
			suffix=''
			if [[ $workers == 8 ]]; then suffix=-8; fi
			printf 'linearizable-read%s\n' "$suffix" > "$run_dir/rss-phase.next"
			mv "$run_dir/rss-phase.next" "$run_dir/rss-phase"
			RHIZA_READ_PRIMARY="$verify_target" RHIZA_READ_SECONDARY='' RHIZA_READ_SCENARIO=post-write RHIZA_READ_MODE=disabled \
				RHIZA_READ_REQUESTS=2000 RHIZA_READ_WORKERS="$workers" RHIZA_READ_OUTPUT="$run_dir/reads$suffix.json" \
				"$RHIZA_POST_WRITE_READ_DRIVER" -test.run '^TestServiceReadDriver$' -test.v &
			bench_pid=$!
			output_file="${output_file%.json}-read$suffix.json" wait_benchmark_child
			object_after_reads=$(object_stats "$before_reads")
			read_result=$(jq -ce --argjson expected "$workers" --argjson before "$before_reads" --argjson after "$object_after_reads" '
				select(.scenario=="post-write" and .workers==$expected and .successes==2000 and .errors==0 and .correctness_verified==true)
				| .object_delta=(reduce ((($before|keys) + ($after|keys)) | unique[]) as $k
					({}; .[$k]=(($after[$k]//0)-($before[$k]//0))))' "$run_dir/reads$suffix.json")
			if [[ $workers == 1 ]]; then reads=$read_result; else parallel_reads=$read_result; fi
			before_reads=$object_after_reads
		done
	fi
	stop_rss_sampler
	resource=$(jq -sc --argjson nodes "$object_metric_nodes" --argjson reads "$reads" --argjson parallel "$parallel_reads" '
		if length == 0 then error("no RSS samples") else
		{scope:"surviving voters only, excluding fault target even before kill; sampled CPU between first and last phase samples, 100ms sleep; RSS sums not simultaneous; HWM includes startup",
		 reads:$reads,parallel_reads:$parallel,
		 phases: (group_by(.phase) | map({phase:.[0].phase,samples:length,
		 first_cycle_started_ns:.[0].cycle_started_ns,last_cycle_finished_ns:.[-1].cycle_finished_ns,
		 first_cluster_rss_bytes:(.[0].rss_bytes|add),last_cluster_rss_bytes:(.[-1].rss_bytes|add),
		 sampled_cluster_rss_peak_bytes:(map(.rss_bytes|add)|max),
		 rss_at_sampled_peak:(max_by(.rss_bytes|add) | {anon_bytes:(.rss_anon_bytes|add),file_bytes:(.rss_file_bytes|add),shmem_bytes:(.rss_shmem_bytes|add)}),
		 sampled_cpu_seconds:(if length>1 then ((.[-1].cpu_ticks|add)-(.[0].cpu_ticks|add))/.[0].ticks_per_second else null end),
		 voters:[range(0;($nodes|length)) as $i | {node:$nodes[$i],
		 first_rss_bytes:.[0].rss_bytes[$i],last_rss_bytes:.[-1].rss_bytes[$i],
		 sampled_rss_peak_bytes:(map(.rss_bytes[$i])|max),
		 lifetime_hwm_bytes:(map(.lifetime_hwm_bytes[$i])|max)}]}))} end
	' "${output_file%.json}-rss.ndjson")
	jq -e '([.phases[].phase] | sort) == (if .reads==null then [] else ["linearizable-read","linearizable-read-8"] end + ["verification-and-drain","workload"])' <<<"$resource" >/dev/null
	printf '%s\n' "$resource" > "${output_file%.json}-rss.json"
fi
object_delta=$(jq -nc --argjson before "$object_before" --argjson after "$object_after" \
	'reduce ((($before|keys_unsorted) + ($after|keys_unsorted)) | unique[]) as $key
		({}; .[$key] = (($after[$key] // 0) - ($before[$key] // 0)))')
object_workload_delta=$(jq -nc --argjson before "$object_before" --argjson after "$object_after_workload" \
	'reduce ((($before|keys_unsorted) + ($after|keys_unsorted)) | unique[]) as $key
		({}; .[$key] = (($after[$key] // 0) - ($before[$key] // 0)))')
object_post_workload_delta=$(jq -nc --argjson before "$object_after_workload" --argjson after "$object_after" \
	'reduce ((($before|keys_unsorted) + ($after|keys_unsorted)) | unique[]) as $key
		({}; .[$key] = (($after[$key] // 0) - ($before[$key] // 0)))')
if [[ $profile != sql ]]; then
	jq -e --argjson requests "$requests" '.errors == 0 and .successes == $requests' <<<"$result" >/dev/null
else
	jq -e --argjson requests "$requests" '.errors == 0 and .successes == $requests and .receipt_oracle == "sql-insert-id-v1"' <<<"$result" >/dev/null
fi
if [[ $bypass_node != none && $slow_ingress == 1 ]]; then
	jq -e '.slow_proxy_committed == 1 and .slow_proxy_rerouted_witness == 1 and .ingress_reroutes > 0 and .reroute_successes > 0' <<<"$result" >/dev/null || exit 1
elif [[ $bypass_node != none ]]; then
	if ! jq -e '.ingress_reroutes > 0 and .ingress_reroute_after_signal == true and .fault_window.rerouted_witnesses > 0' <<<"$result" >/dev/null; then
		printf 'ingress reroute not qualified: no successful same-request fault witness\n' >&2
		exit 1
	fi
fi
if [[ $profile == graph ]]; then
	verify_graph_benchmark_rows "$requests" <<<"$count"
elif [[ $profile == sql ]]; then
	verify_benchmark_rows "$requests" <<<"$count"
fi
runtime_failure_lines=0
for log in "$run_dir"/node-*.log; do
	log_failures=$(count_runtime_failure_lines "$log" "$failed_node")
	runtime_failure_lines=$((runtime_failure_lines + log_failures))
done
jq -nc --argjson resources "$resource" --argjson result "$result" --argjson count "$count" --argjson overlap "$overlap" --argjson fault_exit_status "$fault_exit_status" --arg client_revision "$client_revision" --arg client_sha256 "$client_sha256" --argjson concurrency "$concurrency" --argjson runtime_failure_lines "$runtime_failure_lines" --argjson max_fault_latency_ms "$max_fault_latency_ms" --argjson object_delta "$object_delta" --argjson object_workload_delta "$object_workload_delta" --argjson object_post_workload_delta "$object_post_workload_delta" --argjson group_delta "$group_delta" --argjson publication "$publication" --argjson object_metric_nodes "$object_metric_nodes" --arg failed_node "$failed_node" --arg target_node "$target_node" --arg bypass_node "$bypass_node" --arg durability "$durability" --arg fault_after "$fault_after" --arg slow_ingress "$slow_ingress" --arg profile "$profile" \
	'{transport:"HTTP client + three QUIC voters",profile:$profile,client_revision:$client_revision,client_sha256:$client_sha256,receipt_oracle:(if $profile == "graph" then "graph-all-committed-and-id-set-v1" elif $profile == "kv" then "kv-all-committed-and-value-v1" else "sql-insert-id-v1" end),resources:$resources,fault_overlap:$overlap,fault_exit_status:$fault_exit_status,fault_instrumentation:(if $failed_node == "none" then "disabled" else "pidfd-single-coordinator-monotonic-interval-v2" end),durability_mode:$durability,ack_contract:(if $durability == "before-ack" then "quorum WAL sync and object-store durability before acknowledgement" else "quorum WAL sync; object-store publication async" end),failure_mode:(if $slow_ingress == "1" then "committed-response-delay-proxy" elif $failed_node == "none" then "healthy" elif $bypass_node != "none" then "ingress-sigkill-benchmark-client-reroute" else "peer-sigkill-during-load" end),failed_node:$failed_node,target_node:$target_node,bypass_node:$bypass_node,fault_after:(if $failed_node == "none" then null else $fault_after end),max_fault_latency_ms:(if $failed_node == "none" then null else $max_fault_latency_ms end),concurrency:$concurrency,object_metric_nodes:$object_metric_nodes,object_measurement:"workload and post-workload verification/publication separately",object_store_delta:$object_delta,object_workload_delta:$object_workload_delta,object_post_workload_delta:$object_post_workload_delta,ordered_group_during_workload:$group_delta,publication:$publication,runtime_failure_lines:$runtime_failure_lines,result:$result,verification:$count}' \
	| jq -c --arg store "$store_mode" --arg failed_id "${failed_id:-none}" '
		.store_mode = $store | .failed_voter_id = $failed_id |
		if $store == "disk" then
			.ack_contract = "quorum WAL sync; fixed disk voters without object storage" |
			.object_measurement = "object_store_disabled verified on every voter; archive tip zero"
		else . end' | tee "$output_file"
jq -e '.runtime_failure_lines == 0 and (.failed_node == "none" or .result.max_ms <= .max_fault_latency_ms)' "$output_file" >/dev/null
