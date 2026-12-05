#!/bin/sh
set -eu

validate_sha() {
	[ ${#1} -eq 40 ] && ! printf '%s' "$1" | LC_ALL=C grep -q '[^0-9a-f]'
}
validate_profiles() {
	for node in n0 n1 n2; do
		[ -s "$1/$node.$2" ] && [ "$(cat "$1/$node.exit")" = 0 ] || return 1
	done
}
if [ "${1:-}" = --self-test ]; then
	validate_sha 4509a801542c2c4c318080480d27abf6be3f665a
	if validate_sha main; then exit 1; fi
	if validate_profiles /nonexistent cpu; then exit 1; fi
	printf 'diagnostic input/missing-profile checks PASS\n'
	exit
fi
[ "$#" -eq 3 ] || { echo 'usage: run-service-diagnostics.sh BASE_SHA CANDIDATE_SHA NEW_OUTPUT_DIR' >&2; exit 2; }
base=$1 candidate=$2
if ! validate_sha "$base" || ! validate_sha "$candidate"; then echo 'full lowercase commit SHAs required' >&2; exit 2; fi
repo=$(git rev-parse --show-toplevel)
[ -z "$(git -C "$repo" status --porcelain)" ] || { echo 'committed clean harness checkout required' >&2; exit 2; }
for sha in "$base" "$candidate"; do
	if ! git cat-file -e "$sha^{commit}" 2>/dev/null; then git fetch --no-tags origin "$sha"; fi
	[ "$(git rev-parse --verify "$sha^{commit}")" = "$sha" ]
done
[ ! -e "$3" ] || { echo 'output must not exist' >&2; exit 2; }
mkdir -p "$3"
out=$(cd "$3" && pwd)
scratch=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/rhiza-diagnostic.XXXXXX")
cleanup() {
	status=$?
	trap - EXIT INT TERM
	clean=0
	for label in base candidate; do
		if [ -d "$scratch/$label" ]; then git -C "$repo" worktree remove --force "$scratch/$label" || clean=1; fi
	done
	# Only our newly allocated directory, never an input or shared worktree.
	if [ "$clean" -eq 0 ]; then rm -rf -- "$scratch" || clean=1; fi
	[ ! -e "$scratch" ] || clean=1
	if [ "$clean" -ne 0 ]; then printf '%s\n' "$scratch" > "$out/remaining-scratch.txt"; fi
	printf '%s\n' "$clean" > "$out/worktree-cleanup.exit"
	printf '%s\n' "$status" > "$out/diagnostic.exit"
	find "$out" -type f ! -name SHA256SUMS -exec sha256sum {} \; > "$out/SHA256SUMS"
	[ "$status" -ne 0 ] || status=$clean
	exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
{
	printf 'baseline=%s\ncandidate=%s\nharness=%s\n' "$base" "$candidate" "$(git -C "$repo" rev-parse HEAD)"
	printf 'diagnostic overlay; not production/strict timing; startup and shutdown included\n'
	printf 'strace/fsync counts and durations NOT MEASURED\n'
	go version
	uname -srmo
	sha256sum "$repo/benchmarks/service-diagnostic_test.go.in" "$repo/benchmarks/run-server-reference.sh" "$repo/benchmarks/run-service-diagnostics.sh"
} > "$out/provenance.txt"
for label in base candidate; do
	sha=$base
	[ "$label" != candidate ] || sha=$candidate
	git -C "$repo" worktree add --detach "$scratch/$label" "$sha"
	# Never replace a pre-existing TestMain/fixture or hide original changes.
	if grep -n 'func TestMain(' "$scratch/$label"/cmd/rhiza/*_test.go; then echo 'existing TestMain forbidden' >&2; exit 2; fi
	[ ! -e "$scratch/$label/cmd/rhiza/service_diagnostic_test.go" ]
	cp "$repo/benchmarks/service-diagnostic_test.go.in" "$scratch/$label/cmd/rhiza/service_diagnostic_test.go"
	git -C "$scratch/$label" status --short > "$out/$label-overlay-status.txt"
	sha256sum "$scratch/$label/cmd/rhiza/service_diagnostic_test.go" >> "$out/provenance.txt"
	(cd "$scratch/$label" && CGO_ENABLED=0 go test -c -o "$scratch/$label.test" ./cmd/rhiza) > "$out/$label-build.log" 2>&1
	sha256sum "$scratch/$label.test" >> "$out/provenance.txt"
	cp "$scratch/$label.test" "$out/$label.test"
done
for mode in cpu trace; do
	for label in base candidate; do
		dir=$out/$mode-$label
		mkdir "$dir"
		status=0
		RHIZA_DIAGNOSTIC_MODE=$mode RHIZA_DIAGNOSTIC_DIR=$dir RHIZA_SERVICE_SERVER_BIN=$scratch/$label.test \
		RHIZA_HA_RESOURCE=1 RHIZA_SERVICE_READ_EXPERIMENT=0 RHIZA_SERVER_BENCH_PROFILE=sql \
		RHIZA_SERVER_BENCH_DURABILITY=before-ack RHIZA_SERVER_BENCH_REQUESTS=10000 RHIZA_SERVER_BENCH_CONCURRENCY=16 \
		RHIZA_SERVER_BENCH_FAILED_NODE=none GOMAXPROCS=2 TMPDIR=$scratch \
		bash "$repo/benchmarks/run-server-reference.sh" "$scratch/$label" "$dir/result.json" > "$dir/driver.log" 2>&1 || status=$?
		printf '%s\n' "$status" > "$dir/driver.exit"
		[ "$status" -eq 0 ]
		[ "$(cat "$dir/result-cleanup.exit")" = 0 ]
		validate_profiles "$dir" "$mode"
		[ "$(cat "$dir/result-client.exit")" = 0 ]
		# Resource-mode cleanup checks its owned PIDs; fixture exits additionally
		# attest successful test/profile flush, without enabling the read experiment.
		for node in n0 n1 n2; do [ -s "$dir/$node.identity" ]; done
		for node in n0 n1 n2; do
			if [ "$mode" = cpu ]; then
				go tool pprof -text "$out/$label.test" "$dir/$node.cpu" > "$dir/$node-cpu.txt"
			else
				for kind in syscall sched net sync; do
					go tool trace -pprof="$kind" "$dir/$node.trace" > "$dir/$node-$kind.pprof"
					go tool pprof -text "$out/$label.test" "$dir/$node-$kind.pprof" > "$dir/$node-$kind.txt"
				done
			fi
		done
	done
done
