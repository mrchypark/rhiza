#!/bin/sh
set -eu

[ "${GITHUB_ACTIONS:-}" = true ] || { echo 'Graph prune measurement requires GitHub Actions' >&2; exit 2; }
: "${RUNNER_TEMP:?}" "${BASELINE_REF:?}" "${CANDIDATE_REF:?}" "${BENCHSTAT:?}"
repo=$(git rev-parse --show-toplevel)
out="$RUNNER_TEMP/graph-prune-performance"
work=''
labels='base candidate'
child=''
cleanup() {
  status=$?
  cleanup_failed=0
  trap - EXIT HUP INT TERM
  set +e
  printf 'actual_exit=%s\n' "$status" > "$out/run.exit" || cleanup_failed=1
  if [ -n "$child" ]; then
    kill "$child" 2>/dev/null || :
    wait "$child" 2>/dev/null || :
    child=''
  fi
  if [ -n "$work" ]; then
    for label in base candidate sdk-baseline sdk-counterfactual; do
      source="$work/$label"
      if [ -d "$source" ]; then
        (cd "$source" && git ls-files --cached --others --exclude-standard -z | xargs -0 sha256sum) > "$out/$label-source.after.sha256" || cleanup_failed=1
        if [ -f "$out/$label-source.before.sha256" ]; then
          if ! cmp "$out/$label-source.before.sha256" "$out/$label-source.after.sha256"; then cleanup_failed=1; fi
        fi
        git -C "$repo" worktree remove --force "$source" || cleanup_failed=1
      fi
    done
    case "$work" in "$RUNNER_TEMP"/rhiza-graph-prune.*) rm -r -- "$work" || cleanup_failed=1 ;; *) cleanup_failed=1 ;; esac
    if [ -e "$work" ]; then cleanup_failed=1; else
      printf 'cleanup_work_removed=true\n' >> "$out/run.exit" || cleanup_failed=1
    fi
  fi
  if [ "$status" = 0 ] && [ "$cleanup_failed" != 0 ]; then status=1; fi
  printf 'cleanup_failed=%s\nfinal_exit=%s\n' "$cleanup_failed" "$status" >> "$out/run.exit" || { [ "$status" != 0 ] || status=1; }
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

mkdir -p "$out"
work=$(mktemp -d "$RUNNER_TEMP/rhiza-graph-prune.XXXXXXXX")
TMPDIR="$work/tmp"
GOTMPDIR="$work/go-tmp"
export TMPDIR GOTMPDIR
mkdir "$TMPDIR" "$GOTMPDIR"

resolve() {
  ref=$1
  case "$ref" in ''|-*) echo 'empty or option-like ref is forbidden' >&2; exit 2 ;; esac
  git -C "$repo" fetch --no-tags origin "$ref" >&2
  ref=FETCH_HEAD
  sha=$(git -C "$repo" rev-parse --verify --end-of-options "$ref^{commit}")
  case "$sha" in ''|*[!0-9a-f]*) echo 'invalid resolved commit' >&2; exit 1 ;; esac
  [ "${#sha}" = 40 ] || exit 1
  printf '%s\n' "$sha"
}
base=$(resolve "$BASELINE_REF")
candidate=$(resolve "$CANDIDATE_REF")
git -C "$repo" worktree add --detach "$work/base" "$base"
git -C "$repo" worktree add --detach "$work/candidate" "$candidate"
printf 'base_sha=%s\ncandidate_sha=%s\nworkflow_sha=%s\nCGO_ENABLED=%s\nGOMAXPROCS=%s\ncold_samples=10\ncold_benchtime=1x\nphase_samples=3\nphase_benchtime=1s\nprofile_iterations=100x\n' \
  "$base" "$candidate" "$(git rev-parse HEAD)" "$CGO_ENABLED" "$GOMAXPROCS" > "$out/environment.txt"
{
  go version
  go env GOOS GOARCH GOVERSION CGO_ENABLED
  uname -a
  printf 'runner_image=%s-%s\n' "$ImageOS" "$ImageVersion"
  lscpu
  free -b
  printf 'profile_scope=whole benchmark process, including untimed seed and retention oracle; not prune-only CPU or RSS\n'
  printf 'native_library_fingerprint=not separately exposed by inspected public SDK API; module checksum, Go build info and test binary hash are recorded instead\n'
} >> "$out/environment.txt"
sha256sum "$repo/benchmarks/run-graph-prune.sh" >> "$out/environment.txt"

case "${SDK_COUNTERFACTUAL:-false}" in
  true)
    old=$(resolve 07da163b72ab81c3d7e2199e3cdc930210a08155)
    git -C "$repo" worktree add --detach "$work/sdk-baseline" "$old"
    git -C "$repo" worktree add --detach "$work/sdk-counterfactual" "$old"
    (
      cd "$work/sdk-counterfactual"
      go mod edit -require=github.com/mrchypark/latticedb-go@v0.15.0
      go mod download github.com/mrchypark/latticedb-go@v0.15.0
      git diff -- go.mod go.sum
    ) > "$out/sdk-counterfactual-manifest.diff" 2> "$out/sdk-counterfactual-setup.stderr"
    printf 'sdk_counterfactual_git_sha=%s\nsdk_counterfactual_dirty=true\nsdk_counterfactual_overlay=public latticedb-go v0.15.0 only; see manifest diff and source hashes\n' "$old" >> "$out/environment.txt"
    labels='base candidate sdk-baseline sdk-counterfactual'
    ;;
  false) ;;
  *) echo 'invalid SDK_COUNTERFACTUAL' >&2; exit 2 ;;
esac

capture() {
  prefix=$1
  shift
  "$@" > "$prefix.txt" 2> "$prefix.stderr" &
  child=$!
  status=0
  wait "$child" || status=$?
  child=''
  printf '%s\n' "$status" > "$prefix.exit"
  return "$status"
}

fixture=pkg/materializer/graph_prune_bench_test.go
diagnostic=pkg/materializer/graph_prune_profile_bench_test.go
cp "$repo/$diagnostic" "$out/graph_prune_profile_bench_test.go"
sha256sum "$repo/$diagnostic" > "$out/phase-overlay.sha256"
if git diff --no-index -- /dev/null "$repo/$diagnostic" > "$out/phase-overlay-content.patch"; then :; else [ "$?" = 1 ]; fi
for label in $labels; do
  source="$work/$label"
  cmp "$work/candidate/$fixture" "$source/$fixture"
  git -C "$source" diff --name-only > "$out/$label-dirty-paths.txt"
  if [ "$label" = sdk-counterfactual ]; then
    if grep -Ev '^(go.mod|go.sum)$' "$out/$label-dirty-paths.txt"; then exit 1; fi
  else
    [ ! -s "$out/$label-dirty-paths.txt" ] || exit 1
  fi
  cp "$repo/$diagnostic" "$source/$diagnostic"
  cmp "$repo/$diagnostic" "$source/$diagnostic"
  git diff --no-index -- "$repo/$diagnostic" "$source/$diagnostic" > "$out/$label-phase-overlay.diff"
  git -C "$source" status --porcelain > "$out/$label-overlay-status.txt"
  (cd "$source" && git ls-files --cached --others --exclude-standard -z | xargs -0 sha256sum) > "$out/$label-source.before.sha256"
  (cd "$source" && sha256sum go.mod go.sum "$fixture" "$diagnostic" pkg/materializer/graph_enabled.go) > "$out/$label-key-source.sha256"
  (cd "$source" && go list -m -mod=readonly -json github.com/mrchypark/latticedb-go) > "$out/$label-sdk.json"
  capture "$out/$label-build" go -C "$source" test -mod=readonly -c -o "$work/$label.test" ./pkg/materializer
  sha256sum "$work/$label.test" > "$out/$label-binary.sha256"
  go version -m "$work/$label.test" > "$out/$label-build-info.txt"
done

check_rows() {
  awk -v expected="$2" -v kind="${3:-prune}" '
    BEGIN {
      if (kind == "phase") {
        split("keys empty-update get-view delete-update", phases, " ")
        for (i in phases) required["BenchmarkGraphPrunePhases/" phases[i]]=1
      } else for (gap=1; gap<=8; gap+=7) for (batch=1; batch<=8; batch+=7)
        required["BenchmarkGraphPruneSparseSlotsAndBatchSize/gap=" gap "/batch=" batch]=1
    }
    /^Benchmark/ {
      name=$1; sub(/-2$/, "", name)
      if (!(name in required) || $2 !~ /^[1-9][0-9]*$/ || $3 !~ /^[0-9]+([.][0-9]+)?$/ || $4 != "ns/op" || $5 !~ /^[0-9]+$/ || $6 != "B/op" || $7 !~ /^[0-9]+$/ || $8 != "allocs/op") bad=1
      count[name]++
    }
    /^PASS$/ { pass++ }
    END {
      for (name in required) if (count[name] != expected) bad=1
      if (pass != expected) bad=1
      exit bad
    }' "$1"
}

sample=1
while [ "$sample" -le 10 ]; do
  if [ $((sample % 2)) = 1 ]; then order='base candidate'; else order='candidate base'; fi
  case "$labels" in *sdk-counterfactual*)
    if [ $((sample % 2)) = 1 ]; then order="$order sdk-baseline sdk-counterfactual"; else order="sdk-counterfactual sdk-baseline $order"; fi ;;
  esac
  for label in $order; do
    raw="$out/$label-$sample.txt"
    capture "$out/$label-$sample" "$work/$label.test" -test.run '^$' -test.bench '^BenchmarkGraphPruneSparseSlotsAndBatchSize$' \
      -test.benchtime 1x -test.count 1 -test.benchmem -test.cpu 2 -test.timeout 2m
    check_rows "$raw" 1
    cat "$raw" >> "$out/$label.txt"
  done
  sample=$((sample + 1))
done
for label in $labels; do check_rows "$out/$label.txt" 10; done
"$BENCHSTAT" "base=$out/base.txt" "candidate=$out/candidate.txt" > "$out/benchstat.txt"
case "$labels" in *sdk-counterfactual*)
  "$BENCHSTAT" "old-code-sdk-0.13=$out/sdk-baseline.txt" "old-code-sdk-0.15=$out/sdk-counterfactual.txt" > "$out/sdk-counterfactual-benchstat.txt"
esac

for sample in 1 2 3; do
  if [ $((sample % 2)) = 1 ]; then order="$labels"; else
    order='candidate base'
    case "$labels" in *sdk-counterfactual*) order="sdk-counterfactual sdk-baseline $order";; esac
  fi
  for label in $order; do
    capture "$out/phase-$label-$sample" "$work/$label.test" -test.run '^$' -test.bench '^BenchmarkGraphPrunePhases$' \
      -test.benchtime 1s -test.count 1 -test.benchmem -test.cpu 2 -test.timeout 2m
    check_rows "$out/phase-$label-$sample.txt" 1 phase
    cat "$out/phase-$label-$sample.txt" >> "$out/phase-$label.txt"
  done
done
for label in $labels; do check_rows "$out/phase-$label.txt" 3 phase; done
"$BENCHSTAT" "base=$out/phase-base.txt" "candidate=$out/phase-candidate.txt" > "$out/phase-benchstat.txt"
case "$labels" in *sdk-counterfactual*)
  "$BENCHSTAT" "old-code-sdk-0.13=$out/phase-sdk-baseline.txt" "old-code-sdk-0.15=$out/phase-sdk-counterfactual.txt" > "$out/phase-sdk-counterfactual-benchstat.txt"
esac

mkdir "$out/profiles"
for label in $labels; do
  raw="$out/profiles/$label.txt"
  capture "$out/profiles/$label" "$work/$label.test" -test.run '^$' -test.bench '^BenchmarkGraphPruneSparseSlotsAndBatchSize$/^gap=1$/^batch=8$' \
    -test.benchtime 100x -test.count 1 -test.benchmem -test.cpu 2 -test.timeout 2m \
    -test.cpuprofile "$out/profiles/$label-cpu.pprof" -test.memprofile "$out/profiles/$label-heap.pprof"
  grep -Eq '^BenchmarkGraphPruneSparseSlotsAndBatchSize/gap=1/batch=8-2[[:space:]]+[1-9][0-9]*[[:space:]]' "$raw"
  grep -qx PASS "$raw"
  go tool pprof -top "$work/$label.test" "$out/profiles/$label-cpu.pprof" > "$out/profiles/$label-cpu-top.txt"
  go tool pprof -top -alloc_space "$work/$label.test" "$out/profiles/$label-heap.pprof" > "$out/profiles/$label-alloc-space-top.txt"
  go tool pprof -top -alloc_objects "$work/$label.test" "$out/profiles/$label-heap.pprof" > "$out/profiles/$label-alloc-objects-top.txt"
  for metric in cpu alloc_space alloc_objects; do
    profile="$out/profiles/$label-heap.pprof"
    if [ "$metric" = cpu ]; then profile="$out/profiles/$label-cpu.pprof"; fi
    go tool pprof -top -cum -sample_index "$metric" -focus 'pruneGraphRequestsForApply|pruneGraphRequests' \
      "$work/$label.test" "$profile" > "$out/profiles/$label-$metric-prune-cumulative.txt"
  done
done
cat "$out/benchstat.txt"
