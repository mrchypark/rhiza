#!/bin/sh
set -eu
repo=$(CDPATH='' cd -- "$(dirname "$0")/.." && pwd)
scratch=$(mktemp -d "${TMPDIR:-/tmp}/rhiza-diagnostic-test.XXXXXX")
pid=
cleanup() {
	if [ -n "$pid" ]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
	rm -rf -- "$scratch"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
sh "$repo/benchmarks/run-service-diagnostics.sh" --self-test
cp "$repo/benchmarks/service-diagnostic_test.go.in" "$scratch/diagnostic_test.go"
printf 'module diagnosticfixture\n\ngo 1.23\n' > "$scratch/go.mod"
# This stub never opens a listener, engine, storage or performance workload.
cat > "$scratch/stub_test.go" <<'GO'
package main
import (
 "context"
 "errors"
 "os"
 "path/filepath"
)
func runCommand(ctx context.Context, enroll bool) error {
 if enroll { return errors.New("unexpected enrollment") }
 if os.Getenv("DIAGNOSTIC_FAKE_FAIL") == "1" { return errors.New("fake failure") }
 if err := os.WriteFile(filepath.Join(os.Getenv("RHIZA_DIAGNOSTIC_DIR"), "ready"), nil, 0600); err != nil { return err }
 <-ctx.Done()
 return nil
}
GO
(cd "$scratch" && CGO_ENABLED=0 go test -c -o rhiza .)
for mode in cpu trace; do
	mkdir "$scratch/$mode"
	RHIZA_DIAGNOSTIC_MODE=$mode RHIZA_DIAGNOSTIC_DIR=$scratch/$mode RHIZA_NODE_ID=n0 \
		"$scratch/rhiza" > "$scratch/$mode/log" 2>&1 &
	pid=$!
	i=0
	while [ ! -f "$scratch/$mode/ready" ]; do
		i=$((i+1)); [ "$i" -lt 100 ] && kill -0 "$pid"; sleep 0.05
	done
	kill -TERM "$pid"
	wait "$pid"
	pid=
	[ "$(cat "$scratch/$mode/n0.exit")" = 0 ]
	[ -s "$scratch/$mode/n0.$mode" ]
	other=cpu; [ "$mode" != cpu ] || other=trace
	[ ! -e "$scratch/$mode/n0.$other" ]
	if [ "$mode" = cpu ]; then
		go tool pprof -text "$scratch/rhiza" "$scratch/$mode/n0.cpu" > "$scratch/$mode/summary.txt"
	else
		for kind in syscall sched net sync; do
			go tool trace -pprof="$kind" "$scratch/$mode/n0.trace" > "$scratch/$mode/$kind.pprof"
		done
	fi
done
status=0
RHIZA_DIAGNOSTIC_MODE=cpu RHIZA_DIAGNOSTIC_DIR=$scratch/cpu RHIZA_NODE_ID=n0 \
	"$scratch/rhiza" -test.run=other > "$scratch/invalid.log" 2>&1 || status=$?
[ "$status" = 2 ]
mkdir "$scratch/failure"
status=0
DIAGNOSTIC_FAKE_FAIL=1 RHIZA_DIAGNOSTIC_MODE=cpu RHIZA_DIAGNOSTIC_DIR=$scratch/failure RHIZA_NODE_ID=n1 \
	"$scratch/rhiza" > "$scratch/failure/log" 2>&1 || status=$?
[ "$status" = 1 ] && [ "$(cat "$scratch/failure/n1.exit")" = 1 ]
printf 'fake fixture signal/flush/isolation/invalid-argv/failure checks PASS\n'
