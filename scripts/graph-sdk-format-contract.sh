#!/bin/sh
set -eu
export GOWORK=off

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"
tmp=$(mktemp -d "${TMPDIR:-/tmp}/rhiza-sdk-format.XXXXXXXX")
cleanup() {
  result=$?
  trap - EXIT HUP INT TERM
  if ! rm -rf "$tmp" || [ -e "$tmp" ] || [ -L "$tmp" ]; then
    printf 'SDK format cleanup failed: %s\n' "$tmp" >&2
    if [ "$result" -eq 0 ]; then result=1; fi
  fi
  printf 'SDK format contract exit=%s\n' "$result" >&2
  exit "$result"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
mkdir "$tmp/data"
for version in v0.16.1 v0.17.0; do
  cp go.mod "$tmp/$version.mod"
  cp go.sum "$tmp/$version.sum"
  go mod edit -modfile="$tmp/$version.mod" -require="github.com/mrchypark/latticedb-go@$version"
  go mod download -modfile="$tmp/$version.mod" github.com/mrchypark/latticedb-go
  test "$(go list -modfile="$tmp/$version.mod" -m -f '{{.Version}}' github.com/mrchypark/latticedb-go)" = "$version"
  test "$(go list -modfile="$tmp/$version.mod" -m -f '{{if .Replace}}replaced{{else}}original{{end}}' github.com/mrchypark/latticedb-go)" = original
  go list -modfile="$tmp/$version.mod" -m -json github.com/mrchypark/latticedb-go
  go test -tags rhiza_legacy_latticedb -modfile="$tmp/$version.mod" -c -o "$tmp/$version.test" ./pkg/materializer
done
run() {
  RHIZA_SDK_FORMAT_MODE=$2 RHIZA_SDK_FORMAT_DIR="$tmp/data" \
    "$tmp/$1.test" -test.run='^TestGraphSDKFormatContract$' -test.v -test.timeout=30s
}
run v0.16.1 create
run v0.17.0 upgrade
run v0.17.0 reopen
run v0.16.1 reject
