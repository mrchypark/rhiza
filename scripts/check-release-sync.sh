#!/bin/sh
# Verify that a core release tag (v<version>), the Rust SDK version, and
# crates.io agree. Operator releases are versioned and verified independently
# via scripts/check-operator-release-sync.sh (operator-v<version>).
#
# Usage: scripts/check-release-sync.sh [tag]
#
# Without an argument the tag pointing at HEAD is used. Exits non-zero when the
# tag is not annotated, is not a v<version> tag, when its version differs from
# sdk/rust/Cargo.toml, or when crates.io does not serve that crate version as a
# live release.
set -eu

crate=rhizadb
manifest=sdk/rust/Cargo.toml

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repo_root"

tag=${1:-}
if [ -z "$tag" ]; then
    tag=$(git describe --exact-match --tags --match 'v[0-9]*' 2>/dev/null) || {
        echo "FAIL no core v* tag points at HEAD; pass the release tag explicitly" >&2
        exit 1
    }
fi

case "$tag" in
    v[0-9]*) ;;
    *)
        echo "FAIL $tag is not a core release tag (expected v<version>; use check-operator-release-sync.sh for operator-v<version>)" >&2
        exit 1
        ;;
esac

if [ "$(git cat-file -t "refs/tags/$tag" 2>/dev/null || true)" != tag ]; then
    echo "FAIL $tag is not an annotated tag; create it with: git tag -a $tag -m 'Rhiza $tag'" >&2
    exit 1
fi

tag_version=${tag#v}
manifest_version=$(sed -n 's/^version = "\(.*\)"/\1/p' "$manifest" | head -n 1)

if [ -z "$manifest_version" ]; then
    echo "FAIL could not read the package version from $manifest" >&2
    exit 1
fi

if [ "$tag_version" != "$manifest_version" ]; then
    echo "FAIL tag $tag is $tag_version but $manifest declares $manifest_version" >&2
    exit 1
fi

chart=deploy/helm/rhiza-operator/Chart.yaml
chart_version=$(sed -nE 's/^version:[[:space:]]*"?([^"]*)"?/\1/p' "$chart" | head -n 1)
if [ -z "$chart_version" ]; then
    echo "FAIL could not read operator chart version from $chart" >&2
    exit 1
fi
core_minor=$(printf '%s\n' "$tag_version" | cut -d. -f1,2)
op_minor=$(printf '%s\n' "$chart_version" | cut -d. -f1,2)
compat=deploy/operator/compatibility.json
if [ ! -f "$compat" ]; then
    echo "FAIL missing compatibility matrix $compat" >&2
    exit 1
fi
if ! jq -e --arg op "$op_minor" --arg core "$core_minor" \
    '.matrix[] | select(.operatorMinor == $op) | .supportedCoreMinors | index($core) != null' \
    "$compat" >/dev/null; then
    echo "FAIL compatibility matrix $compat does not list core minor $core_minor ($tag) under operator minor $op_minor ($chart_version)" >&2
    exit 1
fi

if ! body=$(curl -fsS -H 'User-Agent: rhiza-release-sync' "https://crates.io/api/v1/crates/$crate/$tag_version"); then
    echo "FAIL $crate $tag_version is not visible on crates.io; publish the crate before tagging it" >&2
    exit 1
fi

case $body in
    *'"num":"'"$tag_version"'"'*'"yanked":false'*) ;;
    *)
        echo "FAIL the crates.io record for $crate $tag_version is missing, mismatched, or yanked" >&2
        exit 1
        ;;
esac

echo "OK $tag == $crate $tag_version, published and not yanked"
