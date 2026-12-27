#!/bin/sh
# Verify that an operator release tag (operator-v<version>), Helm Chart.yaml,
# operator manifests, kustomization, and CRD copies agree.
#
# Usage: scripts/check-operator-release-sync.sh [--allow-untagged] [operator-v<version>]
set -eu

allow_untagged=0
if [ "${1:-}" = "--allow-untagged" ]; then
    allow_untagged=1
    shift
fi

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repo_root"

tag=${1:-}
if [ -z "$tag" ]; then
    tag=$(git describe --exact-match --tags --match 'operator-v*' 2>/dev/null) || {
        echo "FAIL no operator-v* tag points at HEAD; pass the operator release tag explicitly" >&2
        exit 1
    }
fi

case "$tag" in
    operator-v[0-9]*) ;;
    *)
        echo "FAIL $tag is not an operator release tag (expected operator-v<version>)" >&2
        exit 1
        ;;
esac

if [ "$allow_untagged" -eq 0 ]; then
    if [ "$(git cat-file -t "refs/tags/$tag" 2>/dev/null || true)" != tag ]; then
        echo "FAIL $tag is not an annotated tag; create it with: git tag -a $tag -m 'Rhiza Operator $tag'" >&2
        exit 1
    fi
fi

tag_version=${tag#operator-v}
chart=deploy/helm/rhiza-operator/Chart.yaml
core_manifest=sdk/rust/Cargo.toml

chart_version=$(sed -nE 's/^version:[[:space:]]*"?([^"]*)"?/\1/p' "$chart" | head -n 1)
app_version=$(sed -nE 's/^appVersion:[[:space:]]*"?([^"]*)"?/\1/p' "$chart" | head -n 1)
core_version=$(sed -n 's/^version = "\(.*\)"/\1/p' "$core_manifest" | head -n 1)

if [ -z "$chart_version" ] || [ -z "$app_version" ]; then
    echo "FAIL could not read version/appVersion from $chart" >&2
    exit 1
fi

if [ -z "$core_version" ]; then
    echo "FAIL could not read core version from $core_manifest" >&2
    exit 1
fi

if [ "$chart_version" != "$tag_version" ]; then
    echo "FAIL $chart version is $chart_version, expected $tag_version" >&2
    exit 1
fi

if [ "$app_version" != "v$tag_version" ]; then
    echo "FAIL $chart appVersion is $app_version, expected v$tag_version" >&2
    exit 1
fi

op_minor=$(printf '%s\n' "$tag_version" | cut -d. -f1,2)
core_minor=$(printf '%s\n' "$core_version" | cut -d. -f1,2)
compat=deploy/operator/compatibility.json
if [ ! -f "$compat" ]; then
    echo "FAIL missing compatibility matrix $compat" >&2
    exit 1
fi
if ! jq -e --arg op "$op_minor" --arg core "$core_minor" \
    '.matrix[] | select(.operatorMinor == $op) | .supportedCoreMinors | index($core) != null' \
    "$compat" >/dev/null; then
    echo "FAIL compatibility matrix $compat does not map operator minor $op_minor ($tag) to core minor $core_minor ($core_version)" >&2
    exit 1
fi

operator_refs=$(grep -R -l 'ghcr.io/mrchypark/rhiza-operator:v[0-9]' deploy/operator deploy/operator-managed || true)
if [ -z "$operator_refs" ]; then
    echo "FAIL no versioned rhiza-operator deployment refs found" >&2
    exit 1
fi
for file in $operator_refs; do
    versions=$(sed -n 's/.*ghcr\.io\/mrchypark\/rhiza-operator:v\([0-9][^"[:space:]]*\).*/\1/p' "$file")
    for version in $versions; do
        if [ "$version" != "$tag_version" ]; then
            echo "FAIL $file references rhiza-operator:v$version, expected v$tag_version" >&2
            exit 1
        fi
    done
done

managed_tag=$(sed -n 's/^[[:space:]]*newTag:[[:space:]]*v\(.*\)$/\1/p' deploy/operator-managed/kustomization.yaml | head -n 1)
if [ "$managed_tag" != "$tag_version" ]; then
    echo "FAIL deploy/operator-managed kustomization image tag is ${managed_tag:-missing}, expected $tag_version" >&2
    exit 1
fi

if ! cmp -s deploy/operator/cluster-crd.yaml deploy/helm/rhiza-operator/crds/cluster-crd.yaml; then
    echo "FAIL deploy/operator/cluster-crd.yaml and deploy/helm/rhiza-operator/crds/cluster-crd.yaml differ" >&2
    exit 1
fi

echo "OK $tag == rhiza-operator chart $chart_version (image v$tag_version); manifests and CRDs synchronized"
