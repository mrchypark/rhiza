#!/bin/sh
# Offline tests for scripts/check-operator-release-sync.sh and
# scripts/check-release-sync.sh tag prefix separation.
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repo_root"

chart_version=$(sed -nE 's/^version:[[:space:]]*"?([^"]*)"?/\1/p' deploy/helm/rhiza-operator/Chart.yaml | head -n 1)
test -n "$chart_version"

# 1. Valid untagged check against current Chart.yaml version must pass.
sh scripts/check-operator-release-sync.sh --allow-untagged "operator-v$chart_version"

# 2. Non-operator tag prefix must be rejected by check-operator-release-sync.sh.
if sh scripts/check-operator-release-sync.sh --allow-untagged "v$chart_version" 2>/dev/null; then
    echo "FAIL check-operator-release-sync.sh accepted core tag v$chart_version" >&2
    exit 1
fi

# 3. Mismatched operator version must be rejected.
if sh scripts/check-operator-release-sync.sh --allow-untagged "operator-v99.99.99" 2>/dev/null; then
    echo "FAIL check-operator-release-sync.sh accepted mismatched version" >&2
    exit 1
fi

# 4. Untagged check without --allow-untagged must fail when tag does not exist.
if sh scripts/check-operator-release-sync.sh "operator-v99.99.99" 2>/dev/null; then
    echo "FAIL check-operator-release-sync.sh accepted nonexistent git tag" >&2
    exit 1
fi

# 5. Core check-release-sync.sh must reject operator-v* tag prefix immediately.
if sh scripts/check-release-sync.sh "operator-v$chart_version" 2>/dev/null; then
    echo "FAIL check-release-sync.sh accepted operator tag operator-v$chart_version" >&2
    exit 1
fi

# 6. Verify major.minor compatibility alignment between core and operator.
core_version=$(sed -n 's/^version = "\(.*\)"/\1/p' sdk/rust/Cargo.toml | head -n 1)
op_minor=$(printf '%s\n' "$chart_version" | cut -d. -f1,2)
core_minor=$(printf '%s\n' "$core_version" | cut -d. -f1,2)
if [ "$op_minor" != "$core_minor" ]; then
    echo "FAIL current core minor ($core_minor) and operator minor ($op_minor) are out of sync" >&2
    exit 1
fi

echo "OK release-sync separation and minor-compatibility tests passed"
