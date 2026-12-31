#!/bin/sh
# Offline tests for scripts/check-operator-release-sync.sh and
# scripts/check-release-sync.sh tag prefix separation.
set -eu

repo_root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repo_root"

chart_version=$(sed -nE 's/^version:[[:space:]]*"?([^"]*)"?/\1/p' deploy/helm/rhiza-operator/Chart.yaml | head -n 1)
test -n "$chart_version"

# 1. Valid untagged check against current Chart.yaml version must pass.
sh scripts/check-operator-release-sync.sh --allow-untagged "operator/v$chart_version"

# 2. Non-operator tag prefixes (core v* and legacy operator-v*) must be rejected.
if sh scripts/check-operator-release-sync.sh --allow-untagged "v$chart_version" 2>/dev/null; then
    echo "FAIL check-operator-release-sync.sh accepted core tag v$chart_version" >&2
    exit 1
fi
if sh scripts/check-operator-release-sync.sh --allow-untagged "operator-v$chart_version" 2>/dev/null; then
    echo "FAIL check-operator-release-sync.sh accepted legacy tag operator-v$chart_version" >&2
    exit 1
fi

# 3. Mismatched operator version must be rejected.
if sh scripts/check-operator-release-sync.sh --allow-untagged "operator/v99.99.99" 2>/dev/null; then
    echo "FAIL check-operator-release-sync.sh accepted mismatched version" >&2
    exit 1
fi

# 4. Untagged check without --allow-untagged must fail when tag does not exist.
if sh scripts/check-operator-release-sync.sh "operator/v99.99.99" 2>/dev/null; then
    echo "FAIL check-operator-release-sync.sh accepted nonexistent git tag" >&2
    exit 1
fi

# 5. Core check-release-sync.sh must reject operator/v* tag prefix immediately.
if sh scripts/check-release-sync.sh "operator/v$chart_version" 2>/dev/null; then
    echo "FAIL check-release-sync.sh accepted operator tag operator/v$chart_version" >&2
    exit 1
fi

# 6. Verify compatibility matrix maps current operator minor and independent 0.1
#    minor to the current core minor, and rejects unmapped core minors.
core_version=$(sed -n 's/^version = "\(.*\)"/\1/p' sdk/rust/Cargo.toml | head -n 1)
op_minor=$(printf '%s\n' "$chart_version" | cut -d. -f1,2)
core_minor=$(printf '%s\n' "$core_version" | cut -d. -f1,2)
jq -e --arg op "$op_minor" --arg core "$core_minor" \
    '.matrix[] | select(.operatorMinor == $op) | .supportedCoreMinors | index($core) != null' \
    deploy/operator/compatibility.json >/dev/null
jq -e --arg core "$core_minor" \
    '.matrix[] | select(.operatorMinor == "0.1") | .supportedCoreMinors | index($core) != null' \
    deploy/operator/compatibility.json >/dev/null
if jq -e --arg op "$op_minor" \
    '.matrix[] | select(.operatorMinor == $op) | .supportedCoreMinors | index("99.99") != null' \
    deploy/operator/compatibility.json >/dev/null; then
    echo "FAIL compatibility matrix unexpectedly matched unmapped core minor 99.99" >&2
    exit 1
fi

# 7. A version-matched operator still lacks the reference host's serve command.
containers=$(yq -o=json '.spec.workload.podTemplate.spec.containers' deploy/operator/automatic-example.yaml)
printf '%s\n' "$containers" |
    jq -e 'length == 1 and (.[0] |
        .image == "registry.invalid/rhiza-managed-reference:replace-me" and
        .command == ["/usr/local/bin/rhiza-ha-init"] and
        .args == ["serve-managed-sql","--runtime-profile","/etc/rhiza/managed/runtime.json",
                  "--identity-file","/var/lib/rhiza/identity.json","--handoff-file","/var/lib/rhiza/bootstrap.json",
                  "--listen","0.0.0.0:8080"] and
        .readinessProbe.httpGet == {path:"/readyz",port:8080})' >/dev/null

# 8. Replica control must reuse the installed example, not define another workload.
example=deploy/operator/automatic-example.yaml
name=$(yq -er '.metadata.name' "$example")
namespace=$(yq -er '.metadata.namespace' "$example")
replica_docs=$(sed -n '/^### Replica control$/,/^##/p' deploy/operator/README.md)
printf '%s\n' "$replica_docs" | grep -Fq '(automatic-example.yaml)'
printf '%s\n' "$replica_docs" | grep -Fxq "  name: $name"
printf '%s\n' "$replica_docs" | grep -Fxq "kubectl scale rhizacluster/$name --replicas=5 -n $namespace"
if printf '%s\n' "$replica_docs" | grep -Eq '^[[:space:]]*image:'; then
    echo "FAIL replica control must reuse automatic-example.yaml, not supply a workload image" >&2
    exit 1
fi

echo "OK release-sync separation, managed workload and compatibility matrix tests passed"
