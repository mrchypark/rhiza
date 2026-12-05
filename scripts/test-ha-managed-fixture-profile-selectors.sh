#!/bin/sh
set -eu
cd "$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
. scripts/ha-managed-bootstrap-fixture.sh

assert_family() {
  selector=$1 expected=$2
  actual=$(managed_fixture_profile_family "$selector")
  [ "$actual" = "$expected" ] || {
    printf 'fixture %s selected family %s, want %s\n' "$selector" "$actual" "$expected" >&2
    return 1
  }
}

assert_family internal internal
assert_family internal-append-only internal
assert_family graph graph
assert_family graph-append-only graph

[ "$(managed_fixture_profile_protocol internal)" = rhiza-managed-request-append-only/v1 ]
[ "$(managed_fixture_profile_protocol internal-append-only)" = rhiza-managed-request-append-only/v1 ]
[ "$(managed_fixture_profile_protocol graph)" = rhiza-managed-request-graph-append-only/v1 ]
[ "$(managed_fixture_profile_protocol graph-append-only)" = rhiza-managed-request-graph-append-only/v1 ]
for retired in legacy mixed sql rhiza-managed-sql/v1 rhiza-managed-sql-kv/v1 rhiza-managed-request/v1 rhiza-managed-request-graph/v1; do
  if managed_fixture_profile_family "$retired" >/dev/null 2>&1; then
    printf 'retired profile was accepted as a fixture family: %s\n' "$retired" >&2
    exit 1
  fi
  if managed_fixture_profile_protocol "$retired" >/dev/null 2>&1; then
    printf 'retired protocol was accepted as a fixture selector: %s\n' "$retired" >&2
    exit 1
  fi
done

if grep -Eq '\[ "\$fixture_case" = (internal|graph) \]' scripts/ha-managed-bootstrap-fixture.sh; then
  echo 'profile-specific fixture gates still compare only a legacy case name' >&2
  exit 1
fi
gate_count=$(grep -Ec 'if \[ "\$fixture_family" = (internal|graph) \]; then' scripts/ha-managed-bootstrap-fixture.sh)
[ "$gate_count" -eq 7 ] || {
  printf 'found %s profile-family gate sites, want 7 (setup, prefault, both replacements and restart)\n' "$gate_count" >&2
  exit 1
}

matrix=.github/workflows/ha-managed-bootstrap.yml
[ "$(grep -c 'fixture:' "$matrix")" -eq 6 ] || {
  echo 'bootstrap matrix must keep exactly six final-profile/provider lanes' >&2
  exit 1
}
[ "$(grep -Fxc '          - fixture: internal' "$matrix")" -eq 3 ]
[ "$(grep -Fxc '          - fixture: graph' "$matrix")" -eq 3 ]
if grep -Eq 'fixture: (legacy|mixed|internal-append-only|graph-append-only)' "$matrix"; then
  echo 'retired or duplicate alias lanes remain in bootstrap matrix' >&2
  exit 1
fi
awk '
  /- fixture:/ { fixture=$3 }
  /provider:/ { count[fixture SUBSEP $2]++ }
  END {
    split("internal graph", fixtures); split("s3 gcs azure", providers)
    for (i=1; i<=2; i++) for (j=1; j<=3; j++)
      if (count[fixtures[i] SUBSEP providers[j]] != 1) exit 1
  }
' "$matrix" || { echo 'bootstrap matrix lost or duplicated a final-profile/provider pair' >&2; exit 1; }

printf '%s\n' 'PASS: internal and Graph fixture selectors share policy-specific gates with their append-only profiles'

render_scratch=$(mktemp -d)
trap 'rm -f "$render_scratch/install.yaml" "$render_scratch/install.jsonl" "$render_scratch/candidate.json" "$render_scratch/published.json"; rmdir "$render_scratch"' EXIT HUP INT TERM
kubectl kustomize deploy/operator-managed > "$render_scratch/install.yaml"
yq -o=json -I=0 '.' "$render_scratch/install.yaml" > "$render_scratch/install.jsonl"
managed_fixture_render_install "$render_scratch/install.jsonl" test-namespace candidate:local false > "$render_scratch/candidate.json"
jq -e '.items[]|select(.kind=="Deployment")|.spec.template.spec.containers[]|select(.name=="operator")|.image=="candidate:local" and (.args|index("--watch-namespaces=$(POD_NAMESPACE)"))!=null and all(.args[]; startswith("--managed-runtime-profile=")|not)' "$render_scratch/candidate.json" >/dev/null
managed_fixture_render_install "$render_scratch/install.jsonl" test-namespace published:pinned true > "$render_scratch/published.json"
jq -e '.items[]|select(.kind=="Deployment")|any(.spec.template.spec.volumes[]; .name=="managed-runtime" and .secret.secretName=="runtime") and any(.spec.template.spec.containers[]; .image=="published:pinned" and (.args|index("--managed-runtime-profile=/etc/rhiza/managed/runtime.json"))!=null)' "$render_scratch/published.json" >/dev/null
if managed_fixture_render_install "$render_scratch/install.jsonl" test-namespace candidate:local invalid; then exit 1; fi
printf '%s\n' 'PASS: candidate per-cluster Secret selection and pinned published CLI installation remain separate'
