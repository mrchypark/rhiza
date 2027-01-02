#!/bin/sh
# Check a loaded native image, without Kubernetes or an object-store connection.
set -eu

[ "$#" -eq 4 ] || { echo 'usage: test-operator-image.sh IMAGE ARCH REVISION VERSION' >&2; exit 2; }
image=$1 arch=$2 revision=$3 version=$4
case "$arch" in amd64) machine='62 0' ;; arm64) machine='183 0' ;; *) exit 2 ;; esac
[ "${#revision}" -eq 40 ] || exit 2
case "$revision" in *[!0-9a-f]*) exit 2 ;; esac
[ -n "$version" ]
work=$(mktemp -d "${TMPDIR:-/tmp}/rhiza-operator-image.XXXXXX")
files="rhiza-operator-files-$arch-$$"
operator="rhiza-operator-runtime-$arch-$$"
init="rhiza-ha-init-runtime-$arch-$$"
gateway="rhiza-gateway-runtime-$arch-$$"
files_id='' operator_id='' init_id='' gateway_id=''
init_tmp="$work/init-tmp"
mkdir -p "$init_tmp"
chmod 0777 "$init_tmp"
create_owned() {
    if created_id=$(docker create "$@"); then
        [ "${#created_id}" -eq 64 ] || { echo 'unverified container ID; cleanup requires inspection' >&2; return 1; }
        case "$created_id" in *[!0-9a-f]*) echo 'unverified container ID; cleanup requires inspection' >&2; return 1 ;; esac
        printf '%s\n' "$created_id"
    else
        return "$?"
    fi
}
cleanup() {
    status=$?
    cleanup_failed=0
    trap - EXIT HUP INT TERM
    for id in "$files_id" "$operator_id" "$init_id" "$gateway_id"; do
        [ -n "$id" ] || continue
        if remaining=$(docker ps -aq --no-trunc --filter "id=$id"); then
            if [ -n "$remaining" ]; then
                if [ "$remaining" = "$id" ]; then
                    docker rm -f "$id" >/dev/null || cleanup_failed=1
                else
                    cleanup_failed=1
                fi
            fi
            if remaining=$(docker ps -aq --no-trunc --filter "id=$id"); then
                [ -z "$remaining" ] || cleanup_failed=1
            else
                cleanup_failed=1
            fi
        else
            cleanup_failed=1
        fi
    done
    rm -r "$work" || cleanup_failed=1
    [ "$cleanup_failed" -eq 0 ] || { echo 'owned container cleanup could not be verified' >&2; [ "$status" -ne 0 ] || status=1; }
    [ "$status" -eq 0 ] || echo 'operator image smoke failed; inspect the original failure and cleanup output' >&2
    exit "$status"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

docker image inspect "$image" > "$work/image.json"
jq -e --arg arch "$arch" --arg revision "$revision" --arg version "$version" '
  length == 1 and .[0].Os == "linux" and .[0].Architecture == $arch and
  .[0].Config.User == "65532:65532" and
  .[0].Config.Labels["org.opencontainers.image.revision"] == $revision and
  .[0].Config.Labels["org.opencontainers.image.version"] == $version
' "$work/image.json" >/dev/null
files_id=$(create_owned --name "$files" "$image")
for binary in bin/rhiza-operator bin/rhiza-ha-init libexec/rhiza-ha-init; do
    mkdir -p "$work/$(dirname "$binary")"
    docker cp -L "$files_id:/usr/local/$binary" "$work/$binary"
    magic=$(od -An -tx1 -N6 "$work/$binary" | tr -d ' \n')
    [ "$magic" = 7f454c460201 ] || { echo "not a little-endian ELF64 binary: $binary" >&2; exit 1; }
    actual=$(od -An -tu1 -j18 -N2 "$work/$binary" | awk '{$1=$1;print}')
    [ "$actual" = "$machine" ] || { echo "wrong ELF machine: $binary" >&2; exit 1; }
done
docker cp "$files_id:/etc/ssl/certs/ca-certificates.crt" "$work/ca-certificates.crt"
[ -s "$work/ca-certificates.crt" ] || { echo 'missing CA bundle' >&2; exit 1; }

operator_id=$(create_owned --name "$operator" --platform "linux/$arch" \
    --network none --read-only --tmpfs /tmp:rw,nosuid,nodev,noexec,size=1m,mode=1777 \
    --cap-drop ALL --security-opt no-new-privileges \
    --entrypoint /usr/local/bin/rhiza-operator "$image" --help)
timeout 30s docker start -a "$operator_id" > "$work/operator-help" 2>&1
grep -q 'namespace' "$work/operator-help"

init_id=$(create_owned --name "$init" --platform "linux/$arch" \
    --network none --read-only --mount "type=bind,source=$init_tmp,target=/tmp" \
    --cap-drop ALL --security-opt no-new-privileges \
    --entrypoint /usr/local/bin/rhiza-ha-init "$image" prepare-identity \
    --cr-uid image-smoke-cluster --generation 0 --pod-uid image-smoke-pod \
    --identity-file /tmp/identity --termination-message /tmp/termination)
timeout 30s docker start -a "$init_id" > "$work/init-output" 2>&1
[ -s "$init_tmp/identity" ] && [ -s "$init_tmp/termination" ] ||
    { echo 'ha-init did not write identity evidence' >&2; exit 1; }

# Invalid gateway arguments must reach the standalone gateway parser. This
# requires neither Kubernetes credentials nor a running listener.
gateway_id=$(create_owned --name "$gateway" --platform "linux/$arch" \
    --network none --read-only --cap-drop ALL --security-opt no-new-privileges \
    --entrypoint /usr/local/libexec/rhiza-ha-init "$image" serve-handoff-gateway)
gateway_status=0
timeout 30s docker start -a "$gateway_id" > "$work/gateway-output" 2>&1 || gateway_status=$?
[ "$gateway_status" -eq 1 ] && grep -Fxq 'invalid serve-handoff-gateway arguments' "$work/gateway-output" ||
    { echo 'standalone gateway did not reach its argument validation' >&2; exit 1; }
printf 'verified linux/%s: operator, multicall init and standalone gateway; image metadata revision %s, version %s\n' "$arch" "$revision" "$version"
