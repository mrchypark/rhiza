#!/bin/sh
# Rebuild sdk/rust/native from the production Go sources required by cmd/rhiza-ffi,
# and vendor the Go module closure into it so a build of the packaged crate
# resolves every module from the crate instead of the network.
# Run from any directory; the output deliberately excludes Go tests and benchmarks.
set -eu
# Do not let a packager's GOFLAGS (including persisted go env defaults)
# choose the sources available to downstream builds.
export GOENV=off GOFLAGS=

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
sdk_dir=$(CDPATH= cd -- "$script_dir/.." && pwd)
repo_dir=$(CDPATH= cd -- "$sdk_dir/../.." && pwd)
native_dir="$sdk_dir/native"
temporary_dir=$(mktemp -d "$sdk_dir/.native.tmp.XXXXXX")
filter_dir=
cleanup_owned_dir() {
    owned_dir=$1
    case "$owned_dir" in
        "$sdk_dir"/.native.tmp.*|"$sdk_dir"/.native-vendor-filter.*) ;;
        *) echo 'FAIL refusing to clean a directory outside the owned temporary prefixes' >&2; return 1 ;;
    esac
    if [ -e "$owned_dir" ] || [ -L "$owned_dir" ]; then
        rm -rf "$owned_dir" || { echo "FAIL unable to clean owned temporary directory" >&2; return 1; }
    fi
    if [ -e "$owned_dir" ] || [ -L "$owned_dir" ]; then
        echo 'FAIL owned temporary directory remains after cleanup' >&2
        return 1
    fi
}
cleanup() {
    cleanup_status=0
    cleanup_owned_dir "$temporary_dir" || cleanup_status=1
    if [ -n "$filter_dir" ]; then
        cleanup_owned_dir "$filter_dir" || cleanup_status=1
    fi
    [ "$cleanup_status" -eq 0 ] || return "$cleanup_status"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
case "$temporary_dir" in
    "$sdk_dir"/.native.tmp.*) ;;
    *) echo 'FAIL mktemp returned a path outside the owned temporary prefix' >&2; exit 1 ;;
esac

mkdir -p "$temporary_dir"
cp "$repo_dir/go.mod" "$repo_dir/go.sum" "$repo_dir/rhiza.go" "$repo_dir/replica.go" "$repo_dir/managed_replica.go" "$repo_dir/replica_fence.go" "$repo_dir/replica_learner_checkpoint.go" "$repo_dir/replica_sync.go" "$repo_dir/config_env.go" "$repo_dir/operator_handler.go" "$repo_dir/membership.go" "$temporary_dir/"

(
    cd "$repo_dir"
    export NATIVE_OUTPUT="$temporary_dir"
    # These directories are used only by repository Go tests. The crate
    # builds cmd/rhiza-ffi; it does not run the repository qualification suite.
    find cmd/rhiza-ffi internal pkg -type f ! -name '*_test.go' \
        ! -path 'pkg/materializer/testdata/*' \
        ! -path 'internal/foregroundcosttest/*' \
        ! -path 'internal/objstore/versityfixture/*' -exec sh -c '
        for source do
            # Retain all ordinary/platform sources and disabled counterparts.
            # Only the explicit repository qualification tag is excluded.
            first=
            IFS= read -r first < "$source" || :
            [ "$first" != "//go:build rhiza_local_testhooks" ] || continue
            target="$NATIVE_OUTPUT/$source"
            mkdir -p "$(dirname "$target")"
            cp "$source" "$target"
        done
    ' sh {} +
)

rm -rf "$native_dir"
mv "$temporary_dir" "$native_dir"

hash_files() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$@"
    else
        shasum -a 256 "$@"
    fi
}

before=$(hash_files "$native_dir/go.mod" "$native_dir/go.sum")
(cd "$native_dir" && GOWORK=off go mod vendor)
# Markdown and provider replay captures are compiler-unread here: this generated
# native tree has no go:embed directive targeting them. Preserve legal/notice
# Markdown names; keep any candidate in a package containing go:embed
# conservatively rather than attempting to parse embed patterns.
# x/sys/unix/mkerrors.sh only regenerates the already bundled syscall Go tables;
# native compilation never runs it.
# Apply the same conservative embed preservation to that exact generator.
# BEGIN native-vendor compiler-unread input filter
NATIVE_VENDOR=$native_dir/vendor
export NATIVE_VENDOR
find "$native_dir/vendor" -type f -exec sh -eu -c '
    for source do
        # These pinned dependency doc.go files contain package prose plus a
        # package clause, with legal/build-tag preambles where applicable.
        # Retain the complete legal/build-tag preamble and package clause while omitting
        # only the documentation body. Unknown dependency contents are kept.
        expected_hash=
        expected_module_version=
        legal_header_lines=0
        package_line=0
        extra_lines=
        case "$source" in
            # Reviewed generated files: standalone // prose after the package
            # clause is never inside a string or block comment at these hashes.
            "$NATIVE_VENDOR/go.opentelemetry.io/otel/semconv/v1.45.0/attribute_group.go")
                expected_hash=481b4167c550a74772522aa584e1e5f7b98a91cbe2ee3aa6ba69f770c22dfc17
                expected_module_version="go.opentelemetry.io/otel v1.48.0" ;;
            "$NATIVE_VENDOR/go.opentelemetry.io/otel/semconv/v1.37.0/attribute_group.go")
                expected_hash=38a6475feb50e348c81c3e09c4dbfc4b0cf1e99166450d28e2d366ef7042b4a6
                expected_module_version="go.opentelemetry.io/otel v1.48.0" ;;
            "$NATIVE_VENDOR/google.golang.org/api/storage/v1/storage-gen.go")
                expected_hash=228e26d88479ec1b813a876da939d7ed2af95d1a1f7267b9478f2fd5210a326a
                expected_module_version="google.golang.org/api v0.319.0" ;;
            "$NATIVE_VENDOR/github.com/envoyproxy/go-control-plane/envoy/config/route/v3/route_components.pb.go")
                expected_hash=ed902d9a09f732bb25df42193e73468462458cf1e14184312290296603e48e1a
                expected_module_version="github.com/envoyproxy/go-control-plane/envoy v1.40.1-0.20261014170222-9c4befd3c419" ;;
            "$NATIVE_VENDOR/cloud.google.com/go/storage/internal/apiv2/storagepb/storage.pb.go")
                expected_hash=e1e696cd225ff526b1d467fc4c754acb207a6532564edff79a282c623cbc4bc2
                expected_module_version="cloud.google.com/go/storage v1.71.1" ;;
            "$NATIVE_VENDOR/github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3/cluster.pb.go")
                expected_hash=d674c0984ed9b093f1a8a0690f5f95a235df9d99de199ff1dbc3339a882e1012
                expected_module_version="github.com/envoyproxy/go-control-plane/envoy v1.40.1-0.20261014170222-9c4befd3c419" ;;
            "$NATIVE_VENDOR/github.com/envoyproxy/go-control-plane/envoy/extensions/filters/network/http_connection_manager/v3/http_connection_manager.pb.go")
                expected_hash=dea4b8421980c09f9f52812a754a8dc9df2e796b9fb8573c55cf0b1cdb4e2f43
                expected_module_version="github.com/envoyproxy/go-control-plane/envoy v1.40.1-0.20261014170222-9c4befd3c419" ;;
            "$NATIVE_VENDOR/cloud.google.com/go/storage/doc.go")
                expected_hash=8b52b8b3c1f21aabacdd47b9bcd405d47f48503634d08e9e9ad184b8155145c5
                expected_module_version="cloud.google.com/go/storage v1.56.0"
                legal_header_lines=13; package_line=429 ;;
            "$NATIVE_VENDOR/github.com/Azure/azure-sdk-for-go/sdk/azcore/doc.go")
                expected_hash=cd41f51ee7acac26bf380f204b570980bd1537bf67bd091e3e1376e8f12e71f2
                expected_module_version="github.com/Azure/azure-sdk-for-go/sdk/azcore v1.18.1"
                legal_header_lines=6; package_line=264 ;;
            "$NATIVE_VENDOR/github.com/prometheus/client_golang/prometheus/doc.go")
                expected_hash=6e120e8402699d5f622c2b548ce23fba0b4b7d11eb95c15319ac83533a93e03f
                expected_module_version="github.com/prometheus/client_golang v1.17.0"
                legal_header_lines=12; package_line=210 ;;
            "$NATIVE_VENDOR/go.opentelemetry.io/otel/metric/doc.go")
                expected_hash=5f057f47f648b8641ed912d24b5342098a2dad58fc94c4952e6e8ed6a83f9263
                expected_module_version="go.opentelemetry.io/otel/metric v1.45.0"
                legal_header_lines=2; package_line=204 ;;
            "$NATIVE_VENDOR/github.com/aws/aws-sdk-go-v2/aws/doc.go")
                expected_hash=94825054f9598903f778e5d737f7d9a6c045ebd124b4d8443be188b8c4c4fe1d
                expected_module_version="github.com/aws/aws-sdk-go-v2 v1.30.4"
                package_line=56; extra_lines="60 61 62" ;;
            "$NATIVE_VENDOR/github.com/go-kit/log/doc.go")
                expected_hash=96dde80c6fd2fa551850526754a92cb94d9dfb83009a5f8cf96528a9af22c535
                expected_module_version="github.com/go-kit/log v0.2.1"
                package_line=116 ;;
            "$NATIVE_VENDOR/golang.org/x/net/ipv4/doc.go")
                expected_hash=fd086c081fb6e9cd14ce0358084337126f1586993d3daf866a23d07b7128f7d2
                expected_module_version="golang.org/x/net v0.60.0"
                legal_header_lines=4; package_line=238 ;;
            "$NATIVE_VENDOR/golang.org/x/net/ipv6/doc.go")
                expected_hash=9f809bba900ce3cd5fea64fc8f8b3bf98f198df0333788ba2fd85502ba367790
                expected_module_version="golang.org/x/net v0.60.0"
                legal_header_lines=4; package_line=237 ;;
            "$NATIVE_VENDOR/go.opentelemetry.io/otel/trace/doc.go")
                expected_hash=1e8208f56ff8741291081bffa1ed81bb252fac4b4602440b70873a0b65dadc19
                expected_module_version="go.opentelemetry.io/otel/trace v1.45.0"
                legal_header_lines=2; package_line=119 ;;
            "$NATIVE_VENDOR/github.com/aws/aws-sdk-go-v2/aws/retry/doc.go")
                expected_hash=72b7b3a08eba1ee553cb3c0db395bfc89f746663297a2521dc12f736f179d3d5
                expected_module_version="github.com/aws/aws-sdk-go-v2 v1.30.4"
                package_line=80 ;;
            "$NATIVE_VENDOR/go.opentelemetry.io/otel/sdk/metric/doc.go")
                expected_hash=a3a52c8d7f3dc66829a4a8cef945728c543f477bc66d41a1e15c342509049c68
                expected_module_version="go.opentelemetry.io/otel/sdk/metric v1.45.0"
                legal_header_lines=2; package_line=89 ;;
        esac
        if [ -n "$expected_hash" ]; then
            [ -f "$NATIVE_VENDOR/modules.txt" ] || continue
            grep -Fqx "# $expected_module_version" "$NATIVE_VENDOR/modules.txt" || continue
            if command -v sha256sum >/dev/null 2>&1; then
                actual_hash=$(sha256sum "$source" | awk "{print \$1}")
            else
                actual_hash=$(shasum -a 256 "$source" | awk "{print \$1}")
            fi
            [ "$actual_hash" = "$expected_hash" ] || continue
            trimmed="$source.package-doc.$$"
            if [ "$package_line" -eq 0 ]; then
                # Leave blank lines so source locations remain unchanged.
                sed "/^package /,\$ s|^[[:space:]]*// .*||" "$source" > "$trimmed"
                mv "$trimmed" "$source"
                continue
            fi
            if [ "$legal_header_lines" -gt 0 ]; then
                sed -n "1,${legal_header_lines}p" "$source" > "$trimmed"
            else
                : > "$trimmed"
            fi
            sed -n "${package_line}p" "$source" >> "$trimmed"
            for extra_line in $extra_lines; do
                sed -n "${extra_line}p" "$source" >> "$trimmed"
            done
            if ! grep -q "^package " "$trimmed"; then
                echo "FAIL pinned package documentation has no retained package clause: $source" >&2
                exit 1
            fi
            mv "$trimmed" "$source"
            continue
        fi
        base=${source##*/}
        case "$source" in
            "$NATIVE_VENDOR/golang.org/x/sys/unix/mkerrors.sh") ;;
            "$NATIVE_VENDOR/google.golang.org/api/storage/v1/storage-api.json") ;;
            *)
                case "$base" in
                    *.[mM][dD]|*.replay) ;;
                    *) continue ;;
                esac
                ;;
        esac
        lower=$(printf "%s" "$base" | tr "[:upper:]" "[:lower:]")
        case "$lower" in
            *license*|*legal*|*notice*|*copying*|*copyright*) continue ;;
        esac
        dir=$(dirname "$source")
        keep=0
        while [ "$dir" != "$NATIVE_VENDOR" ] && [ "$dir" != "." ]; do
            for go_source in "$dir"/*.go; do
                [ -f "$go_source" ] || continue
                if grep -q "go:embed" "$go_source"; then
                    keep=1
                    break 2
                else
                    grep_status=$?
                    case "$grep_status" in
                        1) ;;
                        *)
                            echo "FAIL unable to inspect embed markers in $go_source" >&2
                            exit "$grep_status"
                            ;;
                    esac
                fi
            done
            parent=$(dirname "$dir")
            [ "$parent" = "$dir" ] && break
            dir=$parent
        done
        if [ "$keep" -eq 0 ]; then
            if rm -f "$source"; then
                :
            else
                rm_status=$?
                echo "FAIL unable to remove compiler-unread vendor input $source" >&2
                exit "$rm_status"
            fi
        fi
    done
' sh {} +
# END native-vendor compiler-unread input filter

# Build the union of vendored package directories needed by every archive
# target and native build profile, always with cgo enabled.
filter_dir=$(mktemp -d "$sdk_dir/.native-vendor-filter.XXXXXX")
case "$filter_dir" in
    "$sdk_dir"/.native-vendor-filter.*) ;;
    *) echo 'FAIL mktemp returned a filter path outside the owned temporary prefix' >&2; exit 1 ;;
esac
# Only omit Go files explicitly ignored by the compiler and never selected
# (even as embedded data) on any supported target. Compare the complete
# selected Go input lists before and after pruning, not just import paths.
vendor_inputs() {
    for tags in s3,gcs,azure s3,gcs,azure,purego s3,gcs,azure,noasm s3,gcs,azure,purego,noasm s3,gcs,azure,race; do
        inputs="$filter_dir/$target.$tags.inputs"
        (
            cd "$native_dir"
            CGO_ENABLED=1 GOOS="$target_os" GOARCH="$target_arch" GOWORK=off \
                go list -tags="$tags" -mod=vendor -deps -f '{{range .GoFiles}}keep{{"\t"}}{{$.Dir}}/{{.}}{{"\n"}}{{end}}{{range .CgoFiles}}keep{{"\t"}}{{$.Dir}}/{{.}}{{"\n"}}{{end}}{{range .EmbedFiles}}keep{{"\t"}}{{$.Dir}}/{{.}}{{"\n"}}{{end}}{{range .IgnoredGoFiles}}omit{{"\t"}}{{$.Dir}}/{{.}}{{"\n"}}{{end}}' ./cmd/rhiza-ffi
        ) > "$inputs"
        grep '^keep' "$inputs" > "$1.raw"
        LC_ALL=C sort "$1.raw" > "$1.$tags.files"
        if [ "$1" = "$filter_dir/$target.after" ]; then
            cmp "$filter_dir/$target.before.$tags.files" "$1.$tags.files"
        fi
    done
}
for target in linux-amd64 linux-arm64 darwin-amd64 darwin-arm64; do
    case "$target" in
        linux-amd64) target_os=linux; target_arch=amd64 ;;
        linux-arm64) target_os=linux; target_arch=arm64 ;;
        darwin-amd64) target_os=darwin; target_arch=amd64 ;;
        darwin-arm64) target_os=darwin; target_arch=arm64 ;;
    esac
    package_list="$filter_dir/$target.tsv"
    (
        cd "$native_dir"
        CGO_ENABLED=1 GOOS="$target_os" GOARCH="$target_arch" GOWORK=off \
            go list -tags=s3,gcs,azure -mod=vendor -deps -f '{{printf "%s\t%s" .ImportPath .Dir}}' ./cmd/rhiza-ffi
    ) > "$package_list"
    awk -F '\t' 'NF != 2 || $1 == "" || $2 == "" { bad=1 } END { if (NR == 0 || bad) exit 1 }' "$package_list" || {
        echo "FAIL invalid Go package metadata for $target" >&2
        exit 1
    }
    cut -f 1 "$package_list" > "$filter_dir/$target.imports.raw"
    sort -u "$filter_dir/$target.imports.raw" > "$filter_dir/$target.imports"
    rm -f "$filter_dir/$target.imports.raw"
    vendor_inputs "$filter_dir/$target.before"
done

expected_vendor_dir=$(CDPATH= cd -P -- "$native_dir/vendor" && pwd -P)
# BEGIN native-vendor unreachable Go source filter
vendor_dir_from_go_list() {
    if [ "$#" -ne 2 ]; then
        echo 'FAIL expected generated vendor directory and Go package metadata path' >&2
        return 1
    fi
    if [ -z "$1" ] || [ -z "$2" ]; then
        echo 'FAIL expected generated vendor directory and Go package metadata path' >&2
        return 1
    fi
    expected_vendor_dir_arg=$1
    package_list=$2
    actual_vendor_dir=$(awk -F '\t' '
        NF != 2 || $1 == "" || $2 == "" { bad=1 }
        {
            # GOROOT packages use vendor/... import paths, not module paths.
            # Match the complete import suffix before identifying its root.
            suffix="/" $1
            if (length($2) <= length(suffix) || substr($2, length($2)-length(suffix)+1) != suffix) next
            found=substr($2, 1, length($2)-length(suffix))
            if (substr(found, length(found)-6) != "/vendor") next
            if (root != "" && root != found) bad=1
            root=found
        }
        END { if (NR == 0 || bad || root == "") exit 1; print root }
    ' "$package_list") || { echo 'FAIL unable to derive vendor root from go list metadata' >&2; return 1; }
    actual_vendor_physical=$(CDPATH= cd -P -- "$actual_vendor_dir" && pwd -P) || { echo 'FAIL go list vendor directory is missing' >&2; return 1; }
    expected_vendor_physical=$(CDPATH= cd -P -- "$expected_vendor_dir_arg" && pwd -P) || { echo 'FAIL generated vendor directory is missing' >&2; return 1; }
    [ "$actual_vendor_physical" = "$expected_vendor_physical" ] || {
        echo 'FAIL go list vendor root differs from the generated native/vendor directory' >&2
        return 1
    }
    # Keep go list's spelling for the later reachable-package prefix checks.
    printf '%s\n' "$actual_vendor_dir"
}
filter_unreachable_vendor_go() {
    if [ "$#" -ne 2 ]; then
        echo 'FAIL expected generated vendor directory and reachable package list' >&2
        return 1
    fi
    if [ -z "$1" ] || [ -z "$2" ]; then
        echo 'FAIL expected generated vendor directory and reachable package list' >&2
        return 1
    fi
    vendor_dir=$1
    reachable_dirs=$2
    [ -s "$reachable_dirs" ] || { echo 'FAIL empty reachable Go package set' >&2; return 1; }
    find "$vendor_dir" -type f -name '*.go' -exec sh -eu -c '
        vendor_dir=$1
        reachable_dirs=$2
        shift 2
        while [ "$#" -gt 0 ]; do
            source=$1
            shift
            source_dir=$(dirname "$source")
            keep=0
            while IFS= read -r package_dir; do
                case "$package_dir" in
                    "$vendor_dir"/*) ;;
                    *) echo "FAIL Go package path is outside vendor directory" >&2; exit 1 ;;
                esac
                case "$source_dir/" in
                    "$package_dir/"*) keep=1; break ;;
                esac
            done < "$reachable_dirs"
            if [ "$keep" -eq 0 ]; then
                rm -f "$source" || { echo "FAIL unable to remove unreachable Go source" >&2; exit 1; }
            fi
        done
    ' sh "$vendor_dir" "$reachable_dirs" {} +
}
# END native-vendor unreachable Go source filter

vendor_dir=$(vendor_dir_from_go_list "$expected_vendor_dir" "$filter_dir/linux-amd64.tsv")
for target in linux-arm64 darwin-amd64 darwin-arm64; do
    candidate_vendor=$(vendor_dir_from_go_list "$expected_vendor_dir" "$filter_dir/$target.tsv")
    [ "$candidate_vendor" = "$vendor_dir" ] || { echo "FAIL inconsistent vendor metadata for $target" >&2; exit 1; }
done

for target in linux-amd64 linux-arm64 darwin-amd64 darwin-arm64; do
    cut -f 2 "$filter_dir/$target.tsv" > "$filter_dir/$target.dirs.raw"
    awk -F '\t' -v prefix="$vendor_dir/" 'substr($1, 1, length(prefix)) == prefix { print $1 }' "$filter_dir/$target.dirs.raw" >> "$filter_dir/reachable-dirs.raw"
    awk -F '\t' -v pkg="$native_dir/pkg/" -v intl="$native_dir/internal/" 'substr($1, 1, length(pkg)) == pkg || substr($1, 1, length(intl)) == intl { print $1 }' "$filter_dir/$target.dirs.raw" >> "$filter_dir/reachable-repo-dirs.raw"
done
[ -s "$filter_dir/reachable-dirs.raw" ] || { echo 'FAIL no vendored Go package roots found in FFI closure' >&2; exit 1; }
awk -F '\t' -v prefix="$vendor_dir/" '
    $1 == "keep" && index($2, prefix) == 1 { sub("/[^/]+$", "", $2); print $2 }
' "$filter_dir"/*.inputs >> "$filter_dir/reachable-dirs.raw"
sort -u "$filter_dir/reachable-dirs.raw" > "$filter_dir/reachable-dirs"

# Also prune unreachable repository pkg/ and internal/ Go sources (e.g.
# pkg/operator, pkg/managedsql) that cmd/rhiza-ffi never imports on any target.
awk -F '\t' -v pkg="$native_dir/pkg/" -v intl="$native_dir/internal/" '
    $1 == "keep" && (index($2, pkg) == 1 || index($2, intl) == 1) { sub("/[^/]+$", "", $2); print $2 }
' "$filter_dir"/*.inputs >> "$filter_dir/reachable-repo-dirs.raw"
if [ -s "$filter_dir/reachable-repo-dirs.raw" ]; then
    sort -u "$filter_dir/reachable-repo-dirs.raw" > "$filter_dir/reachable-repo-dirs"
    for repo_sub in "$native_dir/pkg" "$native_dir/internal"; do
        [ -d "$repo_sub" ] || continue
        find "$repo_sub" -type f -name '*.go' | while IFS= read -r src; do
            src_dir=$(dirname "$src")
            if ! grep -Fqx "$src_dir" "$filter_dir/reachable-repo-dirs"; then
                rm -f "$src"
            fi
        done
        find "$repo_sub" -depth -type d -empty -delete
    done
fi

filter_unreachable_vendor_go "$vendor_dir" "$filter_dir/reachable-dirs"

# Remove additional compiler-unread vendor metadata/assets (outside go:embed
# packages, preserving legal/license filenames).
find "$vendor_dir" -type f \( -name '*.sum' -o -name '*.yml' -o -name '*.yaml' -o -name '*.tmpl' -o -name '*.sh' -o -name '*.png' \) | while IFS= read -r src; do
    base=${src##*/}
    lower=$(printf '%s' "$base" | tr '[:upper:]' '[:lower:]')
    case "$lower" in
        *license*|*legal*|*notice*|*copying*|*copyright*) continue ;;
    esac
    dir=$(dirname "$src")
    keep=0
    while [ "$dir" != "$vendor_dir" ] && [ "$dir" != "." ]; do
        for go_source in "$dir"/*.go; do
            [ -f "$go_source" ] || continue
            if grep -q 'go:embed' "$go_source"; then
                keep=1
                break 2
            fi
        done
        parent=$(dirname "$dir")
        [ "$parent" = "$dir" ] && break
        dir=$parent
    done
    if [ "$keep" -eq 0 ]; then
        rm -f "$src"
    fi
done

# Strip non-directive, non-legal comments after the package clause in vendored
# Go sources using go/scanner so size stays well under the 10MB crates.io limit
# across future Go dependency updates without fragile per-file SHA-256 lists.
# Pre-package comments (legal headers, build tags), //go:* / //+build /
# //export / //line directives, legal/copyright comments, and any file
# importing "C" (cgo preamble) are always preserved verbatim.
cat > "$filter_dir/strip_vendor_comments.go" <<'GOSTRIP'
package main

import (
	"bytes"
	"fmt"
	"go/parser"
	"go/scanner"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

func keepComment(text string) bool {
	if strings.HasPrefix(text, "//go:") ||
		strings.HasPrefix(text, "//+build") ||
		strings.HasPrefix(text, "// +build") ||
		strings.HasPrefix(text, "//export ") ||
		strings.HasPrefix(text, "//line ") ||
		strings.HasPrefix(text, "/*line ") {
		return true
	}
	lower := strings.ToLower(text)
	return strings.Contains(lower, "copyright") ||
		strings.Contains(lower, "license") ||
		strings.Contains(lower, "spdx-")
}

func stripFile(path string) (int64, error) {
	src, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, path, src, parser.ImportsOnly)
	if err != nil {
		return 0, nil
	}
	for _, imp := range f.Imports {
		if imp.Path != nil && imp.Path.Value == `"C"` {
			return 0, nil
		}
	}
	pkgOffset := fset.Position(f.Package).Offset

	var s scanner.Scanner
	file := fset.AddFile(path, fset.Base(), len(src))
	s.Init(file, src, nil, scanner.ScanComments)

	type span struct {
		start, end int
		block      bool
	}
	var drop []span
	for {
		pos, tok, lit := s.Scan()
		if tok == token.EOF {
			break
		}
		if tok != token.COMMENT {
			continue
		}
		off := fset.Position(pos).Offset
		if off < pkgOffset || keepComment(lit) {
			continue
		}
		drop = append(drop, span{
			start: off,
			end:   off + len(lit),
			block: strings.HasPrefix(lit, "/*"),
		})
	}
	if len(drop) == 0 {
		return 0, nil
	}
	var out bytes.Buffer
	out.Grow(len(src))
	cur := 0
	for _, sp := range drop {
		if sp.start < cur {
			continue
		}
		out.Write(src[cur:sp.start])
		if sp.block {
			out.WriteByte(' ')
		}
		cur = sp.end
	}
	out.Write(src[cur:])
	saved := int64(len(src) - out.Len())
	if saved <= 0 {
		return 0, nil
	}
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return saved, os.WriteFile(path, out.Bytes(), info.Mode())
}

func loadSkipSet(path string) (map[string]bool, error) {
	skip := make(map[string]bool)
	if path == "" {
		return skip, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	for _, line := range strings.Split(string(data), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			skip[filepath.Clean(line)] = true
		}
	}
	return skip, nil
}

func main() {
	root := os.Args[1]
	skipPath := ""
	if len(os.Args) > 2 {
		skipPath = os.Args[2]
	}
	skip, err := loadSkipSet(skipPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "FAIL load embed skip list: %v\n", err)
		os.Exit(1)
	}
	var totalSaved int64
	var files int
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") {
			return err
		}
		if skip[filepath.Clean(path)] {
			return nil
		}
		n, err := stripFile(path)
		if err != nil {
			return err
		}
		if n > 0 {
			files++
			totalSaved += n
		}
		return nil
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "FAIL vendor comment strip: %v\n", err)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stderr, "stripped %d bytes of non-directive comments across %d vendor Go files\n", totalSaved, files)
}
GOSTRIP
: > "$filter_dir/embed-files.raw"
for target in linux-amd64 linux-arm64 darwin-amd64 darwin-arm64; do
    case "$target" in
        linux-amd64) target_os=linux; target_arch=amd64 ;;
        linux-arm64) target_os=linux; target_arch=arm64 ;;
        darwin-amd64) target_os=darwin; target_arch=amd64 ;;
        darwin-arm64) target_os=darwin; target_arch=arm64 ;;
    esac
    for tags in s3,gcs,azure s3,gcs,azure,purego s3,gcs,azure,noasm s3,gcs,azure,purego,noasm s3,gcs,azure,race; do
        (
            cd "$native_dir"
            CGO_ENABLED=1 GOOS="$target_os" GOARCH="$target_arch" GOWORK=off \
                go list -tags="$tags" -mod=vendor -deps -f '{{range .EmbedFiles}}{{$.Dir}}/{{.}}{{"\n"}}{{end}}' ./cmd/rhiza-ffi
        ) >> "$filter_dir/embed-files.raw"
    done
done
sort -u "$filter_dir/embed-files.raw" > "$filter_dir/embed-files"
(cd "$filter_dir" && GOWORK=off go run strip_vendor_comments.go "$vendor_dir" "$filter_dir/embed-files")

awk -F '\t' -v prefix="$vendor_dir/" '
    NF == 0 { next }
    NF != 2 || ($1 != "keep" && $1 != "omit") { bad=1; next }
    index($2, prefix) == 1 {
        if ($1 == "keep") keep[$2]=1
        else if ($2 ~ /\.go$/) omit[$2]=1
    }
    END {
        if (bad) exit 1
        for (file in omit) if (!(file in keep)) print file
    }
' "$filter_dir"/*.inputs > "$filter_dir/ignored"
while IFS= read -r source; do
    case "$source" in
        */../*) exit 1 ;;
        "$vendor_dir"/*.go) rm -f "$source" ;;
        *) exit 1 ;;
    esac
done < "$filter_dir/ignored"

# Re-list all four actual FFI target closures after filtering. Any import
# failure or package-set drift fails closed before the native tree is accepted.
for target in linux-amd64 linux-arm64 darwin-amd64 darwin-arm64; do
    case "$target" in
        linux-amd64) target_os=linux; target_arch=amd64 ;;
        linux-arm64) target_os=linux; target_arch=arm64 ;;
        darwin-amd64) target_os=darwin; target_arch=amd64 ;;
        darwin-arm64) target_os=darwin; target_arch=arm64 ;;
    esac
    package_list="$filter_dir/$target.after.tsv"
    vendor_inputs "$filter_dir/$target.after"
    (
        cd "$native_dir"
        CGO_ENABLED=1 GOOS="$target_os" GOARCH="$target_arch" GOWORK=off \
            go list -tags=s3,gcs,azure -mod=vendor -deps -f '{{printf "%s\t%s" .ImportPath .Dir}}' ./cmd/rhiza-ffi
    ) > "$package_list"
    awk -F '\t' 'NF != 2 || $1 == "" || $2 == "" { bad=1 } END { if (NR == 0 || bad) exit 1 }' "$package_list" || {
        echo "FAIL invalid post-filter Go package metadata for $target" >&2
        exit 1
    }
    cut -f 1 "$package_list" > "$filter_dir/$target.after.imports.raw"
    sort -u "$filter_dir/$target.after.imports.raw" > "$filter_dir/$target.after.imports"
    rm -f "$filter_dir/$target.after.imports.raw"
    if ! cmp -s "$filter_dir/$target.imports" "$filter_dir/$target.after.imports"; then
        echo "FAIL Go import set changed after vendor source filtering for $target" >&2
        exit 1
    fi
done

after=$(hash_files "$native_dir/go.mod" "$native_dir/go.sum")
if [ "$before" != "$after" ]; then
    echo "FAIL go.mod or go.sum changed while vendoring; run go mod tidy on the module and retry" >&2
    exit 1
fi
