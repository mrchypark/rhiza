#!/usr/bin/env bash
set -euo pipefail

[[ $# -le 1 ]] || { echo "usage: $0 [REFERENCE]" >&2; exit 2; }
repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
reference=${1:-$repo_root/benchmarks/hiqlite-reference.json}
evidence=$repo_root/benchmarks/results/2026-12-02-hiqlite-v0.17.0/evidence

[[ -f $reference && -r $reference ]] || { echo "unreadable reference: $reference" >&2; exit 1; }
[[ -d $evidence && -r $evidence ]] || { echo "unreadable evidence directory: $evidence" >&2; exit 1; }
[[ $(sha256sum "$repo_root/benchmarks/hiqlite-one-peer.patch" | cut -d' ' -f1) == 2eadf29b8f0b18dc0a3f93b6794a86b9cb097b822fc5315e2661479729083491 ]] || exit 1
jq -e '
  .version == "v0.17.0" and
  .commit == "c2dcfb5211abb7fdd499d9a811772f89a83f8281" and
  .patch_sha256 == "2eadf29b8f0b18dc0a3f93b6794a86b9cb097b822fc5315e2661479729083491" and
  .source_run == "https://github.com/mrchypark/rhiza/actions/runs/46886159413" and
  .source_head_sha == "564c92d009cd6f8e216e9f912bff96ce16fe666e" and
  .runner_image == "ubuntu24-20261122.23.1" and
  .rust_version == "rustc 1.97.1 (8bab26f4f 2026-07-14)"
' "$reference" >/dev/null || exit 1
bash "$repo_root/benchmarks/verify-hiqlite-reference-artifact.sh" "$reference" "$evidence"
