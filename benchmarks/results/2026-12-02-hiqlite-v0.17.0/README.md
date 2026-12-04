# Hiqlite v0.17.0 reference refresh

The [CI measurement](https://github.com/mrchypark/rhiza/actions/runs/46886159413)
used Hiqlite commit `c2dcfb5211abb7fdd499d9a811772f89a83f8281`, Rust 1.97.1,
`ubuntu24-20261122.23.1`, 100,000 SQL inserts and concurrency 16 in each of
the five scenarios. The source workflow commit was
`564c92d009cd6f8e216e9f912bff96ce16fe666e`.

The original [reference JSON](hiqlite-reference.json) and byte-identical
[compressed logs and environment](evidence/) are preserved from the CI
artifact. The active reference is a copy in
[`benchmarks/hiqlite-reference.json`](../../hiqlite-reference.json).
Run `bash benchmarks/verify-hiqlite-reference.sh` to validate pinned
provenance, patch and evidence digests, and throughput parsed from logs.

The stopped-peer scenarios measure steady state after election, not the
interruption during failure. These results are diagnostic references, not a
direct Rhiza speed ratio or a live-cloud qualification. The preceding v0.16.0
evidence and reference JSON remain in their existing result directory.
