# Three-voter HA throughput: interim comparison with v0.39.2

Both CI runs compared A (v0.39.2, `9b2f358b`) with B (`a4dcece3`) on
three healthy direct HTTP/QUIC voters using VersityGW for S3. The CI-only
harness was [feature/ha392-eval at bec47da5](https://github.com/mrchypark/rhiza/tree/bec47da564fdb4de40d06a6bf64caf5a081f1547),
not either server revision. Each condition ran A–B–B–A; figures compare
the two-sample means per side. Later server commits are **not** included.

## Writes

[Run 49729911496](https://github.com/mrchypark/rhiza/actions/runs/49729911496)
(`performance.yml`): 1,024 requests per sample at concurrency 1 and 16.
Only B enabled both archive compression and inline tails. This compares
configurations as well as code, not default-to-default performance or the
effect of either option alone.

| Workload, 16 clients | BeforeAck requests/s (A → B) | Async requests/s (A → B) |
| --- | ---: | ---: |
| SQL | 813 → 1,045 | 1,745 → 1,938 |
| KV | 775 → 1,033 | 2,747 → 3,348 |
| Graph | 930 → 1,412 | 1,173 → 1,737 |

Across all 12 conditions, stored archive block + HEAD bytes fell 75–82.5%
and total object-store HTTP request counts fell 10.6–61%. With one client
and BeforeAck, combined bytes sent and received fell only 3.1–7.8%.
Single-client Graph Async throughput fell 0.5%.

## Point reads

[Run 49729934395](https://github.com/mrchypark/rhiza/actions/runs/49729934395)
(`ha-rss-performance.yml`, `read_matrix`): default archive settings on both
sides. After 2,000 writes and drain, each phase read existing ID 42
10,000 times, local then linearizable, at concurrency 1 and 8.

- SQL at 8 clients: linearizable throughput rose 26.6% under Async and
  30.2% under BeforeAck. Local throughput fell 0.6% and 2.2%, respectively,
  while local p99 latency rose 7% and 11.7%.
- KV throughput rose 53–78% locally and 29–83% for linearizable reads.
- Graph throughput without a declared property index changed by −1.5% to
  +1.6%. The [index comparison](graph-index-performance.md) is a separate run.

## Separate follow-up comparisons

These deltas use different baselines and are not part of the tables above.

- [KV writes, run 49730908117](https://github.com/mrchypark/rhiza/actions/runs/49730908117)
  (`a4dcece3` → `0ba98ec4`, prepared KV receipt lookup): medians of six
  samples per side. At 16 clients, throughput rose 9.6% under BeforeAck
  and 14.7% under Async. At one client, BeforeAck throughput fell 2.0%
  and p99 latency rose 2.5%; Async throughput rose 2.9%.
- [SQL reads, run 49732124915](https://github.com/mrchypark/rhiza/actions/runs/49732124915)
  (`0ba98ec4` → `a5a8ab0d`, skipping the JSON size pass for small results):
  at eight clients, local throughput fell 5.1% under Async and 5.0% under
  BeforeAck, while p99 latency rose 13.1% and 3.9%, respectively.
  Linearizable throughput changed by +2.9% and −0.5%, respectively.
  We rejected the shortcut because local reads regressed under both
  durability modes without a consistent linearizable throughput gain.

## Limits

These short runs did not reach 5× throughput. CPU and RSS are sampled,
not continuous peak measurements. The runs do not establish steady-state
storage growth, fault behavior or production cloud performance.

[Inline tails](../README.md#optional-inline-ha-archive-tail) require a new
direct fixed multi-voter cluster, empty data directories, a fresh prefix
and conditional writes. Set both `RHIZA_OBJSTORE_ARCHIVE_COMPRESSION=true`
and `RHIZA_OBJSTORE_ARCHIVE_INLINE=true` on every voter before first start
and keep them on restart. Mixed settings can leave registration pending;
do not switch formats or roll back to older readers. Local, single-voter,
managed, learner and reconfiguration paths are unsupported. Automatic
archive GC is unavailable in this direct HA configuration; do not budget
for reclamation based on these storage figures.
