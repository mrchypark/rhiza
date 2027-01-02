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
direct or managed multi-voter cluster, empty data directories, a fresh prefix
and conditional writes. For direct clusters, set both
`RHIZA_OBJSTORE_ARCHIVE_COMPRESSION=true` and
`RHIZA_OBJSTORE_ARCHIVE_INLINE=true` on every voter before first start and keep
them on restart (managed clusters set `Storage.objstore_archive_compression` and
`Storage.objstore_archive_inline` in `runtime.json`). Mixed settings can leave
registration pending; do not switch formats or roll back to older readers.
Direct reconfiguration and consensus learner admission/promotion require
matching inline settings on every voter and learner. Local, single-voter, and
standalone prepared startup remain unsupported (managed HA startup and operator
guarded generation seal/fork support `inline-s2-v1`). Read-only OpenLearner and
OpenReadReplica readers consume inline-s2-v1 archives with a matching decoder
without publishing archives or checkpoints. Automatic archive GC is unavailable
in this HA configuration; do not budget for reclamation based on these storage
figures.

## Follow-up: replay bounds and S3 connection reuse

The replay bound changes Rhiza's default behavior. The gateway experiment
changes only the local S3 gateway setting, not product or CI defaults.

### Bound WAL reads to the requested prefix

[Run 49733837930](https://github.com/mrchypark/rhiza/actions/runs/49733837930)
compared `a5a8ab0d` (A) with `1ca3918b` (B) at 128 clients, 8,192 writes
per trial. Each durability mode ran ABBA BAAB ABBA. Pair adjacent trials
and compute the median of six B/A changes. CPU is sampled CPU time summed
across the three voters during writes, not gateway CPU.

| Mode | Median writes/s A → B | Paired change | Median CPU seconds A → B | Paired change |
|---|---:|---:|---:|---:|
| Async | 9,973 → 9,900 | +0.11% | 1.880 → 1.950 | +4.86% |
| BeforeAck | 5,507 → 5,519 | −0.84% | 2.705 → 2.740 | +4.62% |

B won three of six throughput pairs in each mode. CPU increased in four
of six pairs in each mode. All 24 trials passed SQL verification and reached
the reported archive tip required by the receipts. This was not a restore
test.

Keep the bound for correctness, not speed. Previously, applying through
slot 257 could read and fail on a corrupt cold WAL entry at slot 258 before
discarding the unrequested suffix. Limiting the load itself lets replay
finish through 257 and still surfaces the corruption when 258 is requested.

### VersityGW keep-alive

The loopback S3 fixture used VersityGW image digest
`sha256:30292fc2eeacc67a36993b01f7a7a5e3361a19cced0e80c1d71cfa2a4b0a2499`.
VersityGW disables HTTP keep-alive by default. To opt in, pass the
[global option](https://github.com/versity/versitygw/wiki/Global-Options)
before the backend name, keeping the same credentials and data directory:

```sh
versitygw --keep-alive --port :9000 --health /_/health posix /data
```

On `1ca3918b`, the S3 transport diagnostics counted reused connections
among successful connection acquisitions across all three voters during
2,000 writes. With the [default gateway](https://github.com/mrchypark/rhiza/actions/runs/49734584783),
every observed response indicated close and no idle pool overflow occurred.
With [keep-alive enabled](https://github.com/mrchypark/rhiza/actions/runs/49736415518),
reuse rose from 0/4,513 to 4,558/4,566 for BeforeAck and from 0/307 to
516/518 for Async. These instrumented runs diagnose connection churn, not
throughput.

[Run 49736422101](https://github.com/mrchypark/rhiza/actions/runs/49736422101)
used identical uninstrumented Rhiza binaries at `520d0fef`, 1,024 writes
per trial and the same six-pair method. A used the default gateway; B added
only `--keep-alive`.

| Mode | Clients | Paired writes/s change | Other paired changes during writes |
|---|---:|---:|---|
| BeforeAck | 1 | +27.9% | p99 −21.5%, voter CPU −22.3% |
| BeforeAck | 16 | +5.6% | p99 −10.5%, object HTTP requests +33.5% |
| Async | 1 | +2.3% | |
| Async | 16 | +1.2% | |

For BeforeAck at 16 clients, total object HTTP requests including verification
and archive drain rose 23.4%, versus 33.5% during writes alone. Excluding the
initial `CREATE TABLE` slot, the median trial-average batch size fell from
13.34 to 9.85 writes per slot, while median workload HTTP requests per slot
fell from 9.08 to 8.86. The counters recorded no SDK retries or HTTP failures.
The measurements show more slots, not why the batches were smaller.
These are gateway configuration results, not an engine speedup or a
prediction for production S3.

## SQL: one versus 16 rows per receipt

[Run 49741645295](https://github.com/mrchypark/rhiza/actions/runs/49741645295)
used the same `a84a7c3f` server build, three voters, default S3 settings and
one client in A–B–B–A order. Each trial inserted 8,192 rows: A sent 8,192
single-row requests; B sent 512 requests with 16 rows each. Verification
checked the full ID set and replayed every request against its original
receipt outside the measured workload.

| Mode | Rows/s (A → B) | Request p99 (ms) | Workload object HTTP requests/row | Sampled voter CPU (ms/row) |
|---|---:|---:|---:|---:|
| BeforeAck | 149 → 2,260 | 15.92 → 12.54 | 8.982 → 0.565 | 6.379 → 0.446 |
| Async | 425 → 6,387 | 4.61 → 4.42 | 0.443 → 0.034 | 4.124 → 0.277 |

The existing `Execute` API accepts a single multi-row statement (two rows shown):

```sql
INSERT INTO benchmark_writes(id) VALUES (0), (1);
```

All rows in that request commit or roll back together and share one request
ID and receipt. The gain is in rows per second, not independent writes per
second or a faster server build.

The same run used Graph `UNWIND range(0,15) AS i CREATE (:BenchmarkNode {id: i})`
with disjoint ranges for each request and the same replay checks.

| Mode | Nodes/s (A → B) | Request p99 (ms) | Workload object HTTP requests/node | Sampled voter CPU (ms/node) |
|---|---:|---:|---:|---:|
| BeforeAck | 72 → 1,164 | 22.76 → 21.65 | 9.584 → 0.596 | 17.641 → 1.081 |
| Async | 170 → 2,436 | 11.38 → 11.75 | 1.035 → 0.078 | 9.694 → 0.676 |

Across the four conditions, the mean sampled three-voter workload RSS peak
was 261–294 MiB for A and 189–195 MiB for B. These are short trials with
different receipt counts, not steady-state memory bounds. Request latency
excludes any time an application spends waiting to fill a group.

## Diagnostic limits

[BeforeAck run 49744267777](https://github.com/mrchypark/rhiza/actions/runs/49744267777)
observed 1,560 attempts before the archive HEAD conditional write, 308 with
an external tail. Only two saw the requested target grow beyond the publication
cut between starting the final block upload and preparing the HEAD write:
2/1,303 at 16 clients and 0/257 at 128. At most two additional slots could
have joined in that window. The diagnostic did not test whether they fit
inline or would have saved a publication.

[Read profiles 49743014421](https://github.com/mrchypark/rhiza/actions/runs/49743014421)
attributed 74–79% of sampled CPU to the LatticeDB query path for unindexed
Graph reads and 22.6–26.9% to snapshot setup on the ingress voter for local
SQL reads at eight clients. These are cumulative shares from separate
profiles, not additive costs or predicted speedups.

Object-store HEAD requests during reads include background archive refreshes,
not necessarily calls made by the reads themselves. The benchmark used a
100 ms sync interval versus the one-minute default. Publishing less often
to reduce polling costs can delay catch-up and leave more acknowledged Async
writes unpublished. It does not remove the foreground BeforeAck barrier.

## Default-setting CI comparison

Changes below compare candidate `31099226` (B) with baseline `9b2f358b` (A).
The [ABBA write run](https://github.com/mrchypark/rhiza/actions/runs/49747797017)
reported zero errors across 48 samples of 1,024 operations each. At 16 clients,
throughput rose for SQL (+14% BeforeAck, +4% Async), KV (+14%, +22%) and
Graph (+31%, +51%). KV BeforeAck workload HTTP requests rose 3% at 16 clients.
With one client, SQL BeforeAck throughput fell 1.8% and p99 latency rose 7.9%.

The [SQL follow-up](https://github.com/mrchypark/rhiza/actions/runs/49749085964)
reversed that single-client BeforeAck result. These are median paired changes
across six pairs (ABBA, BAAB, ABBA), not changes in pooled samples.

| Durability | Clients | Throughput | p99 latency | Workload HTTP requests |
| --- | ---: | ---: | ---: | ---: |
| BeforeAck | 1 | +7.32% | −14.65% | −15.39% |
| BeforeAck | 16 | +18.85% | −19.44% | −21.77% |
| Async | 1 | −1.63% | −0.30% | −12.09% |
| Async | 16 | +2.87% | +3.72% | −7.29% |

The [ABBA read run](https://github.com/mrchypark/rhiza/actions/runs/49747797229)
repeated ID 42. SQL throughput rose 3–7% for local reads and 9–31% for strong
reads. KV gains were 52–69% and 29–87%, respectively. Unindexed Graph reads
changed by −1% to +1%. These short runs do not establish performance for
diverse keys or sustained production traffic. The SQL follow-up did not
replicate the KV or Graph comparisons.

## KV writes at default settings: 9b2f358b → c56fdad8

[Run 49758770154](https://github.com/mrchypark/rhiza/actions/runs/49758770154)
compared `9b2f358b` (A) with `c56fdad8` (B) in ABBA, BAAB, ABBA order for
each condition. Each sample issued 1,024 writes. No errors were reported.
Each cell is the median of six adjacent paired percentage changes (B vs A).

| Durability | Clients | Throughput | p99 latency | Workload HTTP requests | Sampled CPU | Sampled peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| BeforeAck | 1 | +4.9% | −10.8% | −9.4% | −8.3% | −0.6% |
| BeforeAck | 16 | +24.4% | −17.0% | −14.9% | −27.5% | −2.2% |
| Async | 1 | +5.2% | −3.2% | −14.3% | −2.9% | 0.0% |
| Async | 16 | +51.7% | −25.9% | −38.0% | −44.0% | −2.0% |

At 16 clients, each revision handled 6,144 writes per durability mode across
six trials. Summing distinct receipt slots **within each sample** gave
552 → 518 for BeforeAck and 735 → 590 for Async. Slots with at least 16
writes increased from 230 to 254 and from 116 to 212, respectively. These
counts do not establish what caused the throughput gains. Neither mode
reached 5× throughput.

The separate [withdrawn experiment](https://github.com/mrchypark/rhiza/actions/runs/49757389547)
at `cb879211` showed −0.1% throughput and +3.2% workload HTTP requests for
BeforeAck at 16 clients. Its samples are not included above.

## Isolated KV write and strong read experiments

[KV fingerprint reuse](https://github.com/mrchypark/rhiza/actions/runs/49760356015)
was the only change from `5588cddd` (A) to `fe8f4c7b` (B). Each sample
issued 1,024 writes with zero errors. Cells show the median of six adjacent
paired percentage changes (B vs A; ABBA, BAAB, ABBA).

| Durability | Clients | Throughput | p99 latency | Workload HTTP requests | Sampled CPU | Sampled peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| BeforeAck | 1 | 0.0% | +3.3% | −0.1% | −0.4% | +0.4% |
| BeforeAck | 16 | +1.7% | −5.9% | +5.2% | +6.1% | +0.6% |
| Async | 1 | +0.4% | −4.6% | −1.6% | +0.2% | +0.2% |
| Async | 16 | −0.7% | +5.3% | −11.6% | −6.3% | −0.2% |

[Fresh ReadIndex coalescing](https://github.com/mrchypark/rhiza/actions/runs/49757389366)
compared `cb879211` (A) with `088524b4` (B) in ABBA order. Each phase
read ID 42 10,000 times with zero errors. Cells show percentage changes
between B and A means for strong reads with eight clients.

| Profile | Durability | Throughput | p99 latency | Sampled CPU |
| --- | --- | ---: | ---: | ---: |
| SQL | BeforeAck | −1.1% | −13.4% | −6.0% |
| SQL | Async | +1.2% | −12.1% | −4.2% |
| KV | BeforeAck | +0.6% | −1.1% | −5.3% |
| KV | Async | +1.2% | −6.0% | +2.8% |
| Graph | BeforeAck | +1.0% | −0.9% | −1.1% |
| Graph | Async | −1.4% | −0.9% | +2.3% |

SQL read p99 fell in both modes, but neither experiment showed a general
throughput gain.

## Larger KV values and variable-key reads

Both runs used a 100 ms background sync interval, not the one-minute
default. All samples quoted below reported zero errors. The comparisons
do not establish what caused the differences.

[16 KiB KV writes](https://github.com/mrchypark/rhiza/actions/runs/49762290241)
compared `5588cddd` (A) with `fe8f4c7b` (B) using SHAKE256 values derived
from each ID. Each condition ran 12 samples of 512 writes in ABBA, BAAB,
ABBA order. Cells show the median of six adjacent paired changes (B vs A).

| Durability | Clients | Throughput | p99 latency | Workload HTTP requests | Sampled CPU | Sampled peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| BeforeAck | 1 | +1.2% | −2.7% | −0.2% | −1.4% | +0.3% |
| BeforeAck | 16 | +6.2% | −10.1% | −11.5% | −3.2% | −1.2% |
| Async | 1 | +0.1% | +16.4% | −7.9% | −0.2% | +0.4% |
| Async | 16 | +4.7% | −5.5% | −8.4% | −2.4% | +0.2% |

[Variable-key reads](https://github.com/mrchypark/rhiza/actions/runs/49759752771)
compared `9b2f358b` (A) with `c56fdad8` (B) in ABBA order. Each phase
cycled through 2,000 IDs five times. Only KV and SQL strong reads with
eight clients are shown. Each revision's mean uses two samples; percentages
compare B's mean with A's.

| Profile | Durability | Reads/s (A → B) | p99 latency | Sampled CPU | Sampled peak RSS |
| --- | --- | ---: | ---: | ---: | ---: |
| KV | BeforeAck | 9,009 → 16,612 | −39.4% | −58.3% | −0.8% |
| KV | Async | 9,052 → 17,209 | −37.5% | −61.0% | −1.1% |
| SQL | BeforeAck | 4,688 → 6,533 | −25.5% | −40.0% | −1.3% |
| SQL | Async | 4,819 → 6,472 | −21.0% | −37.0% | +0.1% |
