# Graph property index: three-voter point lookups

For ordinary `cmd/rhiza` voters, declare the index explicitly on every voter
before startup, including replacements:

```sh
export RHIZA_LOCAL_GRAPH_NODE_PROPERTY_INDEXES='[{"label":"BenchmarkNode","property":"id"}]'
```

The Go equivalent is `Config.LocalGraphNodePropertyIndexes`. The index is
node-local derived state, not a replicated uniqueness constraint. Duplicate
IDs can return multiple matches. Use the same declarations on all voters:
index maintenance can affect mutation work budgets. Unsetting the variable
does not drop an existing index. This comparison used fresh clusters.

## Method

[CI run 49726560255](https://github.com/mrchypark/rhiza/actions/runs/49726560255)
(2026-12-16), [artifact 16966463125](https://github.com/mrchypark/rhiza/actions/runs/49726560255/artifacts/16966463125):
one server binary at `c46a0310`, driver `1a2d570f`, Linux amd64, Go 1.27.5,
`GOMAXPROCS=2`. Three healthy HTTP/QUIC voters used a loopback VersityGW
S3 bucket, 100 ms sync interval and checkpoint interval 0. Each durability
mode ran A–B–B–A. The eight `graph-index.tsv` files confirm A (unset) and
B (declared) on all three voters, as specified in `environment.txt`.

Four clients wrote 2,000 nodes. Each trial verified distinct IDs 0–1999
and waited for the reported archive tip to cover the last receipt. Each
read phase then verified 10,000 requests to n1 for
`MATCH (n:BenchmarkNode {id: 42}) RETURN n.id`, in table order. All requests
succeeded. This measures a repeated hit, not misses, scans, duplicate IDs,
failover or restore.

## Results

Each cell is **unset / declared**, the arithmetic mean of two trials per
configuration from `summary.json`. The p99 is the mean of trial p99s, not a
pooled percentile. CPU is sampled voter CPU time per phase. RSS is the peak
sampled sum across voters (sequential samples, roughly 100 ms apart). HTTP
counts all voter object-store requests during the phase, excluding drain.

| Durability | Phase | Ops/s | p99 ms | CPU s | RSS MiB | HTTP |
|---|---|---:|---:|---:|---:|---:|
| Async | Write c4 | 726.8 / 738.5 | 8.370 / 8.237 | 3.830 / 4.020 | 187.7 / 191.5 | 527.5 / 525.5 |
| Async | Local c1 | 363.2 / 7871.0 | 4.467 / 0.310 | 32.865 / 1.105 | 193.1 / 192.7 | 829.5 / 41.5 |
| Async | Local c8 | 344.1 / 30344.6 | 43.952 / 1.256 | 46.205 / 0.480 | 201.9 / 194.5 | 874.0 / 14.5 |
| Async | Linearizable c1 | 339.0 / 2941.3 | 4.646 / 0.642 | 36.755 / 4.490 | 195.0 / 194.2 | 887.0 / 103.0 |
| Async | Linearizable c8 | 337.7 / 13635.2 | 45.748 / 1.879 | 49.245 / 1.510 | 204.0 / 195.6 | 892.5 / 26.5 |
| BeforeAck | Write c4 | 483.3 / 470.9 | 11.842 / 12.178 | 5.105 / 5.295 | 188.9 / 191.9 | 4557.5 / 4572.0 |
| BeforeAck | Local c1 | 371.0 / 8111.2 | 4.262 / 0.281 | 31.840 / 1.050 | 193.8 / 192.9 | 811.5 / 39.5 |
| BeforeAck | Local c8 | 354.4 / 32617.8 | 43.021 / 1.201 | 44.010 / 0.480 | 203.2 / 193.7 | 847.5 / 13.0 |
| BeforeAck | Linearizable c1 | 345.7 / 3032.7 | 4.394 / 0.546 | 35.680 / 4.445 | 195.3 / 193.7 | 870.0 / 101.5 |
| BeforeAck | Linearizable c8 | 348.0 / 14546.3 | 44.418 / 1.631 | 47.110 / 1.365 | 204.1 / 195.1 | 865.5 / 22.5 |

BeforeAck write throughput fell 2.6% and p99 rose 2.8%. Async write
throughput rose 1.6%, but the two unset trials ranged from 701 to 753 ops/s.
Both modes used more write CPU and peak RSS with the index. Two trials per
setting do not establish a general write speedup or regression size.

All read-phase object requests were HEADs. The counts are consistent with
background polling at roughly 30 requests/s across three voters. Faster
reads shortened the polling window; the lower totals do not show that the
index removed object requests from the query path.
