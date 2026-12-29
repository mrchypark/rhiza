# Partition snapshot pages

A learner cannot bootstrap a partition larger than the unframed 16 MiB
limit. Paged replication lets it install a larger image from one consistent
read, even while the voter accepts writes. A failed refresh must never
expose a partial image.

## Server

Use a dedicated HTTPS endpoint for paged readers. Both sides must opt in.
Only trusted server configuration can raise the source and transport budgets.

The example sets per-request limits, not a process-wide memory budget.
Use server middleware to cap concurrent exports based on peak memory per
export. Reject excess work with HTTP 503 before fetching rows. Set a finite
HTTP server `WriteTimeout` that covers query and transfer time. Client
deadlines do not replace these controls.

Budget separately for idle state. Each snapshot handler can retain its last
full image and row offsets for deltas. Cap the number of resident endpoints
and include feed caches and reader baselines before sizing concurrency.

Server setup inside a function returning an error, with a managed SQL host
`h`, an application-owned HTTPS mux, and a per-source secret. Use a trusted
rowid table with an accessible SQLite `rowid` and a TEXT `partition_id`.
The source filters by partition and orders by rowid; do not use a
`WITHOUT ROWID` table or shadow the rowid with an application column.

```go
limits := partition.Limits{
    MaxRows: 50000, MaxBytes: 32 << 20,
    PageRows: 1000, PageBytes: 4 << 20,
}
source, err := partition.ManagedSourceWithLimits(h, "a", "grants", limits.MaxRows, limits.MaxBytes)
if err != nil { return err }
handler := partition.SnapshotHandler(token, source)
mux.HandleFunc("/partition", func(w http.ResponseWriter, r *http.Request) {
    handler.ServeHTTP(w, r.WithContext(partition.WithLimits(r.Context(), limits)))
})
```

## Reader

Use the same limits and secret:

```go
source, err := partition.RemoteSource("https://reader-source.example/partition", token)
if err != nil { return err }
learner, err := partition.NewLearner("a", "grants", source)
if err != nil { return err }
defer learner.Close()
if err := learner.Sync(partition.WithLimits(ctx, limits)); err != nil { return err }
// Use the learner here. Pass the same context option on every refresh.
```

## Refresh and recovery

One linearizable managed SQL read supplies all pages at one applied slot
in one HTTP response. The server checks the nonce (1–64 bytes) and optional
base digest (64 hex digits) before reading. Each page authenticates the
nonce, base and final digests, position, flags and payload. The reader checks
the reconstructed image digest and row boundaries before installation.

The learner serializes refreshes. For SQL tables it prepares the new SQLite
database and indexes before swapping views. For `native_kv`, SQLite
materialization is lazy. Refresh and index changes share an installation lock.
A refresh retires only the view current under that lock, even if an index
change replaced the original view during preparation.
`SetIndexes` can block SQL reads while rebuilding SQLite. If indexes change
during SQL preparation, the refresh can fail; retry the whole refresh after
the index change completes.

Missing, modified, reordered or trailing pages and pre-installation build
failures leave the previous view visible. Without a prior view the learner
remains unready. Retry the entire refresh, not one page. For `native_kv`,
verify SQL access separately if needed: a failed lazy SQL build after
publication does not roll back the native view.

`RemoteSource` has a 10-second HTTP deadline. `RemoteFeedSource` adds
the requested wait (capped at 30 seconds). A shorter caller deadline wins.
Include source work and actual wire bytes: 64 MiB in 10 seconds needs at
least 6.4 MiB/s before overhead. Bound retries with backoff; on repeated
timeouts stop and reduce the partition size or improve throughput.
Smaller frames do not reset the deadline.

Pages may use adaptive S2 compression and row-copy deltas against an exact
base image. A missing base, more than 65,536 base rows or no size benefit
causes a fallback to full pages. Size comparison precedes S2 compression;
a delta need not be smaller on the wire than a compressed full page.

With the same context option, `FeedHandler` and `RemoteFeedSource` use image
deltas rather than the operation journal. A feed may reuse a trusted cached
snapshot. A 304 authenticates the nonce and slot, **not** the image digest.
The reader requires its private baseline at that slot and decodes a copy.
Use a stable source scope and secret; do not share a feed across sources
that can serve different images at the same slot.

## Independent limits

- **SQL export:** `ManagedSourceWithLimits` requires positive row and byte
  limits (at most 1,000,000 rows and 64 MiB). Both SQL result accounting
  and the encoded SQL result must fit the byte budget. The 1 MiB cell
  limit still applies. Excess results fail rather than truncate.
- **Transport:** Zero fields in `WithLimits` default to 1,000,000 rows and
  16 MiB total, and 4,096 rows and 16 MiB per page, capped by the respective
  totals for page defaults. Maximums are 1,000,000 rows, 64 MiB total and
  16 MiB per page. The image must have 1–999 columns and at most 1,000,000
  cells. Count uncompressed binary bytes including metadata and cell framing,
  not SQL result bytes.
  The schema header and each individual row must each fit a page.
  Each frame adds a 69-byte header outside the image budget and requires
  authentication. Avoid tiny pages: a million frames add about 66 MiB.
- **Installation:** SQLite's 8 MiB length limit applies to values and encoded
  rows. A valid transfer can still fail to install. Budget for both complete
  images, old and new in-memory databases, indexes and decoding buffers.
  Avoid concurrent index rebuilds or allow a third database with indexes
  when a refresh and `SetIndexes` overlap. These are working-set estimates,
  not a memory cap; measure peak usage for your own workload.

## Alternatives

Independent SQL `LIMIT/OFFSET` reads can skip or duplicate rows when writes
change the result between queries. Raising the unframed cap alone would
keep the whole response as one authentication unit. Framing one snapshot
allows early rejection of corrupt pages without a server-side cursor, at
the cost of retaining the full image and restarting interrupted transfers.
