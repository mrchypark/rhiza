# Partition snapshot pages

Use a dedicated endpoint for paged readers. Both sides must opt in; neither
request parameters nor client headers can raise the server's budget. The
existing unframed endpoint retains its 16 MiB cap.

Server setup inside a function returning an error, with a managed SQL host
`h`, an application-owned HTTPS mux, and a per-source secret:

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

Reader setup, using the same limits and secret:

```go
source, err := partition.RemoteSource("https://reader-source.example/partition", token)
if err != nil { return err }
learner, err := partition.NewLearner("a", "grants", source)
if err != nil { return err }
defer learner.Close()
if err := learner.Sync(partition.WithLimits(ctx, limits)); err != nil { return err }
// Use the learner here. Pass the same context option on every refresh.
```

A page is a transport frame, not SQL LIMIT/OFFSET. One source snapshot, one
slot and one HTTP response cover the whole result. Authentication covers
the request nonce, base and final digests, page position, flags and bytes.
Missing, modified, reordered or trailing pages fail the refresh; no partial
view is installed. The server and reader still materialize complete images;
allow memory for the previous image, the next image and decoding scratch.

- Zero limits default to 1,000,000 rows, 16 MiB total, 4096 rows and up to
  16 MiB per page. Maximum total is 64 MiB, maximum page 16 MiB. The
  1,000,000-cell ceiling and SQL engine limits apply independently.
- Byte limits count canonical uncompressed snapshot bytes including metadata
  and cell framing, not just SQL values. Allow headroom. A single row and the
  schema header must each fit a page. Rows are never split.
- Pages can use adaptive S2 and row-copy deltas referencing the previous
  exact image, even for images larger than 16 MiB. A missing base, more than
  65,536 base rows, or no size benefit falls back to full pages.
- The same context option works with FeedHandler and RemoteFeedSource.
  Paged feeds use image deltas rather than the operation journal and may
  reuse a trusted cached snapshot or return authenticated 304 responses.
  Use separate endpoints for framed and unframed readers.
