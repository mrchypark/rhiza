# Experimental managed SQL QueryBatch

Still experimental in v0.48.7: build the Go client and private reference host from
the same release. The SQL-scoped `POST /v1/sql/query-batch` route requires an explicitly
guarded `BeforeAck` host. Use trusted application SQL, not caller-supplied SQL.
Requests and successful responses use only
`application/vnd.rhiza.sql-batch.v1+binary`; there is no JSON fallback.
The bearer authorizes the route, not access to individual rows.

## One authorization decision, one call

Use `github.com/mrchypark/rhiza/client` and `github.com/mrchypark/rhiza/pkg/network`.
In a function returning `([]network.QueryResponse, error)`, take a nonempty
`ids []int64` and derive `tenant` and `subject` from authenticated context.
Here the complete policy is an active document in this tenant with an active
read grant for this subject. Apply the full predicate to **each** chunk:

~~~go
c, err := client.NewManagedBearer([]string{endpoint}, token, nil, 10*time.Second)
if err != nil {
    return nil, err
}
defer c.Close()

const sql = "SELECT d.id, d.title FROM documents d " +
    "WHERE d.tenant = ? AND d.active = 1 " +
    "AND d.id IN (SELECT value FROM json_each(?)) " +
    "AND EXISTS (SELECT 1 FROM grants g WHERE g.tenant = d.tenant " +
    "AND g.doc_id = d.id AND g.subject = ? AND g.active = 1 AND g.action = 'read')"
var queries []network.QueryRequest
for chunk := range slices.Chunk(ids, 90) {
    data, err := json.Marshal(chunk)
    if err != nil {
        return nil, err
    }
    queries = append(queries, network.QueryRequest{
        SQL: sql, Args: []any{tenant, string(data), subject},
        Consistency: "linearizable",
    })
}
return c.QueryBatch(ctx, queries)
~~~

For 1,250 IDs this produces 14 statements in one call. Each JSON array binds
as **one text argument**, not 90 placeholders. A successful query can return a
subset: if all IDs must be authorized, require exact coverage of the requested
IDs before allowing anything. The client automatically
shares equal typed values across statements (including tenant and subject):
each query references entries in a shared binary dictionary. JSON here is
SQL text input for `json_each`, not the HTTP format.
Text and blobs remain distinct, as do integers and floats. Each reference
still counts toward argument and expanded input limits.

## Independent limits

- 1–64 read-only statements; 256 KiB SQL total; 999 arguments per statement,
  16,384 occurrences total.
- 1 MiB per cell; 2 MiB total distinct text/blob payload; 16 MiB expanded
  argument payload counting repeats.
- 3 MiB per request and 17 MiB per successful response, including binary
  framing. These HTTP limits do not raise the logical input or result limits.
- Shared result budget: 10,000 rows and 16 MiB including accounting overhead.
  The materializer has a 2-second timeout, not an end-to-end latency guarantee.

For the 1,250-check typed fixture (2 MiB of distinct text/blob input),
`TestExperimentalBatchRequestWireSize` measured 2,991,618 bytes with the
previous JSON dictionary and 2,161,450 bytes with binary framing. These are
request body sizes only, not latency measurements or a guaranteed reduction.

The host performs strong admission, a linearizable barrier and catch-up, reads
one SQLite snapshot, then checks durability through that slot and the live
generation before returning results in statement order. A detected source seal
fails the whole read. On any error discard the decision; never fall back to
local reads. Empty consistency means strong; `local` is rejected.

Separate calls do not share a snapshot. Do not prefetch grants in another call
or treat `AppliedSlot` as a reusable snapshot, lease, or authorization for a
later write. The client makes one application-level attempt without failover;
transports must not replay it. Admission may require additional ReadIndex calls.
There is no guarantee of a single consensus round trip or a speedup.
