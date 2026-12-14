# Managed reference host HTTP API

Use the private reference host (`rhiza-ha-init`) on a trusted TLS connection.
Send `Authorization: Bearer <admin-token>` and JSON request bodies. Do not
expose this administrative API as an unauthenticated application endpoint.
The application protocol `rhiza-managed-request-append-only/v1` supports SQL
and KV. Select `rhiza-managed-request-graph-append-only/v1` at bootstrap for
SQL, KV and Graph. A request cannot change the profile.

All examples use POST except the offset update. Use a fresh namespace of IDs
per trial; keep the original ID and command for uncertain results.

| Path | Example JSON |
| --- | --- |
| /kv/put | `{"request_id":"kv-1","key":"k","value":"AQI="}` |
| /kv/get | `{"key":"k","consistency":"linearizable"}` |
| /kv/cas | `{"request_id":"kv-2","key":"k","expected_exists":true,"expected":"AQI=","value":"Aw=="}` |
| /kv/delete | `{"request_id":"kv-3","key":"k"}` |
| /graph/execute | `{"request_id":"g-1","cypher":"CREATE (:Item {n:9})"}` |
| /graph/query | `{"cypher":"MATCH (n:Item) RETURN n.n","consistency":"linearizable"}` |
| /graph/execute | `{"request_id":"g-2","cypher":"CREATE (:Item {n:10})","events":[{"stream":"events","kind":"added","payload":"ten"}]}` |
| /graph/changes | `{"after_sequence":0,"limit":10,"consistency":"linearizable"}` |
| /graph/streams/read | `{"stream":"events","after_sequence":0,"limit":10,"consistency":"linearizable"}` |
| PUT /graph/streams/offset | `{"request_id":"g-3","stream":"events","consumer":"c","sequence":1}` |
| /graph/streams/offset | `{"stream":"events","consumer":"c","consistency":"linearizable"}` |
| /graph/streams/trim | `{"request_id":"g-4","stream":"events","through_sequence":1}` |
| /request/status | `{"kind":"graph","request_id":"g-1"}` |
| /request/recover | `{"kind":"graph","request_id":"g-1"}` |

HTTP 200 mutations return a receipt; check `slot`, `status` and, for CAS,
`applied`. An omitted `applied` means false: a committed CAS can leave the
key unchanged. KV values and expected bytes use standard padded base64. Check
`found` separately from `value`. Graph query results use `rows`.
Use an observed and processed record sequence for offsets. Trimming removes
records through that sequence; confirm all consumers are done before trimming.
The example sequence is illustrative, not an initial cursor guarantee.

POST `/graph/reachable` forwards a GraphReachableRequest. It requires a
property index that the managed reference host does not provision. An
unindexed traversal returns 503, not an empty result. For an existing
relationship use `/graph/query`, e.g. `MATCH (a:Item)-[:REL]->(b:Item) RETURN b.n`.

Requests are limited to 1 MiB including JSON and base64 overhead; smaller
engine limits still apply. Use UTF-8 strings for HTTP request IDs and keys.
The new data routes reject malformed Unicode, duplicate members, unknown
fields and trailing JSON (400). Missing or invalid authentication returns 401.

## Uncertain writes

On disconnect, timeout or 503, do not assume a mutation was rejected.
Send only its exact `kind` (`sql`, `kv`, `graph`) and `request_id` to:

- `/request/status` for the local retained observation (`state`, `tip`, optional
  `receipt`). This is not a fresh durability acknowledgment.
- `/request/recover` to resolve the original via the managed Host. A 200
  returns the original mutation result, including its receipt. Check the
  receipt status. No replacement SQL, Cypher or KV bytes are accepted.

A missing or expired receipt is not proof of no effect. Recovery returning
503 leaves the outcome unresolved; do not resubmit under a fresh ID or
blindly retry an expired ID. The legacy `/recover-pending` endpoint with an
empty object is not a substitute for a request selector.
