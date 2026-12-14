# HTTP service client

This optional Go client sends HTTP requests to Rhiza adapters on separate
application instances. It does **not** intercept embedded `DB` calls: the
calling application must adopt the client to obtain endpoint failover. It can
also connect to `cmd/rhiza` servers.

## Expose the adapter in each instance

Each HA application instance embeds Rhiza as usual and can serve `db.Handler()`
on an application-managed HTTP server. For example, after `rhiza.Open` succeeds:

```go
// Supply authenticateAndAuthorize from your application's security layer.
// Configure TLS on the listener or on a trusted proxy before serving traffic.
mux.Handle("/rhiza/", authenticateAndAuthorize(http.StripPrefix("/rhiza", db.Handler())))
```

`db.Handler()` does not provide application authentication or authorization.
Do not expose it directly to untrusted networks. Secure the listener and
storage credentials, manage server shutdown with your application, and
advertise only endpoints you trust. The client currently accepts origin URLs
only, not path prefixes; use a dedicated origin or configure your proxy to map
the client's `/sql`, `/kv`, and `/graph` paths to the adapter. See
[embedded lifecycle](../docs/embedded-lifecycle.md) for opening and closing a
`DB` and [HA deployment](../docs/embedded-operator.md) for the
deployment contract.

## Use the client

Configure one to 32 trusted origins for the **same Rhiza cluster**. Endpoint
discovery, cluster identity, TLS, and authentication are the application's
responsibility. The configured `http.Client` transport must attach credentials
and validate server identities as appropriate. Redirects are disabled.
For endpoint-level failover, configure independently reachable instance
origins; a single Kubernetes Service origin leaves backend selection to that
Service and does not give this client a second endpoint to try. Ensure that
instance discovery and certificates remain valid as Pods are replaced.

The example below uses local HTTP origins only to show the API. In production,
replace them and configure a protected `http.Client` before sending requests.

```go
package main

import (
    "context"
    "errors"
    "fmt"
    "net/http"
    "time"

    "github.com/mrchypark/rhiza/client"
)

func main() {
    c, err := client.New([]string{
        "http://127.0.0.1:8081",
        "http://127.0.0.1:8082",
        "http://127.0.0.1:8083",
    }, &http.Client{}, 250*time.Millisecond)
    if err != nil {
        panic(err)
    }

    ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
    defer cancel()
    result, err := c.Read(ctx, "/sql/query", []byte(`{"sql":"SELECT 1","consistency":"linearizable"}`))
    if err != nil {
        panic(fmt.Sprintf("query failed: %v (HTTP %d: %s)", err, result.StatusCode, result.Body))
    }
    if result.StatusCode != http.StatusOK {
        panic(fmt.Sprintf("query rejected: HTTP %d: %s", result.StatusCode, result.Body))
    }
    fmt.Println(string(result.Body))

    // Generate a unique ID per genuinely new operation and durably retain the
    // exact original request before submission if recovery may be needed.
    original := []byte(`{"request_id":"replace-with-unique-id","sql":"CREATE TABLE example (id INTEGER)"}`)
    result, err = c.Mutate(ctx, "/sql/execute", original)
    if errors.Is(err, client.ErrOutcomeUnknown) {
        // Do not resubmit: preserve original and resolve its exact outcome.
        fmt.Println("write outcome unknown; manual resolution required")
        return
    }
    if err != nil {
        panic(err)
    }
    fmt.Println(string(result.Body)) // Inspect the returned receipt/status.
}
```

`Read` supports `/sql/query`, reference-host `/query`, `/kv/get`, and `/graph/query`. It tries
another configured endpoint on transport errors, HTTP 408, or any HTTP 5xx
response, and returns `ErrReadUnavailable` if all attempts fail. Other
non-success HTTP responses, including other 4xx responses and redirects, are
not retried: `Read` returns `ErrReadRejected` together with the response.
Callers should check `StatusCode` and decode the response body. The timeout
supplied to `New` bounds **each attempt**, including a
mutation; an earlier caller context deadline takes precedence. A local read
can differ across replicas after failover. Use a linearizable read when the
application requires quorum-backed consistency.

`Mutate` makes one application-level request to the preferred endpoint. A
transport failure, non-success HTTP response, or missing/invalid receipt
returns `ErrOutcomeUnknown`; the server may already have applied the write.
The client does not retry that mutation. It may choose a different endpoint
for a later, genuinely new operation. Even a successful response can report a
rejected mutation, so inspect its receipt/status.

## Managed reference host

The managed reference host uses authenticated `POST /query` and `POST
/execute`, not the embedded adapter's `/sql/*` paths. Supply a transport that
attaches its `Authorization: Bearer <admin-token>` header. An explicitly
authenticated namespace-private HTTP deployment is possible; HTTP itself
provides no encryption or server identity. TLS and endpoint trust remain the
caller's deployment choices. Never put the bearer token in an endpoint URL.
Managed routes require the configured RoundTripper to implement
`CloseIdleConnections`; an authentication wrapper must forward that call to
the actual connection-owning transport. The client checks method presence, not
the correctness of a wrapper's implementation. Managed operations reject a
transport without that method before sending a request.

`Client.Query` and `Client.Execute` use the tagged v1 endpoints, accept the
public `rhiza.QueryRequest` and `rhiza.ExecuteRequest` aliases and return their
corresponding response aliases. `LegacyQuery` and `LegacyExecute` explicitly
use the untagged `/query` and `/execute` endpoints.
For a quorum read barrier explicitly set `Consistency: "linearizable"`; empty
or `"local"` is a local read and can be stale. The server performs its managed
admission, quorum ReadIndex and apply path for linearizable requests. Slot and
tip are observations, not a client-verified generation or snapshot proof;
this client does not independently establish fencing or disaster recovery.
Separate queries do not share a client-pinned snapshot.

The currently existing reference host JSON decoder converts dynamic request
numbers to float64. Consequently the legacy typed methods reject integer SQL
arguments locally. `NewManagedExactNumbers` permits integer arguments **only**
when every endpoint has the separately delivered exact-number server decoder;
it does not detect or upgrade old servers. Typed results convert integral JSON
numbers to int64 and fractional/exponent numbers to float64; out-of-range
integers fail decoding. Null remains nil. The legacy JSON encoding cannot
distinguish an integral real from an integer, and cannot represent unsigned
results beyond int64. Binary arguments use the existing `$rhiza_blob`
wire tag. JSON result strings do not distinguish SQL text from base64-encoded
blob values; callers need schema knowledge, not an inferred binary type.
Exact dynamic SQL type fidelity needs a separately coordinated versioned wire
and server codec. `Query` and `Execute` implement a proposed versioned
contract, but the matching server and end-to-end interoperability have not yet
been verified; do not treat these methods as production ready.

The proposed paths are `/v1/sql/query` and `/v1/sql/execute`. Dynamic SQL
arguments and row cells are objects: `{"type":"null"}`;
`{"type":"int64","value":"-123"}` with canonical signed decimal text;
`{"type":"bytes","value":"AQID"}` with canonical padded standard base64;
`{"type":"text","value":"..."}`; `{"type":"bool","value":true}`;
and `{"type":"float","value":1.5}` with a finite JSON number. Values of
unsigned Go integer types are accepted only through MaxInt64 and are encoded
as int64. Duplicate/unknown cell members, noncanonical integers or base64,
non-finite numbers and values outside int64 are rejected. The typed methods
bound request size and do not automatically retry mutations. The v1 contract
and server behavior must be agreed and integration-tested before deployment.

`NewManagedBearer` creates a client with a private cloned HTTP transport and
adds the bearer header on each request, forwarding idle-connection resets to
that pool. `Close` closes idle connections in that owned pool; it does not
interrupt in-flight requests. Existing `New` callers retain ownership of their
transport. A caller-provided transport to `NewManagedBearer` is cloned.
Keep and inspect full mutation receipts and RETURNING results; a rejected
receipt is not a committed mutation.

`RecoverManagedSQL(ctx, requestID)` calls `/v1/sql/recover` with the SQL kind
and the exact original ID. It asks the host to resolve its retained original and
does not send replacement SQL. It makes one attempt and returns
`ErrOutcomeUnknown` on an unsuccessful or invalid response. Keep the original
request and inspect the returned typed receipt and RETURNING rows; missing or expired evidence
is not proof of no effect. Authentication and the host's retention and
durability limitations still apply.

`Migrate` targets a separately delivered `POST /v1/sql/migrate` reference-host
extension; it is **not present in the existing host**, and must not be used
until that server change is integrated and verified. It sends the complete
`rhiza.Migration` plan once, leaving validation and canonical identity to the
host. On any non-204 response or transport error it returns a
`*MigrationOutcomeUnknownError` matching `ErrOutcomeUnknown`. Retain the
complete original plan; the host may have committed a prefix or an uncertain
version. Do not automatically retry, replace the plan, or infer non-application
from failure. Reconciliation requires the separately delivered server's
documented recovery/status contract. Before submission, `MigrationSelectors`
validates the complete contiguous plan and derives each version's request ID
using `managedsql.MigrationRequestID`. Persist those selectors **and the exact
original plan**. `MigrationStatus` makes one `/v1/sql/status` observation on
one host; its status and tip are local observations, not proof of remote object
durability or of complete-plan success. `unknown_or_expired` is not proof of
non-submission. `ReconcileMigration` calls `/v1/sql/recover` for one selector
and resolves the host-retained original without submitting SQL. The endpoint
does not accept the caller's plan for an independent payload comparison. Neither
helper retries a migration or resolves a whole plan atomically. A partial plan
may contain committed, rejected, and unresolved versions. `Close` does not
close a caller-owned HTTP transport.
Nil and empty migration plans are sent as an empty array, not JSON null.

Concurrent migration ledger correctness depends on the host endpoint and
engine. A local real-host test exercises competing definitions for one
version; it does not establish correctness for all concurrent plans or failure
conditions. Coordinate migration callers until that contract is established. A long-lived
client does not detect a Service backend or generation switch. After a failed
managed read or an uncertain mutation or migration, it closes idle transport connections without
retrying that operation; later independent requests must establish a new
connection unless one was concurrently in use. The owner may also call `CloseIdleConnections` on
its configured `http.Client` after a switch, which affects idle connections
only (and may affect other clients sharing that transport). It does not drain
in-flight requests, prove routing to a new generation, or fence an old host.

## Recover an uncertain mutation

Persist the unique request ID and the exact original operation before sending
it. For the raw Go `Execute` API, use `ResolveExecute` with that exact original
request. The HTTP `/request/status` endpoint alone does **not** verify the
original payload or recover SQL `RETURNING` results. For the managed reference
host, use `RecoverManagedSQL` as described above; other adapters need an
appropriate trusted recovery path instead of blindly resubmitting a mutation.

Receipts have a bounded 65,536-slot retention window. `unknown_or_expired`
does not distinguish a request that never ran from one whose receipt expired,
and a separately observed tip does not ensure retention at a later retry.
Never create a new ID or resubmit an uncertain request merely to resolve it.
See the [request ID and recovery contract](../README.md#consistency-and-failure-model)
and [managed request recovery](../docs/managed-internal-request-api.md).

Subscriptions and streaming responses are not supported by this client.
