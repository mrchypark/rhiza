# Permanent managed SQL reader

This Go API is for a trusted passive process following a managed SQL/KV
append-only cluster (generation zero or a recovered generation pinned via
`GenerationAnchorHash`). It is not OpenLearner, a Local database,
an admission learner, or a substitute voter. It starts no listener and
never participates in quorum, accepts writes or promotes itself.

Use the **actual immutable voter bootstrap plan**, not values discovered from
an untrusted peer. Import github.com/mrchypark/rhiza and its pkg/network
package. For example, given the plan's public members and storage settings:

    peers := make([]rhiza.ReplicaMember, 0, len(members))
    for _, m := range members {
        peers = append(peers, rhiza.ReplicaMember{
            ID: m.ID, PeerURL: m.PeerURL, PublicKey: m.PublicKey,
        })
    }
    reader, err := rhiza.OpenManagedReadReplica(ctx, rhiza.ManagedReplicaConfig{
        ReplicaConfig: rhiza.ReplicaConfig{
            ClusterID: clusterID, ReplicaID: "report-reader", DataDir: readerDir,
            Members: peers, AdminToken: adminToken, SyncInterval: time.Second,
            ObjStoreProvider: "s3", ObjStoreEndpoint: endpoint, ObjStoreBucket: bucket,
            ObjStoreRegion: region, ObjStorePrefix: voterConfigPrefix,
            ObjStoreAccessKey: readKey, ObjStoreSecretKey: readSecret,
        },
        BootstrapMembers: members,
        ObjStoreDurability: rhiza.ObjectStoreDurabilityBeforeAck,
        EnableReconfiguration: voterReconfigurationMode,
        Profile: network.ManagedPeerProfile{
            ApplicationProtocol: "rhiza-managed-request-append-only/v1",
            BootstrapPlanDigest: trustedDigest, Generation: 0,
        },
    })
    if err != nil { return err }
    defer reader.Close()
    rows, err := reader.Query(ctx, rhiza.QueryRequest{
        SQL: "SELECT count(*) FROM accounts", Consistency: "local",
    })

Match the voter configuration exactly, including region, insecure transport
flag, public URLs, durability (use Async for Async voters), and the config
prefix **before** the cluster ID. The reader recomputes the plan digest and
matches every peer ID, address and pinned key before sending the admin token.
The admin token is privileged, not a read-scoped capability. Protect the
process, keep credentials out of logs and put authentication in front of any
HTTP handler you expose. Use only read access to the append-only namespace.

Keep ctx alive for the reader lifetime. Open performs initial sync; background
sync defaults to one second. Sync(ctx) also requests an explicit pass. Local
queries use only local state, not RPCs or storage requests. They can be stale
even when Ready is true. Compare AppliedSlot to a known receipt and inspect
Status().Source, LastSync and LastError. No linearizable or read-your-writes
guarantee is provided. Async archive state can lag acknowledged operations.

Compacted or unavailable peers allow fallback to a verified archive, including
a certified checkpoint and suffix when available. Authenticated peers may also
report a retryable not-ready or overload response, report that quorum is
unavailable, reject a connection or stream for capacity, or interrupt the
transport. These transient conditions allow trying another peer and then a
verified archive. TLS, authentication, profile, identity, a missing advertised
peer slot, malformed data and generic peer rejection errors do not authorize
fallback. The reader does not
create pins, publish, or retain objects for you. Keep the full source
append-only; an absent, regressing, incompatible or unverifiable archive cannot
advance the reader. An unchanged versioned archive HEAD and an unchanged fully
applied local cut allow a subsequent fallback to skip the checkpoint download.
Advancing to a newer checkpoint requires an unbroken hash chain from the
existing local history. A transient timeout or matching-but-lagging archive
does not invalidate that history; Sync reports failure and can be retried.
A conflicting or unverifiable archive stops reads. Close and reopen after
fixing such a failure.

On a cold reopen, if every peer is unavailable and a verified archive matches
the existing local certified prefix but ends before the local applied cut,
Open succeeds for local-only reads and records the archive-behind condition in
LastError. Background synchronization keeps retrying. Explicit Sync continues
to report the behind condition and can be retried until the archive catches up;
successful catch-up clears LastError. An absent, regressed, conflicting or
unverifiable archive still fails Open. Reuse the private reader directory only
for the same plan and identity. Do not copy voter state. Allow space for local
WAL growth and temporary checkpoint downloads. Rebuild in a fresh directory
from trusted history if local state is lost.

Graph, automatic endpoint discovery and following voters beyond the pinned
endpoint set are not supported. For recovered generations (`Profile.Generation > 0`),
pin the successor cluster's `GenerationAnchorHash`, `BootstrapPlanDigest`, and
`Members` from the verified recovery plan; once a predecessor archive is sealed
and cutover completes, reopen against the successor generation's trusted plan
(read-only archive sync loads a sealed `head.bin` without returning an
`ErrArchiveSealed` sentinel).
Reconfiguration mode selects certificate verification rules; it does not enroll
the reader.

## Rust reader

Build the Rust SDK and native archive from the same checkout. The reader
requires the RhizaReader ABI entry point; older prebuilt archives lack it.
Serialize the Go ManagedReplicaConfig above with encoding/json into a private
file (0600). Use the complete object, not a voter config or a runtime Secret.
The embedded ReplicaConfig fields are top-level. SyncInterval is nanoseconds;
Members[].PublicKey is a 32-byte JSON array, while BootstrapMembers uses
the Go member format with a base64 public_key. Never log the configuration.

    use rhizadb::{ManagedReadReplica, ManagedReplicaConfig, MutationKind};
    use serde_json::json;

    fn report(path: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
        let cfg = ManagedReplicaConfig::from_json(&std::fs::read(path)?)?;
        let mut reader = ManagedReadReplica::open(cfg)?;
        reader.sync()?;
        let status = reader.status()?;
        if reader.ready()? && status.last_error.is_empty() {
            let result = reader.query("SELECT count(*) FROM accounts", json!([]))?;
            println!("local slot {:?}", result.applied_slot);
            let _value = reader.kv_get(b"product:42")?;
            let _receipt = reader.request_status(MutationKind::Kv, b"put-42")?;
        }
        reader.close()?;
        Ok(())
    }

SQL queries, KV lookups and SQL/KV request status are local observations.
Keys and request IDs are byte slices. A missing or expired receipt does not
authorize resubmission. Graph selectors are rejected.
Open, sync and query are blocking. Use a blocking worker in async hosts.
Explicit close reports errors; Drop is best effort. Reader operations do
not share writable handles or expose an operator listener. Readiness and a
successful sync do not guarantee currency. Treat last_error as a redacted
signal, not an explanation of the underlying network or storage failure.

To exercise the archive bridge from the repository root with locally cached
Cargo dependencies and a Go/C toolchain, run:

    RHIZA_TEST_RUST_READER=1 go test ./cmd/rhiza-ffi -run '^TestManagedReadReplicaBridge$' -count=1 -timeout=4m -v

This creates a disposable Go-certified SQL/KV filesystem archive and a
silent peer on loopback, then explicitly runs the fixture-only Rust integration
test. The rust-sdk CI job runs this command after the ordinary Cargo suite
on Linux and macOS. It exercises fallback, not a live Kubernetes deployment.
