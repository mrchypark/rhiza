# Permanent managed SQL reader

This Go API is for a trusted passive process following a generation-zero
managed SQL/KV append-only cluster. It is not OpenLearner, a Local database,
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
a certified checkpoint and suffix when available. The reader does not create
pins, publish, or retain objects for you. Keep the full source append-only;
an absent, regressing, incompatible or unverifiable archive cannot advance the
reader. A peer identity, authentication or profile error does not authorize
fallback. Close and reopen after fixing such a failure. Reuse the private
reader directory only for the same plan and identity. Do not copy voter state.
Allow space for local WAL growth and temporary checkpoint downloads. Rebuild
in a fresh directory from trusted history if local state is lost.

Graph, recovered generation forks, automatic endpoint discovery and following
voters beyond the pinned endpoint set are not supported. Reconfiguration mode
selects certificate verification rules; it does not enroll the reader.
