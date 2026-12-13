# Offline transition between Local and persistent HA

Use this embedded Go API for a planned outage, not for failover or disaster
recovery. It moves a **nonempty** database to the opposite mode. It does not
fence writers or change the mode of an existing data directory.

- Local → HA requires a new fixed roster of at least three persistent,
  disk-only voters. An object-store-backed HA target is not supported.
- HA → Local requires **all** fixed voters as open, ready `*rhiza.DB` handles
  in one process. A quorum, individual process shutdowns, or an archive alone
  cannot substitute for that call. Use one Local handle in the other direction.
- Do not use learners, reconfiguration, managed startup, or prepared recovery.
  Reserve separate trusted paths for sources, export, targets and backups.
  Prevent concurrent access and automatic restarts. The checkpoint contains
  application data; checksums detect corruption, not a malicious replacement.

## Close and export

Stop incoming traffic and background jobs, drain requests and let all voters
catch up. Use a live context. Call `CloseForTransition` **instead of** ordinary
`Close`. The export path must not exist; its parent must already exist and be
private. For a Local source, including one with asynchronous backup:

```go
if err := rhiza.CloseForTransition(ctx, "/private/transfer/to-ha", localDB); err != nil {
    return err
}
```

Shutdown checks for unresolved slots and requires the same final slot and
decision-prefix hash on every voter. It captures SQL, KV, graph and retained
receipts at that slot, not just the last periodic backup. If export fails,
do not import anything, even if the path exists. Preflight can leave handles
open; once shutdown begins it closes the supplied handles even on cancellation.
Check the source state before deciding how to proceed.

## Install a new HA roster

The example uses `github.com/mrchypark/rhiza` and
`github.com/mrchypark/rhiza/pkg/node`. Provide three distinct fresh data
directories, reachable UDP peer addresses in host:port form and private,
independent peer tokens from your secret store. Never derive tokens from IDs.

```go
func installHA(ctx context.Context, dirs, addrs, tokens [3]string) ([]rhiza.Config, error) {
    ids := make([]rhiza.NodeID, 3)
    for i, dir := range dirs {
        id, err := node.PreparePersistentVoter(dir)
        if err != nil {
            return nil, err
        }
        ids[i] = id
    }
    cluster, err := node.PersistentClusterID(ids)
    if err != nil {
        return nil, err
    }
    members := make([]rhiza.Member, 3)
    for i, id := range ids {
        members[i] = rhiza.Member{
            ID: id, WALIdentity: string(id), PeerURL: "quic://" + addrs[i],
            PublicKey: rhiza.PeerPublicKey(cluster, string(id), tokens[i]),
        }
    }
    configs := make([]rhiza.Config, 3)
    for i, id := range ids {
        configs[i] = rhiza.Config{
            ClusterID: cluster, NodeID: string(id), DataDir: dirs[i],
            Members: members, PeerAddr: addrs[i], PeerToken: tokens[i],
        }
    }
    if err := rhiza.RestoreModeCheckpoint(ctx, "/private/transfer/to-ha", configs...); err != nil {
        return nil, err
    }
    return configs, nil
}
```

Only after the whole install succeeds, persist the configurations securely
and call `rhiza.Open(ctx, cfg)` for each voter. Start all voters before waiting
for them to become ready. Keep the same identities and configurations on
restart; do not prepare those directories again.

## Return to Local

Drain the HA application again. Here `voters` contains every live voter in
the same process. Use a new export path and a nonexistent Local data directory
with an existing parent. Leave all object-store settings unset during restore.
Only at **Open** may you enable Local backup, using a fresh empty destination.

```go
func returnToLocal(ctx context.Context, voters []*rhiza.DB) (*rhiza.DB, error) {
    const export = "/private/transfer/to-local"
    if err := rhiza.CloseForTransition(ctx, export, voters...); err != nil {
        return nil, err
    }
    cfg := rhiza.Config{Local: true, NodeID: "new-local", DataDir: "/private/new/data"}
    if err := rhiza.RestoreModeCheckpoint(ctx, export, cfg); err != nil {
        return nil, err
    }
    cfg.ObjStoreProvider = "filesystem"
    cfg.ObjStoreDir = "/private/new/empty-backup"
    cfg.ObjStoreDurability = rhiza.ObjectStoreDurabilityBeforeAck
    return rhiza.Open(ctx, cfg)
}
```

## Failure and retention

Installation is not atomic across directories. If preparation or restore
fails or is interrupted, **start none of the targets**. Discard the entire
set of newly allocated target directories, including any successful ones.
Keep the source and verified export. Start over with fresh paths and, for HA,
a newly prepared roster. Never overwrite an old source or reuse an old archive.

Before admitting writes, verify readiness, application reads and retained
receipts with `RequestStatus` on each target. New writes advance beyond the
exported slot. The transition does not renew receipt retention or recover
expired receipts; respect each receipt's `RetryThroughSlot`. Keep old sources
offline and protect the export until the new deployment and its independent
backup or recovery procedure are verified. Once the target accepts writes,
the old source and export are stale, not a rollback point.

See [the round-trip test](../mode_transition_test.go) for receipt comparisons,
restart checks and recovery from the new Local backup.
