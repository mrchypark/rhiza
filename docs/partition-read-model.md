# Partitioned Read Models and Automated Learners

Application-owned partitioned read models allow an embedded Rhiza application to
project a single-partition SQLite `rowid` table (with a lowercase `TEXT`
`partition_id` column) or native KV partition to non-voting read replicas without
writing a custom sync loop or Kubernetes controller.

## Source Projection Contract

* **Schema**: Maintain an ordinary SQLite `rowid` table with a lowercase `TEXT`
  `partition_id` column updated atomically within your business write
  transaction.
* **Migrations, Backfill, Update, Delete, Rollback**:
  * Add or backfill projection rows in the same certified SQL transaction as
    canonical writes so readers never observe half-applied business mutations.
  * Deletes remove rows from the projection table; the voter exports the full
    partition snapshot at the certified `AppliedSlot`, and `pkg/partition`
    transfers compressed binary deltas or falls back to a full snapshot when an
    intermediate baseline is missed.
  * Rollbacks abort the transaction before certification, leaving the projection
    and `AppliedSlot` unchanged.
* **Security Boundary**: Configure the source table and partition ID on the
  voter (`partition.ManagedSource` / `partition.ManagedKVSource`). Never accept
  arbitrary SQL or reader-selected partition IDs from an untrusted reader.

## Network Deltas vs. Incremental Query Maintenance

`pkg/partition` uses **network deltas** (copying matching serialized rows from
the previous certified wire baseline and falling back to full snapshot transfer
on restart or missed baseline), **not** incremental SQL view maintenance
(such as incremental `JOIN` or aggregate maintenance). On each view swap,
configured local SQLite indexes (`partition.IndexSpec`) are rebuilt atomically
inside the reader's isolated in-memory database.

## Staleness, Strong Reads, and Async Loss Consent

* `local` reads serve the latest locally applied snapshot and can be stale even
  when `Learner.Status().Ready` is `true`. Compare `AppliedSlot` against a known
  receipt when freshness matters.
* `linearizable` reads trigger `Learner.Sync(ctx)` against the voter source and
  **fail closed** on source errors, source mismatches, or generation rollbacks.
* Under `Async` object-store durability, both `partition.NewGuardedLearner`
  (`AllowAsyncLossConsent: true`) and `RhizaCluster.spec.partitionReaders`
  (`allowAsyncLossConsent: true`) require explicit loss consent.

## Embedded App + Operator Configuration Example

```go
binding := partition.Binding{
	Partition:       "tenant-a",
	Table:           "orders_read",
	Kind:            "sql",
	RefreshInterval: 5 * time.Second,
	Indexes: []partition.IndexSpec{
		{Name: "idx_orders_created", Columns: []string{"created_at"}},
	},
}
if err := binding.Validate(); err != nil {
	return err
}
learner, err := partition.NewGuardedLearnerFromBinding(binding, partition.GuardConfig{
	Kubernetes: kube,
	Endpoint:   "https://app-partition/partition",
	Token:      scopedReaderToken,
	ServiceUID: svcUID,
	SourceUID:  clusterUID,
	Durability: "before-ack",
})
if err != nil {
	return err
}
go func() {
	if err := learner.RunRefresh(ctx, binding.RefreshInterval); err != nil && ctx.Err() == nil {
		log.Printf("partition refresh stopped: %v", err)
	}
}()
```

In `RhizaCluster.spec.partitionReaders`, the operator provisions an independent
`Deployment` and `ClusterIP` `Service` without altering voter quorum or exposing
runtime/admin/write Secrets:

```yaml
spec:
  partitionReaders:
    - name: tenant-a
      partition: tenant-a
      table: orders_read
      kind: sql
      replicas: 3
      refreshIntervalSeconds: 5
      image: ghcr.io/example/partition-reader:v1
      credentialsSecretName: reader-token-tenant-a
      indexes:
        - name: idx_orders_created
          columns: [created_at]
```
